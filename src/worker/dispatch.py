import asyncio
import logging
from contextlib import suppress
from uuid import uuid7

from aiip_kit.errors import ProjectNotFoundError
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination, live_project
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.ai.callbacks import CallbackService
from src.core.ai.client import AiBusy, AiClient, AiUncertain
from src.core.ai.schemas import AIResultIn
from src.core.db.dto.dispatch import DispatchClaim, ResultClaim
from src.core.db.models import Incident, Investigation
from src.core.db.uow import UnitOfWork
from src.core.errors import CallbackConflict, IncidentNotFound, InvestigationNotFound
from src.core.event_payloads import incident_payload

log = logging.getLogger(__name__)


class DispatchWorker:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], ai: AiClient, callbacks: CallbackService
    ) -> None:
        self._sessions = sessions
        self._ai = ai
        self._callbacks = callbacks

    async def run_once(self) -> bool:
        async with self._sessions.begin() as session:
            uow = UnitOfWork(session)
            timed_out = await uow.dispatch.claim_timeout()
            if timed_out is not None:
                await self._emit_terminal(uow, *timed_out)
                return True
        async with self._sessions.begin() as session:
            result = await UnitOfWork(session).dispatch.claim_result()
        if result is not None:
            await self._check_result(result)
            return True
        async with self._sessions.begin() as session:
            claim = await UnitOfWork(session).dispatch.claim_start()
        if claim is not None:
            await self._start(claim)
            return True
        async with self._sessions.begin() as session:
            cancel = await UnitOfWork(session).dispatch.claim_cancel()
        if cancel is None:
            return False
        delivered = False
        not_found = False
        try:
            if cancel.admission_state == "unknown":
                not_found = await self._ai.readback(cancel.investigation_id) is None
            if not not_found:
                await self._ai.cancel(cancel.investigation_id)
                delivered = True
        except AiUncertain:
            log.warning(
                "AI cancel response uncertain",
                extra={"investigation_id": str(cancel.investigation_id)},
            )
        async with self._sessions.begin() as session:
            uow = UnitOfWork(session)
            closed = await uow.dispatch.apply_cancel(cancel, delivered, not_found=not_found)
            if closed is not None:
                await self._emit_terminal(uow, *closed)
        return True

    async def _check_result(self, claim: ResultClaim) -> None:
        try:
            payload = await self._ai.result(claim.investigation_id)
            if payload is not None:
                body = AIResultIn.model_validate(payload).to_dto()
                if body.investigation_id != claim.investigation_id or body.incident_id != (
                    claim.incident_id
                ):
                    raise CallbackConflict("Результат не относится к запрошенному расследованию")
                await self._callbacks.result(body)
        except AiUncertain, ValidationError, CallbackConflict:
            log.warning(
                "AI result readback unavailable",
                extra={"investigation_id": str(claim.investigation_id)},
            )
        except IncidentNotFound, InvestigationNotFound, ProjectNotFoundError:
            # Проект мог удалиться, пока выполнялся HTTP-запрос.
            return
        async with self._sessions.begin() as session:
            uow = UnitOfWork(session)
            timed_out = await uow.dispatch.finish_result_check(claim)
            if timed_out is not None:
                await self._emit_terminal(uow, *timed_out)

    async def _emit_terminal(self, uow: UnitOfWork, run: Investigation, incident: Incident) -> None:
        finished = MessageV1.event(
            "investigation.finished",
            "incidents",
            {
                "investigation_id": str(run.id),
                "incident_id": str(incident.id),
                "status": run.status,
                "outcome": None,
            },
            project_id=run.project_id,
            lifecycle_version=run.snapshot.get("lifecycle_version"),
            aggregate_type="investigation",
            aggregate_id=run.id,
            actor=Actor(kind="service", id="incidents"),
        )
        await uow.enqueue(finished, Destination.event("incidents", "investigation.finished"))
        changed = MessageV1.event(
            "incident.updated",
            "incidents",
            {
                "incident": await incident_payload(uow.incidents, incident),
                "changed": ["status"],
            },
            project_id=run.project_id,
            lifecycle_version=run.snapshot.get("lifecycle_version"),
            aggregate_type="incident",
            aggregate_id=incident.id,
            aggregate_version=incident.version,
            actor=Actor(kind="service", id="incidents"),
            causation_id=finished.message_id,
        )
        await uow.enqueue(changed, Destination.event("incidents", "incident.updated"))
        await uow.enqueue(
            changed.model_copy(update={"message_id": uuid7(), "causation_id": changed.message_id}),
            Destination.live("incidents", live_project(run.project_id)),
        )

    async def _start(self, claim: DispatchClaim) -> None:
        state = "admitted"
        status: str | None = None
        retry_after = 5
        try:
            if claim.admission_state == "unknown":
                status = await self._ai.readback(claim.investigation_id)
            if status is None:
                status = await self._ai.start(claim.request)
        except AiBusy as exc:
            state = "not_sent"
            retry_after = exc.retry_after
        except AiUncertain:
            state = "unknown"
        async with self._sessions.begin() as session:
            await UnitOfWork(session).dispatch.apply_start(
                claim, state=state, status=status, retry_after=retry_after
            )

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                worked = await self.run_once()
            except Exception:
                log.exception("Dispatch worker failed")
                worked = False
            if not worked:
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=1.0)
