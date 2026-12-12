import asyncio
import logging
from contextlib import suppress
from uuid import uuid7

from aiip_kit.errors import ProjectNotFoundError
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination, live_project
from dishka import AsyncContainer
from pydantic import ValidationError

from src.core.ai.callbacks import CallbackService
from src.core.ai.client import AiBusy, AiClient, AiUncertain
from src.core.ai.schemas import AIResultIn
from src.core.config import cfg
from src.core.db.dto.dispatch import DispatchClaim, ResultClaim
from src.core.db.models import Incident, Investigation
from src.core.db.uow import UnitOfWork
from src.core.errors import CallbackConflict, IncidentNotFound, InvestigationNotFound
from src.core.event_payloads import incident_payload

log = logging.getLogger(__name__)


class DispatchWorker:
    def __init__(self, uow: UnitOfWork, ai: AiClient, callbacks: CallbackService) -> None:
        self.uow = uow
        self._ai = ai
        self._callbacks = callbacks

    async def run_once(self) -> bool:
        timed_out = await self.uow.dispatch.claim_timeout()
        if timed_out is not None:
            await self._emit_terminal(*timed_out)
            await self.uow.commit()
            return True
        await self.uow.commit()
        result = await self.uow.dispatch.claim_result()
        await self.uow.commit()
        if result is not None:
            await self._check_result(result)
            return True
        claim = await self.uow.dispatch.claim_start()
        await self.uow.commit()
        if claim is not None:
            await self._start(claim)
            return True
        cancel = await self.uow.dispatch.claim_cancel()
        await self.uow.commit()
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
        closed = await self.uow.dispatch.apply_cancel(cancel, delivered, not_found=not_found)
        if closed is not None:
            await self._emit_terminal(*closed)
        await self.uow.commit()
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
            await self.uow.rollback()
            log.warning(
                "AI result readback unavailable",
                extra={"investigation_id": str(claim.investigation_id)},
            )
        except IncidentNotFound, InvestigationNotFound, ProjectNotFoundError:
            # Проект мог удалиться, пока выполнялся HTTP-запрос.
            await self.uow.rollback()
            return
        timed_out = await self.uow.dispatch.finish_result_check(claim)
        if timed_out is not None:
            await self._emit_terminal(*timed_out)
        await self.uow.commit()

    async def _emit_terminal(self, run: Investigation, incident: Incident) -> None:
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
        await self.uow.enqueue(finished, Destination.event("incidents", "investigation.finished"))
        changed = MessageV1.event(
            "incident.updated",
            "incidents",
            {
                "incident": await incident_payload(self.uow.incidents, incident),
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
        await self.uow.enqueue(changed, Destination.event("incidents", "incident.updated"))
        await self.uow.enqueue(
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
        await self.uow.dispatch.apply_start(
            claim, state=state, status=status, retry_after=retry_after
        )
        await self.uow.commit()


async def run_dispatch(container: AsyncContainer, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            async with container() as scope:
                worker = await scope.get(DispatchWorker)
                worked = await worker.run_once()
        except Exception:
            log.exception("Dispatch worker failed")
            worked = False
        if not worked:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=cfg.service.dispatch_poll_interval)
