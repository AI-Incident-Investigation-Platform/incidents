import base64
import binascii
import json
from asyncio import timeout
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid7

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination, live_project
from pydantic import TypeAdapter
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.api.idempotency import request_hash
from src.api.incidents.dto import (
    ChangeIncidentStatusDTO,
    CreateIncidentDTO,
    CreateReviewDTO,
    IncidentPatchDTO,
    OverviewDTO,
    PageDTO,
    ReviewDTO,
    TimelineEntryDTO,
)
from src.api.incidents.rules import resolve_status, validate_patch
from src.core.db.dto.incident import IncidentDetailsDTO
from src.core.db.dto.timeline_entry import TimelineMilestoneDTO
from src.core.db.enums import TimelineMilestone
from src.core.db.models import Incident, Review
from src.core.db.uow import UnitOfWork
from src.core.errors import (
    IdempotencyConflict,
    IncidentConflict,
    IncidentNotFound,
    InvalidRequestError,
    StaleIncident,
)
from src.core.projects.catalog import IncidentCatalog
from src.core.projects.topology import ProjectTopology

_incident_snapshot = TypeAdapter(IncidentDetailsDTO)
_review_snapshot = TypeAdapter(ReviewDTO)


def _cursor(incident: Incident) -> str:
    data = [incident.detected_at.isoformat(), str(incident.id)]
    return base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")


def _severity_cursor(incident: Incident) -> str:
    rank = {"critical": 4, "high": 3, "medium": 2, "low": 1}[incident.severity]
    data = [rank, incident.detected_at.isoformat(), str(incident.id)]
    return base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")


def _read_severity_cursor(value: str | None) -> tuple[int, datetime, UUID] | None:
    if value is None:
        return None
    try:
        raw = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
        rank, timestamp, incident_id = json.loads(raw)
        if type(rank) is not int or rank not in {1, 2, 3, 4}:
            raise ValueError
        return rank, datetime.fromisoformat(timestamp), UUID(incident_id)
    except (ValueError, TypeError, UnicodeDecodeError, binascii.Error) as exc:
        raise InvalidRequestError("Неверный cursor") from exc


def _read_cursor(value: str | None) -> tuple[datetime, UUID] | None:
    if value is None:
        return None
    try:
        raw = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
        timestamp, incident_id = json.loads(raw)
        return datetime.fromisoformat(timestamp), UUID(incident_id)
    except (ValueError, TypeError, UnicodeDecodeError, binascii.Error) as exc:
        raise InvalidRequestError("Неверный cursor") from exc


def _timeline_cursor(entry: TimelineEntryDTO) -> str:
    data = [entry.occurred_at.isoformat(), str(entry.id)]
    return base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")


class IncidentService:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        access: AccessChecker,
        *,
        topology: ProjectTopology,
        catalog: IncidentCatalog,
    ) -> None:
        self._sessions = sessions
        self._access = access
        self._topology = topology
        self._catalog = catalog

    async def overview(
        self,
        principal: Principal,
        authorization: str,
        project_id: UUID,
        environment_id: UUID | None,
        start: datetime | None,
        end: datetime | None,
    ) -> OverviewDTO:
        await self._access.require(principal, project_id, "project.read")
        if start is not None and end is not None and start > end:
            raise InvalidRequestError("from должен быть раньше to")
        try:
            async with timeout(5):
                healthy, total = await self._topology.counts(
                    project_id, environment_id, authorization
                )
        except TimeoutError as exc:
            raise DependencyUnavailableError("projects") from exc
        now = datetime.now(UTC)
        async with self._sessions() as session:
            counts = await UnitOfWork(session).incidents.overview_counts(
                project_id, environment_id, start, end, now - timedelta(days=1), now
            )
        return OverviewDTO(
            open_incidents=counts.open_incidents,
            critical_incidents=counts.critical_incidents,
            active_investigations=counts.active_investigations,
            resolved_last_24h=counts.resolved_last_24h,
            healthy_services=healthy,
            total_services=total,
            generated_at=now,
        )

    async def _project_id(self, incident_id: UUID) -> UUID:
        async with self._sessions() as session:
            incident = await UnitOfWork(session).incidents.get(incident_id)
            if incident is None:
                raise IncidentNotFound
            return incident.project_id

    async def _event(
        self,
        uow: UnitOfWork,
        incident: Incident,
        type: str,
        actor_id: UUID,
        lifecycle_version: int,
        data: dict,
    ) -> None:
        message = MessageV1.event(
            type,
            "incidents",
            data,
            project_id=incident.project_id,
            aggregate_type="review" if type == "review.created" else "incident",
            aggregate_id=UUID(data["review"]["id"]) if type == "review.created" else incident.id,
            aggregate_version=1 if type == "review.created" else incident.version,
            lifecycle_version=lifecycle_version,
            actor=Actor(kind="user", id=str(actor_id)),
        )
        await uow.enqueue(message, Destination.event("incidents", type))
        if type in {"incident.created", "incident.updated"}:
            live_message = message.model_copy(
                update={"message_id": uuid7(), "causation_id": message.message_id}
            )
            await uow.enqueue(
                live_message,
                Destination.live("incidents", live_project(incident.project_id)),
            )

    async def create(
        self, principal: Principal, body: CreateIncidentDTO, authorization: str
    ) -> IncidentDetailsDTO:
        grant = await self._access.require(principal, body.project_id, "incident.manage")
        await self._catalog.validate(
            body.project_id, body.environment_id, body.service_ids, authorization
        )
        async with self._sessions.begin() as session:
            uow = UnitOfWork(session)
            repo = uow.incidents
            await uow.tombstones.require_active(body.project_id)
            display_number = await repo.next_display_number(body.project_id)
            incident = Incident(
                project_id=body.project_id,
                environment_id=body.environment_id,
                display_number=display_number,
                title=body.title.strip(),
                description=body.description,
                severity=body.severity,
                status="open",
                source=body.source,
                detected_at=body.detected_at,
                version=1,
            )
            await repo.add_and_flush(incident)
            await repo.replace_services(incident.id, body.service_ids)
            uow.timeline.add_entry(
                incident.id, "incident.created", "Инцидент создан", "Ручное создание"
            )
            await uow.flush()
            view = await repo.details(incident)
            await self._event(
                uow,
                incident,
                "incident.created",
                principal.user_id,
                grant.lifecycle_version,
                {"incident": _incident_snapshot.dump_python(view, mode="json")},
            )
            return view

    async def get(self, principal: Principal, incident_id: UUID) -> IncidentDetailsDTO:
        await self._access.require(principal, await self._project_id(incident_id), "project.read")
        async with self._sessions() as session:
            repo = UnitOfWork(session).incidents
            incident = await repo.get(incident_id)
            if incident is None:
                raise IncidentNotFound
            return await repo.details(incident)

    async def list(
        self,
        principal: Principal,
        project_id: UUID,
        *,
        limit: int = 50,
        cursor: str | None = None,
        status: str | None = None,
        environment_id: UUID | None = None,
        service_id: UUID | None = None,
        severity: str | None = None,
        search: str | None = None,
        from_time: datetime | None = None,
        to_time: datetime | None = None,
        sort: str = "detected_at_desc",
    ) -> PageDTO[IncidentDetailsDTO]:
        await self._access.require(principal, project_id, "project.read")
        if sort not in {
            "detected_at_desc",
            "detected_at_asc",
            "-detected_at",
            "detected_at",
            "severity",
        }:
            raise InvalidRequestError("Неверная сортировка")
        if from_time is not None and to_time is not None and from_time > to_time:
            raise InvalidRequestError("from должен быть раньше to")
        async with self._sessions() as session:
            repo = UnitOfWork(session).incidents
            incidents = await repo.list_incidents(
                project_id,
                limit=limit + 1,
                before=_read_cursor(cursor) if sort != "severity" else None,
                status=status,
                environment_id=environment_id,
                service_id=service_id,
                severity=severity,
                search=search,
                from_time=from_time,
                to_time=to_time,
                ascending=sort in {"detected_at_asc", "detected_at"},
                severity_sort=sort == "severity",
                severity_before=_read_severity_cursor(cursor) if sort == "severity" else None,
            )
            has_more = len(incidents) > limit
            incidents = incidents[:limit]
            return PageDTO(
                items=[await repo.details(incident) for incident in incidents],
                next_cursor=(
                    (
                        _severity_cursor(incidents[-1])
                        if sort == "severity"
                        else _cursor(incidents[-1])
                    )
                    if has_more
                    else None
                ),
            )

    async def patch(
        self,
        principal: Principal,
        incident_id: UUID,
        body: IncidentPatchDTO,
        version: int,
        authorization: str,
    ) -> IncidentDetailsDTO:
        values = validate_patch(dict(body))
        grant = await self._access.require(
            principal, await self._project_id(incident_id), "incident.manage"
        )
        service_ids = values.get("service_ids")
        if service_ids is not None:
            async with self._sessions() as session:
                incident = await UnitOfWork(session).incidents.get(incident_id)
                if incident is None:
                    raise IncidentNotFound
                environment_id = incident.environment_id
            await self._catalog.validate(
                grant.project_id, environment_id, service_ids, authorization
            )
        async with self._sessions.begin() as session:
            uow = UnitOfWork(session)
            repo = uow.incidents
            await uow.tombstones.require_active(grant.project_id)
            incident = await repo.get(incident_id, lock=True)
            if incident is None:
                raise IncidentNotFound
            if incident.version != version:
                raise StaleIncident
            for field, value in values.items():
                if field == "service_ids":
                    previous = [item.service_id for item in await repo.services(incident.id)]
                    if previous != value:
                        await repo.replace_services(incident.id, value)
                        await repo.add_change(
                            incident.id,
                            principal.user_id,
                            field,
                            [str(x) for x in previous],
                            [str(x) for x in value],
                        )
                else:
                    previous = getattr(incident, field)
                    if previous != value:
                        setattr(incident, field, value)
                        await repo.add_change(
                            incident.id, principal.user_id, field, previous, value
                        )
            incident.version += 1
            incident.updated_at = datetime.now(UTC)
            uow.timeline.add_entry(
                incident.id, "incident.updated", "Инцидент изменён", ", ".join(values)
            )
            await uow.flush()
            view = await repo.details(incident)
            await self._event(
                uow,
                incident,
                "incident.updated",
                principal.user_id,
                grant.lifecycle_version,
                {
                    "incident": _incident_snapshot.dump_python(view, mode="json"),
                    "changed": list(values),
                },
            )
            return view

    async def change_status(
        self,
        principal: Principal,
        incident_id: UUID,
        body: ChangeIncidentStatusDTO,
        key: str | None = None,
    ) -> IncidentDetailsDTO:
        grant = await self._access.require(
            principal, await self._project_id(incident_id), "incident.manage"
        )
        if key is not None and (not key or len(key) > 200):
            raise InvalidRequestError("Нужен Idempotency-Key длиной до 200 символов")
        digest = None if key is None else request_hash(incident_id, asdict(body))
        row = None
        async with self._sessions.begin() as session:
            uow = UnitOfWork(session)
            repo = uow.incidents
            await uow.tombstones.require_active(grant.project_id)
            if key is not None:
                assert digest is not None
                row, fresh = await uow.idempotency_keys.reserve(
                    grant.project_id, principal.user_id, "incident.status", key, digest
                )
                if row.request_hash != digest:
                    raise IdempotencyConflict
                if not fresh:
                    if row.response is None:
                        raise IncidentConflict("Незавершённый повтор запроса")
                    return _incident_snapshot.validate_python(row.response["incident"])
            incident = await repo.get(incident_id, lock=True)
            if incident is None:
                raise IncidentNotFound
            target = resolve_status(
                incident.status,
                body.status,
                active_investigation=await repo.active_investigation(incident.id),
            )
            changed = target != incident.status
            if changed:
                previous = incident.status
                incident.status = target
                incident.resolved_at = datetime.now(UTC) if target == "resolved" else None
                incident.updated_at = datetime.now(UTC)
                incident.version += 1
                await repo.add_change(incident.id, principal.user_id, "status", previous, target)
                uow.timeline.add_entry(
                    incident.id,
                    "incident.resolved" if target == "resolved" else "incident.reopened",
                    "Инцидент закрыт" if target == "resolved" else "Инцидент открыт повторно",
                    body.comment or "",
                )
            await uow.flush()
            view = await repo.details(incident)
            payload = _incident_snapshot.dump_python(view, mode="json")
            if key is not None and row is not None:
                row.response = {"incident": payload}
            if changed:
                event_type = "incident.resolved" if target == "resolved" else "incident.updated"
                data = (
                    {
                        "incident_id": str(incident.id),
                        "resolved_by": str(principal.user_id),
                        "resolved_at": incident.resolved_at.isoformat(),
                    }
                    if target == "resolved" and incident.resolved_at is not None
                    else {"incident": payload, "changed": ["status"]}
                )
                await self._event(
                    uow, incident, event_type, principal.user_id, grant.lifecycle_version, data
                )
                if target == "resolved":
                    live = MessageV1.event(
                        "incident.updated",
                        "incidents",
                        {"incident": payload, "changed": ["status"]},
                        project_id=incident.project_id,
                        aggregate_type="incident",
                        aggregate_id=incident.id,
                        aggregate_version=incident.version,
                        lifecycle_version=grant.lifecycle_version,
                        actor=Actor(kind="user", id=str(principal.user_id)),
                    )
                    await uow.enqueue(
                        live,
                        Destination.live("incidents", live_project(incident.project_id)),
                    )
            return view

    async def timeline(
        self,
        principal: Principal,
        incident_id: UUID,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> PageDTO[TimelineEntryDTO]:
        grant = await self._access.require(
            principal, await self._project_id(incident_id), "project.read"
        )
        async with self._sessions() as session:
            uow = UnitOfWork(session)
            repo = uow.incidents
            incident = await repo.get(incident_id)
            if incident is None:
                raise IncidentNotFound
            if grant.has("report.read"):
                rows = await uow.timeline.for_incident(incident_id, limit + 1, _read_cursor(cursor))
                has_more = len(rows) > limit
                items = [TimelineEntryDTO.from_orm(item) for item in rows[:limit]]
            else:
                milestones = await uow.timeline.milestones(
                    incident_id, limit + 1, _read_cursor(cursor)
                )
                has_more = len(milestones) > limit
                items = [self._milestone_view(item) for item in milestones[:limit]]
            return PageDTO(
                items=items,
                next_cursor=_timeline_cursor(items[-1]) if has_more else None,
            )

    @staticmethod
    def _milestone_view(entry: TimelineMilestoneDTO) -> TimelineEntryDTO:
        match entry.event_type:
            case TimelineMilestone.INCIDENT_CREATED:
                title = "Инцидент создан"
            case TimelineMilestone.INCIDENT_UPDATED:
                title = "Инцидент изменён"
            case TimelineMilestone.INCIDENT_RESOLVED:
                title = "Инцидент закрыт"
            case TimelineMilestone.INCIDENT_REOPENED:
                title = "Инцидент открыт повторно"
            case TimelineMilestone.INVESTIGATION_CREATED:
                title = "Расследование запущено"
            case TimelineMilestone.INVESTIGATION_FINISHED:
                title = "Расследование завершено"
            case TimelineMilestone.REVIEW_CREATED:
                title = "Review добавлен"
        return TimelineEntryDTO(
            id=entry.id,
            incident_id=entry.incident_id,
            investigation_id=entry.investigation_id,
            event_type=entry.event_type,
            title=title,
            description="",
            service_ids=[],
            source={"source_type": "manual"},
            causality="observed",
            occurred_at=entry.occurred_at,
        )

    async def add_review(
        self,
        principal: Principal,
        incident_id: UUID,
        body: CreateReviewDTO,
        key: str | None = None,
    ) -> ReviewDTO:
        grant = await self._access.require(
            principal, await self._project_id(incident_id), "review.write"
        )
        if key is not None and (not key or len(key) > 200):
            raise InvalidRequestError("Нужен Idempotency-Key длиной до 200 символов")
        digest = None if key is None else request_hash(incident_id, asdict(body))
        row = None
        async with self._sessions.begin() as session:
            uow = UnitOfWork(session)
            repo = uow.incidents
            await uow.tombstones.require_active(grant.project_id)
            if key is not None:
                assert digest is not None
                row, fresh = await uow.idempotency_keys.reserve(
                    grant.project_id, principal.user_id, "review.create", key, digest
                )
                if row.request_hash != digest:
                    raise IdempotencyConflict
                if not fresh:
                    if row.response is None:
                        raise IncidentConflict("Незавершённый повтор запроса")
                    return _review_snapshot.validate_python(row.response["review"])
            incident = await repo.get(incident_id, lock=True)
            if incident is None:
                raise IncidentNotFound
            investigation = await repo.investigation(body.investigation_id)
            if investigation is None or investigation.incident_id != incident_id:
                raise IncidentNotFound
            if investigation.status not in {
                "completed",
                "inconclusive",
                "failed",
                "timed_out",
                "canceled",
            }:
                raise IncidentConflict("Review возможен после окончания расследования")
            if body.decision == "corrected" and not body.corrected_root_cause:
                raise InvalidRequestError("Для исправления нужна причина")
            review = Review(
                incident_id=incident_id,
                investigation_id=body.investigation_id,
                reviewer_id=principal.user_id,
                decision=body.decision,
                corrected_root_cause=body.corrected_root_cause,
                comment=body.comment,
            )
            uow.reviews.add(review)
            await uow.flush()
            uow.timeline.add_entry(
                incident_id,
                "review.created",
                "Review добавлен",
                body.comment,
                investigation_id=body.investigation_id,
            )
            await uow.flush()
            view = ReviewDTO.from_orm(review)
            payload = _review_snapshot.dump_python(view, mode="json")
            if row is not None:
                row.response = {"review": payload}
            await self._event(
                uow,
                incident,
                "review.created",
                principal.user_id,
                grant.lifecycle_version,
                {"review": payload},
            )
            return view

    async def reviews(
        self,
        principal: Principal,
        incident_id: UUID,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> PageDTO[ReviewDTO]:
        await self._access.require(principal, await self._project_id(incident_id), "report.read")
        async with self._sessions() as session:
            uow = UnitOfWork(session)
            repo = uow.incidents
            incident = await repo.get(incident_id)
            if incident is None:
                raise IncidentNotFound
            rows = await uow.reviews.for_incident(incident_id, limit + 1, _read_cursor(cursor))
            has_more = len(rows) > limit
            items = [ReviewDTO.from_orm(item) for item in rows[:limit]]
            next_cursor = None
            if has_more:
                data = [items[-1].created_at.isoformat(), str(items[-1].id)]
                next_cursor = (
                    base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")
                )
            return PageDTO(items=items, next_cursor=next_cursor)
