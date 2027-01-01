import base64
import binascii
import json
from datetime import datetime
from uuid import UUID

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal

from src.api.reports.dto import (
    InternalReportDTO,
    JsonObject,
    ReportAlertDTO,
    ReportIncidentDTO,
    ReportPageDTO,
)
from src.core.db.uow import UnitOfWork
from src.core.errors import InvalidRequestError, ReportNotFound


class ReportService:
    def __init__(self, uow: UnitOfWork, access: AccessChecker) -> None:
        self.uow = uow
        self._access = access

    async def _run_project(self, investigation_id: UUID) -> UUID:
        project_id = await self.uow.investigations.project_id(investigation_id)
        if project_id is None:
            raise ReportNotFound
        await self.uow.rollback()
        return project_id

    async def _incident_project(self, incident_id: UUID) -> UUID:
        project_id = await self.uow.incidents.project_id(incident_id)
        if project_id is None:
            raise ReportNotFound
        await self.uow.rollback()
        return project_id

    async def report(self, principal: Principal, investigation_id: UUID) -> JsonObject:
        await self._access.require(
            principal, await self._run_project(investigation_id), "report.read"
        )
        return (await self.internal_report(investigation_id)).report

    async def internal_report(self, investigation_id: UUID) -> InternalReportDTO:
        result = await self.uow.results.report(investigation_id)
        if result is None:
            raise ReportNotFound
        report, incident = result
        return InternalReportDTO(
            report=report,
            incident=ReportIncidentDTO(
                id=str(incident.id),
                project_id=str(incident.project_id),
                title=incident.title,
                severity=incident.severity,
                status=incident.status,
            ),
        )

    async def events(
        self, principal: Principal, investigation_id: UUID, *, after_sequence: int, limit: int
    ) -> ReportPageDTO[JsonObject]:
        await self._access.require(
            principal, await self._run_project(investigation_id), "report.read"
        )
        rows = await self.uow.events.events(investigation_id, after_sequence, limit + 1)
        has_more = len(rows) > limit
        rows = rows[:limit]
        return ReportPageDTO(
            items=[row.payload for row in rows],
            next_cursor=str(rows[-1].payload["sequence"]) if has_more else None,
        )

    async def hypotheses(
        self, principal: Principal, investigation_id: UUID
    ) -> ReportPageDTO[JsonObject]:
        await self._access.require(
            principal, await self._run_project(investigation_id), "report.read"
        )
        return ReportPageDTO(
            items=await self.uow.results.hypotheses(investigation_id),
            next_cursor=None,
        )

    async def evidence(
        self, principal: Principal, investigation_id: UUID, limit: int, cursor: str | None
    ) -> ReportPageDTO[JsonObject]:
        await self._access.require(
            principal, await self._run_project(investigation_id), "report.read"
        )
        after = None
        if cursor is not None:
            try:
                after = UUID(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode())
            except (ValueError, UnicodeDecodeError, binascii.Error) as exc:
                raise InvalidRequestError("Неверный cursor") from exc
        rows = await self.uow.evidence.for_investigation(
            investigation_id, after=after, limit=limit + 1
        )
        has_more = len(rows) > limit
        rows = rows[:limit]
        next_cursor = (
            base64.urlsafe_b64encode(str(rows[-1].id).encode()).decode().rstrip("=")
            if has_more
            else None
        )
        return ReportPageDTO(items=[row.data for row in rows], next_cursor=next_cursor)

    async def evidence_item(self, principal: Principal, evidence_id: UUID) -> JsonObject:
        item = await self.uow.evidence.get(evidence_id)
        if item is None:
            raise ReportNotFound
        investigation_id = item.investigation_id
        data = item.data
        await self._access.require(
            principal, await self._run_project(investigation_id), "report.read"
        )
        return data

    async def alerts(
        self, principal: Principal, incident_id: UUID, limit: int, cursor: str | None
    ) -> ReportPageDTO[ReportAlertDTO]:
        await self._access.require(
            principal, await self._incident_project(incident_id), "project.read"
        )
        before = None
        if cursor is not None:
            try:
                raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
                timestamp, alert_id = json.loads(raw)
                if not isinstance(alert_id, str):
                    raise ValueError
                before = datetime.fromisoformat(timestamp), UUID(alert_id)
            except (ValueError, TypeError, UnicodeDecodeError, binascii.Error) as exc:
                raise InvalidRequestError("Неверный cursor") from exc
        rows = await self.uow.alerts.incident_alerts(incident_id, limit + 1, before=before)
        has_more = len(rows) > limit
        rows = rows[:limit]
        next_cursor = None
        if has_more:
            data = [rows[-1].received_at.isoformat(), str(rows[-1].id)]
            next_cursor = base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")
        return ReportPageDTO(
            items=[
                ReportAlertDTO(
                    id=str(row.id),
                    incident_id=str(row.incident_id),
                    source=row.source,
                    source_event_id=row.source_event_id,
                    severity=row.payload["severity"],
                    title=row.payload["title"],
                    started_at=row.started_at.isoformat(),
                    received_at=row.received_at.isoformat(),
                    labels=row.payload.get("labels", {}),
                )
                for row in rows
            ],
            next_cursor=next_cursor,
        )
