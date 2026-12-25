from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid7

from aiip_kit.errors import DependencyUnavailableError, TransientError
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination, live_project

from src.core.ai.dto import StartRequestDTO
from src.core.ai.schemas import ExecutionBudget
from src.core.db.models import (
    Alert,
    AutostartGate,
    CorrelationSlot,
    Incident,
    IngestReceipt,
    Investigation,
)
from src.core.db.uow import UnitOfWork
from src.core.event_payloads import incident_payload
from src.core.projects.context import HttpProjectContextSource
from src.worker.alerts.rules import (
    AlertData,
    correlation_key,
    payload_hash,
    same_episode,
    select_rule,
    should_autostart,
)


@dataclass(frozen=True)
class AlertCommand:
    project_id: UUID
    alert: AlertData
    receipt_id: UUID
    token_id: UUID
    received_at: datetime


class AlertWorker:
    def __init__(self, uow: UnitOfWork, source: HttpProjectContextSource) -> None:
        self._source = source
        self.uow = uow

    async def handle(self, command: AlertCommand, message: MessageV1) -> None:
        names: dict[UUID, str] | None = {}
        alert = command.alert
        now = datetime.now(UTC)
        if now - command.received_at <= timedelta(minutes=15) and (
            message.expires_at is None or now <= message.expires_at
        ):
            try:
                alias = None
                if message.data.get("format") == "alertmanager":
                    alias = alert.labels.get("service") or alert.labels.get("service_name")
                services = await self._source.alert_services(
                    command.project_id,
                    alert.environment_id,
                    list(dict.fromkeys(alert.service_ids)),
                    alias,
                )
            except DependencyUnavailableError:
                raise TransientError("projects unavailable") from None
            else:
                if services is None:
                    names = None
                else:
                    names = {
                        item.id: item.name
                        for item in services
                        if item.project_id == command.project_id
                        and item.environment_id == alert.environment_id
                        and (
                            item.id in alert.service_ids or (alias and alias in item.external_names)
                        )
                    }
                    if alias and len(names) != 1:
                        names = {}
        await self._process(command, message, names)
        await self.uow.commit()

    async def _process(
        self, command: AlertCommand, message: MessageV1, names: dict[UUID, str] | None
    ) -> None:
        project_id = command.project_id
        alert = command.alert
        receipt_id = command.receipt_id
        token_id = command.token_id
        received_at = command.received_at
        now = datetime.now(UTC)
        if not await self.uow.accept_message("alert.received", message):
            return
        await self.uow.tombstones.lock_project(project_id)
        deleted, receipt, existing = await self.uow.alerts.delivery_state(
            project_id, receipt_id, alert.source, alert.source_event_id
        )
        if deleted:
            return
        if receipt is not None:
            if receipt.project_id != project_id:
                return
            if receipt.status != "rejected" or receipt.reason != "expired":
                return
            receipt.token_id = token_id
            receipt.received_at = received_at
            receipt.status = "queued"
            receipt.reason = None
            receipt.resource_id = None
            receipt.incident_id = None
            receipt.processed_at = None
        else:
            receipt = IngestReceipt(
                id=receipt_id,
                project_id=project_id,
                token_id=token_id,
                kind="alert",
                status="queued",
                received_at=received_at,
            )
        await self._record(command, message, receipt, existing, now, names)
        self.uow.receipts.add(receipt)

    async def _record(
        self,
        command: AlertCommand,
        message: MessageV1,
        receipt: IngestReceipt,
        existing: Alert | None,
        now: datetime,
        names: dict[UUID, str] | None,
    ) -> None:
        project_id = command.project_id
        alert = command.alert
        received_at = command.received_at
        if message.expires_at and now > message.expires_at:
            self._reject(receipt, "expired", now)
            return
        if now - received_at > timedelta(minutes=15):
            self._reject(receipt, "expired", now)
            return
        digest = payload_hash(alert)
        if existing is not None:
            receipt.status = "duplicate" if existing.payload_hash == digest else "rejected"
            receipt.reason = None if existing.payload_hash == digest else "incompatible_duplicate"
            receipt.resource_id = existing.id
            receipt.incident_id = existing.incident_id
            receipt.processed_at = now
            return
        if names is None:
            self._reject(receipt, "invalid_environment_id", now)
            return
        if message.data.get("format") == "alertmanager":
            # Хеш повторной доставки зависит от входа, а не от текущего каталога.
            alert = alert.model_copy(update={"service_ids": list(names)})
        if set(alert.service_ids) != names.keys():
            self._reject(receipt, "invalid_service_id", now)
            return
        config = await self.uow.configs.latest(project_id)
        snapshot = config.snapshot if config else {}
        rule = select_rule(alert, snapshot.get("rules", []))
        daily_limit = int(snapshot.get("alert_daily_limit", 10_000))
        if not await self.uow.quotas.consume(project_id, now.date(), daily_limit):
            self._reject(receipt, "daily_quota_exceeded", now)
            return
        correlation = rule.get("correlation", {}) if rule else {}
        key = correlation_key(alert, correlation.get("keys") if rule else None)
        slot = await self.uow.correlation_slots.get(project_id, key)
        incident = None
        if slot is not None and same_episode(slot.episode_until, now):
            incident_id = slot.incident_id
            incident = await self.uow.incidents.get(incident_id, lock=True)
            assert incident is not None
            if incident.status == "resolved":
                incident = None
        if incident is None:
            hourly_limit = snapshot.get("budgets", {}).get("max_incidents_per_hour")
            if hourly_limit is not None and not await self.uow.quotas.consume(
                project_id, now.date(), int(hourly_limit), f"incidents:{now.hour:02d}"
            ):
                self._reject(receipt, "incident_quota_exceeded", now)
                return
            incident = Incident(
                project_id=project_id,
                environment_id=alert.environment_id,
                display_number=await self.uow.incidents.next_display_number(project_id),
                title=alert.title,
                description=alert.description,
                severity=alert.severity,
                status="open",
                source=alert.source,
                detected_at=alert.started_at,
                version=1,
            )
            await self.uow.incidents.add_with_services(incident, names)
            self.uow.timeline.add_entry(
                incident.id, "incident.created", "Инцидент создан", "Алерт получен"
            )
            incident_id = incident.id
            episode_until = now + timedelta(
                seconds=int(
                    correlation.get(
                        "window_seconds", snapshot.get("correlation_window_seconds", 900)
                    )
                )
            )
            if slot is None:
                self.uow.correlation_slots.add(
                    CorrelationSlot(
                        project_id=project_id,
                        correlation_key=key,
                        incident_id=incident_id,
                        episode_until=episode_until,
                    )
                )
            else:
                slot.incident_id = incident_id
                slot.episode_until = episode_until
            event = message.caused(
                "incident.created",
                "incidents",
                {
                    "incident": {
                        "id": str(incident.id),
                        "title": incident.title,
                        "description": incident.description,
                        "project_id": str(incident.project_id),
                        "environment_id": str(incident.environment_id),
                        "service_ids": [str(value) for value in names],
                        "severity": incident.severity,
                        "status": incident.status,
                        "source": incident.source,
                        "detected_at": incident.detected_at.isoformat(),
                        "created_at": incident.created_at.isoformat(),
                        "updated_at": incident.updated_at.isoformat(),
                        "resolved_at": None,
                        "latest_investigation_id": None,
                        "alert_fingerprint": key,
                    }
                },
                kind="event",
                aggregate_type="incident",
                aggregate_id=incident_id,
                aggregate_version=1,
            )
            await self.uow.enqueue(event, Destination.event("incidents", "incident.created"))
            await self.uow.enqueue(
                event.model_copy(update={"message_id": uuid7(), "causation_id": event.message_id}),
                Destination.live("incidents", live_project(incident.project_id)),
            )
        item = Alert(
            id=uuid7(),
            project_id=project_id,
            environment_id=alert.environment_id,
            token_id=command.token_id,
            source=alert.source,
            source_event_id=alert.source_event_id,
            payload_hash=digest,
            payload=alert.model_dump(mode="json"),
            incident_id=incident_id,
            started_at=alert.started_at,
            received_at=received_at,
        )
        self.uow.alerts.add(item)
        receipt.status = "accepted"
        receipt.resource_id = item.id
        receipt.incident_id = incident_id
        receipt.processed_at = now
        if rule is not None and should_autostart(alert, rule.get("autostart", {})):
            await self._autostart(message, incident, snapshot, rule, now)

    async def _autostart(
        self,
        message: MessageV1,
        incident: Incident,
        snapshot: dict,
        rule: dict,
        now: datetime,
    ) -> None:
        if incident.status == "resolved":
            return
        if await self.uow.incidents.active_investigation(incident.id):
            return
        gate = await self.uow.autostart_gates.get(incident.project_id, incident.id)
        if gate is not None and gate.next_allowed_at > now:
            return
        budgets = snapshot.get("budgets", {})
        daily_limit = int(budgets.get("max_investigations_per_day", 100))
        if not await self.uow.quotas.consume(
            incident.project_id, now.date(), daily_limit, "investigations"
        ):
            return
        budget = ExecutionBudget.model_validate(budgets.get("agent_budget", {}))
        history = await self.uow.investigations.history(incident.id)
        run = Investigation(
            incident_id=incident.id,
            project_id=incident.project_id,
            attempt=max((item.attempt for item in history), default=0) + 1,
            status="pending",
            snapshot={
                "incident_id": str(incident.id),
                "version": incident.version,
                "title": incident.title,
                "severity": incident.severity,
                "lifecycle_version": message.lifecycle_version,
                "rule_id": rule.get("id"),
            },
            budget=budget.model_dump(),
            context_note=None,
            admission_state="not_sent",
            created_at=now,
            deadline=now + timedelta(seconds=budget.timeout_seconds),
            current_step=0,
            tool_calls_count=0,
        )
        self.uow.investigations.add(run)
        cooldown = max(0, int(rule.get("autostart", {}).get("cooldown_seconds", 0)))
        if gate is None:
            self.uow.autostart_gates.add(
                AutostartGate(
                    project_id=incident.project_id,
                    incident_id=incident.id,
                    next_allowed_at=now + timedelta(seconds=cooldown),
                )
            )
        else:
            gate.next_allowed_at = now + timedelta(seconds=cooldown)
        incident.status = "investigating"
        incident.updated_at = now
        incident.version += 1
        await self.uow.flush()
        services = await self.uow.incidents.services(incident.id)
        run.snapshot = {
            **run.snapshot,
            "start_request": StartRequestDTO(
                investigation_id=run.id,
                incident_id=incident.id,
                project_id=incident.project_id,
                environment_id=incident.environment_id,
                service_ids=tuple(item.service_id for item in services),
                detected_at=incident.detected_at,
                alert_summary=incident.title,
                budget=budget.to_dto(),
                attempt=run.attempt,
                parent_investigation_id=None,
            ).to_payload(),
        }
        self.uow.timeline.add_entry(
            incident.id,
            "investigation.created",
            "Расследование запущено автоматически",
            f"Попытка {run.attempt}",
            investigation_id=run.id,
        )
        changed = message.caused(
            "incident.updated",
            "incidents",
            {
                "incident": await incident_payload(self.uow.incidents, incident),
                "changed": ["status"],
            },
            kind="event",
            aggregate_type="incident",
            aggregate_id=incident.id,
            aggregate_version=incident.version,
            actor=Actor(kind="service", id="incidents"),
        )
        await self.uow.enqueue(
            changed,
            Destination.live("incidents", live_project(incident.project_id)),
        )

    @staticmethod
    def _reject(receipt: IngestReceipt, reason: str, now: datetime) -> None:
        receipt.status = "rejected"
        receipt.reason = reason
        receipt.processed_at = now
