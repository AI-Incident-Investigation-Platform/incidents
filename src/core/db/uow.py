from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination
from aiip_kit.outbox.inbox import InboxGuard
from aiip_kit.outbox.writer import OutboxWriter
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import inbox, outbox
from src.core.db.repositories.alert import AlertRepository
from src.core.db.repositories.autostart_gate import AutostartGateRepository
from src.core.db.repositories.cleanup import CleanupRepository
from src.core.db.repositories.correlation_slot import CorrelationSlotRepository
from src.core.db.repositories.dispatch import DispatchRepository
from src.core.db.repositories.evidence import EvidenceRepository
from src.core.db.repositories.hypothesis import HypothesisRepository
from src.core.db.repositories.idempotency_key import IdempotencyKeyRepository
from src.core.db.repositories.incident import IncidentRepository
from src.core.db.repositories.ingest_receipt import IngestReceiptRepository
from src.core.db.repositories.investigation import InvestigationRepository
from src.core.db.repositories.investigation_event import InvestigationEventRepository
from src.core.db.repositories.investigation_result import InvestigationResultRepository
from src.core.db.repositories.project_config import ProjectConfigRepository
from src.core.db.repositories.project_tombstone import ProjectTombstoneRepository
from src.core.db.repositories.quota_counter import QuotaCounterRepository
from src.core.db.repositories.rca_report import RcaReportRepository
from src.core.db.repositories.review import ReviewRepository
from src.core.db.repositories.timeline_entry import TimelineEntryRepository


class UnitOfWork:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self.incidents = IncidentRepository(session)
        self.investigations = InvestigationRepository(session)
        self.dispatch = DispatchRepository(session)
        self.idempotency_keys = IdempotencyKeyRepository(session)
        self.alerts = AlertRepository(session)
        self.events = InvestigationEventRepository(session)
        self.results = InvestigationResultRepository(session)
        self.evidence = EvidenceRepository(session)
        self.hypotheses = HypothesisRepository(session)
        self.reports = RcaReportRepository(session)
        self.reviews = ReviewRepository(session)
        self.timeline = TimelineEntryRepository(session)
        self.receipts = IngestReceiptRepository(session)
        self.configs = ProjectConfigRepository(session)
        self.tombstones = ProjectTombstoneRepository(session)
        self.correlation_slots = CorrelationSlotRepository(session)
        self.quotas = QuotaCounterRepository(session)
        self.autostart_gates = AutostartGateRepository(session)
        self.cleanup = CleanupRepository(session)
        self._outbox = OutboxWriter(outbox)
        self._inbox = InboxGuard(inbox)

    async def accept_message(self, handler: str, message: MessageV1) -> bool:
        return await self._inbox.accept(self._session, handler, message)

    async def processed_message_hash(self, handler: str, message: MessageV1) -> str | None:
        return await self._session.scalar(
            select(inbox.c.payload_hash).where(
                inbox.c.handler == handler,
                inbox.c.message_id == message.message_id,
            )
        )

    async def enqueue(self, message: MessageV1, destination: Destination) -> None:
        await self._outbox.add(self._session, message, destination)

    async def flush(self) -> None:
        await self._session.flush()

    async def commit(self) -> None:
        await self._session.commit()

    async def rollback(self) -> None:
        await self._session.rollback()
