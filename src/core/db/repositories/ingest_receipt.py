from uuid import UUID

from src.core.db.dto.ingest_receipt import IngestReceiptDTO
from src.core.db.models import IngestReceipt
from src.core.db.repositories.base import BaseRepository


class IngestReceiptRepository(BaseRepository[IngestReceipt]):
    model = IngestReceipt

    async def get(self, receipt_id: UUID) -> IngestReceipt | None:
        return await self.session.get(IngestReceipt, receipt_id)

    async def view(self, receipt_id: UUID) -> IngestReceiptDTO | None:
        row = await self.get(receipt_id)
        return IngestReceiptDTO.from_orm(row) if row is not None else None
