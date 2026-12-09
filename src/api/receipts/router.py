from typing import Annotated
from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Cookie, Header

from src.api.receipts.schemas import ReceiptView
from src.api.receipts.service import ReceiptService

router = APIRouter(prefix="/api/v1/ingest", tags=["ingest receipts"], route_class=DishkaRoute)


@router.get("/receipts/{receipt_id}")
async def get(
    receipt_id: UUID,
    service: FromDishka[ReceiptService],
    access_token: Annotated[str | None, Cookie()] = None,
    x_ingest_key: Annotated[str | None, Header(alias="X-Ingest-Key")] = None,
) -> ReceiptView:
    return ReceiptView.model_validate(await service.get(receipt_id, access_token, x_ingest_key))
