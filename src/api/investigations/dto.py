from dataclasses import dataclass
from uuid import UUID

from src.core.ai.dto import InvestigationDetailsDTO


@dataclass(frozen=True)
class InvestigationsPageDTO:
    items: list[InvestigationDetailsDTO]
    next_cursor: str | None = None


@dataclass(frozen=True)
class CancelAckDTO:
    investigation_id: UUID
    status: str
