from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class DispatchClaim:
    investigation_id: UUID
    lease_token: UUID
    admission_state: str
    request: dict


@dataclass(frozen=True)
class CancelClaim:
    investigation_id: UUID
    lease_token: UUID
    admission_state: str


@dataclass(frozen=True)
class ResultClaim:
    investigation_id: UUID
    incident_id: UUID
    lease_token: UUID
