from src.core.db.enums import TERMINAL_INVESTIGATION_STATUSES
from src.core.errors import InvestigationConflict


def next_attempt(latest: int, *, active: bool) -> int:
    if active:
        raise InvestigationConflict("У инцидента уже идёт расследование")
    return latest + 1


def retry_allowed(status: str) -> bool:
    return status in TERMINAL_INVESTIGATION_STATUSES
