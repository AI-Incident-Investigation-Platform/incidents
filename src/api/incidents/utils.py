import base64
import binascii
import json
from datetime import datetime
from uuid import UUID

from src.core.errors import InvalidRequestError


def encode_cursor(timestamp: datetime, item_id: UUID) -> str:
    data = [timestamp.isoformat(), str(item_id)]
    return base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")


def read_cursor(value: str | None) -> tuple[datetime, UUID] | None:
    if value is None:
        return None
    try:
        raw = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
        timestamp, item_id = json.loads(raw)
        if not isinstance(item_id, str):
            raise ValueError
        return datetime.fromisoformat(timestamp), UUID(item_id)
    except (ValueError, TypeError, UnicodeDecodeError, binascii.Error) as exc:
        raise InvalidRequestError("Неверный cursor") from exc
