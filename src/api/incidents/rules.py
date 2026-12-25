from typing import Any

from src.core.errors import IncidentConflict, InvalidRequestError


def resolve_status(current: str, target: str, *, active_investigation: bool) -> str:
    if target not in {"open", "resolved"}:
        raise InvalidRequestError("Недопустимый статус")
    if target == "resolved" and current != "resolved" and active_investigation:
        raise IncidentConflict("Активное расследование мешает закрыть инцидент")
    if target == "open" and current != "resolved" and current != "open":
        raise IncidentConflict("Повторное открытие возможно после Resolve")
    return target


def validate_patch(values: dict[str, Any]) -> dict[str, Any]:
    allowed = {"title", "description", "severity", "service_ids"}
    if not values or set(values) - allowed:
        raise InvalidRequestError("Нет допустимых полей для изменения")
    if "service_ids" in values and values["service_ids"] is None:
        raise InvalidRequestError("Ожидается список сервисов")
    if "title" in values:
        title = values["title"]
        if not isinstance(title, str) or not title.strip() or len(title) > 300:
            raise InvalidRequestError("Заголовок должен содержать от 1 до 300 символов")
        values["title"] = title.strip()
    if "severity" in values and values["severity"] not in {"critical", "high", "medium", "low"}:
        raise InvalidRequestError("Недопустимая серьёзность")
    return values
