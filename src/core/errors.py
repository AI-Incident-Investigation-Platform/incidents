class InvalidRequestError(ValueError):
    """Ошибка пользовательского ввода с сообщением, безопасным для ответа API."""


class DomainNotFound(Exception):
    pass


class DomainConflict(Exception):
    pass


class IncidentNotFound(DomainNotFound):
    pass


class InvestigationNotFound(DomainNotFound):
    pass


class ReceiptNotFound(DomainNotFound):
    pass


class ReportNotFound(DomainNotFound):
    pass


class IncidentConflict(DomainConflict):
    pass


class InvestigationConflict(DomainConflict):
    pass


class CallbackConflict(DomainConflict):
    pass


class IdempotencyConflict(DomainConflict):
    """Один Idempotency-Key использован с другим телом запроса."""


class StaleIncident(DomainConflict):
    pass
