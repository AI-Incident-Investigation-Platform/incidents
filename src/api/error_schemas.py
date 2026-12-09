from pydantic import BaseModel


class ErrorDetail(BaseModel):
    field: str
    message: str


class ValidationDetails(BaseModel):
    errors: list[ErrorDetail]


class ValidationErrorBody(BaseModel):
    code: str
    message: str
    request_id: str
    details: ValidationDetails | None = None


class ValidationProblem(BaseModel):
    error: ValidationErrorBody
