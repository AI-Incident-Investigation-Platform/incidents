from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Annotated

from aiip_kit.access.model import Principal
from aiip_kit.service_auth.verifier import ServiceTokenVerifier
from dishka.integrations.fastapi import FromDishka, inject
from fastapi import Cookie, Depends


@dataclass(frozen=True)
class BrowserAuth:
    authenticate: Callable[[str | None], Awaitable[Principal]]


@dataclass(frozen=True)
class CallbackAuth:
    verifier: ServiceTokenVerifier


@dataclass(frozen=True)
class ReportAuth:
    verifier: ServiceTokenVerifier


@inject
async def browser_principal(
    auth: FromDishka[BrowserAuth], access_token: Annotated[str | None, Cookie()] = None
) -> Principal:
    return await auth.authenticate(access_token)


BrowserPrincipal = Annotated[Principal, Depends(browser_principal)]
