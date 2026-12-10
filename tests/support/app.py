from collections.abc import AsyncIterator, Callable

from dishka import Provider, Scope, make_async_container
from fastapi import FastAPI
from pytest import MonkeyPatch
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.datastructures import State

from src.core.db.uow import UnitOfWork
from src.main import app


def app_with_dependencies(
    monkeypatch: MonkeyPatch,
    dependencies: dict[type, object],
    *,
    sessions: async_sessionmaker[AsyncSession] | None = None,
    request_services: dict[type, Callable[[UnitOfWork], object]] | None = None,
) -> FastAPI:
    provider = Provider(scope=Scope.APP)
    for dependency in dependencies:
        provider.from_context(provides=dependency)
    if request_services is not None:
        assert sessions is not None
        session_factory = sessions

        async def uow() -> AsyncIterator[UnitOfWork]:
            async with session_factory() as session:
                yield UnitOfWork(session)

        def factory_for(factory: Callable[[UnitOfWork], object]) -> Callable[[UnitOfWork], object]:
            def build(uow: UnitOfWork) -> object:
                return factory(uow)

            return build

        provider.provide(uow, scope=Scope.REQUEST)
        for dependency, factory in request_services.items():
            provider.provide(factory_for(factory), provides=dependency, scope=Scope.REQUEST)
    monkeypatch.setattr(
        app,
        "state",
        State({"dishka_container": make_async_container(provider, context=dependencies)}),
    )
    return app
