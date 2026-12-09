from dishka import Provider, Scope, make_async_container
from fastapi import FastAPI
from pytest import MonkeyPatch
from starlette.datastructures import State

from src.main import app


def app_with_dependencies(monkeypatch: MonkeyPatch, dependencies: dict[type, object]) -> FastAPI:
    provider = Provider(scope=Scope.APP)
    for dependency in dependencies:
        provider.from_context(provides=dependency)
    monkeypatch.setattr(
        app,
        "state",
        State({"dishka_container": make_async_container(provider, context=dependencies)}),
    )
    return app
