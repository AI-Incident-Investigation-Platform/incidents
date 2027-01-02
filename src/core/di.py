"""DI-провайдеры приложения."""

from collections.abc import AsyncIterator
from contextlib import AsyncExitStack
from dataclasses import dataclass

import httpx
from aiip_kit.access.checker import SESSION_PREFIX, DragonflyAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.access.source import HttpAclSource
from aiip_kit.api_tokens.reader import DragonflyApiTokenReader
from aiip_kit.errors import DependencyUnavailableError, NotAuthenticatedError
from aiip_kit.messaging.publisher import AmqpPublisher
from aiip_kit.messaging.topology import live_exchange
from aiip_kit.outbox.relay import OutboxRelay, RelaySettings
from aiip_kit.rate_limit import charge_user
from aiip_kit.service_auth.jwks import JwksKeys
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from aiip_kit.service_auth.verifier import JwtServiceTokenVerifier
from dishka import Provider, Scope, from_context, provide
from fastapi import Request
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from src.api.auth import BrowserAuth, CallbackAuth, ReportAuth
from src.api.incidents.service import IncidentService
from src.api.investigations.service import InvestigationService
from src.api.receipts.service import ReceiptService
from src.api.reports.service import ReportService
from src.core.ai.callbacks import CallbackService
from src.core.ai.client import HttpAiClient
from src.core.config import cfg
from src.core.db.connection import check_connection, connect
from src.core.db.models import outbox
from src.core.db.uow import UnitOfWork
from src.core.projects.catalog import ProjectsCatalog
from src.core.projects.config import HttpConfigSource
from src.core.projects.context import HttpProjectContextSource
from src.core.projects.receipts import HttpProjectReceipts
from src.core.projects.topology import ProjectsTopology
from src.core.security.authenticator import JwtUserAuthenticator
from src.worker.alerts.service import AlertWorker
from src.worker.cleanup import CleanupWorker
from src.worker.config import ConfigWorker
from src.worker.dispatch import DispatchWorker


@dataclass(frozen=True)
class Resources:
    """Ресурсы процесса, принадлежащие контейнеру приложения."""

    engine: AsyncEngine
    http: httpx.AsyncClient
    redis: Redis
    publisher: AmqpPublisher


class IncidentsProvider(Provider):
    scope = Scope.APP
    request = from_context(Request, scope=Scope.REQUEST)
    uow = provide(UnitOfWork, scope=Scope.REQUEST)

    @provide(scope=Scope.REQUEST)
    async def session(self, sessions: async_sessionmaker) -> AsyncIterator[AsyncSession]:
        async with sessions() as session:
            yield session

    @provide
    async def resources(self) -> AsyncIterator[Resources]:
        async with AsyncExitStack() as cleanup:
            engine = create_async_engine(
                cfg.database.async_database_url,
                pool_size=cfg.database.pool_size,
                max_overflow=cfg.database.max_overflow,
                pool_timeout=cfg.database.pool_timeout,
            )
            cleanup.push_async_callback(engine.dispose)
            event.listen(engine.sync_engine, "do_connect", connect)
            event.listen(engine.sync_engine, "checkout", check_connection)
            redis = Redis.from_url(cfg.cache.url, decode_responses=True)
            cleanup.push_async_callback(redis.aclose)
            http = httpx.AsyncClient(timeout=cfg.service.http_timeout)
            cleanup.push_async_callback(http.aclose)
            publisher = AmqpPublisher(cfg.rabbitmq.url, revisions=redis)
            cleanup.push_async_callback(publisher.close)
            yield Resources(engine=engine, http=http, redis=redis, publisher=publisher)

    @provide
    def sessions(self, resources: Resources) -> async_sessionmaker:
        return async_sessionmaker(resources.engine, expire_on_commit=False)

    @provide
    def keys(self, resources: Resources) -> JwksKeys:
        return JwksKeys(resources.http, f"{cfg.auth.url.rstrip('/')}/.well-known/jwks.json")

    @provide(scope=Scope.REQUEST)
    def browser_auth(self, keys: JwksKeys, resources: Resources, request: Request) -> BrowserAuth:
        async def authenticate(token: str | None) -> Principal:
            user = await JwtUserAuthenticator(keys).authenticate(token)
            route = request.scope["route"].path
            if route.startswith("/api/"):
                try:
                    if not await resources.redis.exists(f"{SESSION_PREFIX}{user.session_id}"):
                        raise NotAuthenticatedError
                except RedisError as exc:
                    raise DependencyUnavailableError("dragonfly") from exc
                await charge_user(resources.redis, user.user_id, request.method, route)
            return user

        return BrowserAuth(authenticate)

    @provide
    def callback_auth(self, keys: JwksKeys, resources: Resources) -> CallbackAuth:
        return CallbackAuth(JwtServiceTokenVerifier(keys, "main-ai-sink", redis=resources.redis))

    @provide
    def report_auth(self, keys: JwksKeys, resources: Resources) -> ReportAuth:
        return ReportAuth(JwtServiceTokenVerifier(keys, "incidents", redis=resources.redis))

    @provide
    def service_tokens(self, resources: Resources) -> AuthServiceTokenProvider:
        return AuthServiceTokenProvider(
            resources.http, cfg.auth.url, cfg.auth.client_id, cfg.auth.client_secret
        )

    @provide
    def access(
        self, resources: Resources, service_tokens: AuthServiceTokenProvider
    ) -> DragonflyAccessChecker:
        source = HttpAclSource(
            resources.http,
            cfg.projects.url,
            lambda: service_tokens.token("projects", ["projects.acl.read"]),
        )
        return DragonflyAccessChecker(resources.redis, source)

    @provide
    def ai_client(
        self, resources: Resources, service_tokens: AuthServiceTokenProvider
    ) -> HttpAiClient:
        return HttpAiClient(
            resources.http,
            cfg.ai_backend.url,
            lambda action: service_tokens.token("ai-backend", [f"ai.investigations.{action}"]),
        )

    @provide
    def project_context(
        self,
        resources: Resources,
        service_tokens: AuthServiceTokenProvider,
    ) -> HttpProjectContextSource:
        return HttpProjectContextSource(
            resources.http,
            cfg.projects.url,
            lambda: service_tokens.token("projects", ["projects.config.read"]),
        )

    @provide(scope=Scope.REQUEST)
    def callbacks(self, uow: UnitOfWork, source: HttpProjectContextSource) -> CallbackService:
        return CallbackService(uow, source)

    @provide
    def token_reader(
        self, resources: Resources, service_tokens: AuthServiceTokenProvider
    ) -> DragonflyApiTokenReader:
        return DragonflyApiTokenReader(
            resources.redis,
            resources.http,
            cfg.projects.url,
            lambda: service_tokens.token("projects", ["projects.tokens.read"]),
        )

    @provide(scope=Scope.REQUEST)
    def incidents(
        self, uow: UnitOfWork, access: DragonflyAccessChecker, resources: Resources
    ) -> IncidentService:
        return IncidentService(
            uow,
            access,
            topology=ProjectsTopology(resources.http, cfg.projects.url),
            catalog=ProjectsCatalog(resources.http, cfg.projects.url),
        )

    @provide(scope=Scope.REQUEST)
    def investigations(
        self, uow: UnitOfWork, access: DragonflyAccessChecker
    ) -> InvestigationService:
        return InvestigationService(uow, access)

    @provide(scope=Scope.REQUEST)
    def receipts(
        self,
        uow: UnitOfWork,
        access: DragonflyAccessChecker,
        token_reader: DragonflyApiTokenReader,
        browser_auth: BrowserAuth,
        resources: Resources,
        service_tokens: AuthServiceTokenProvider,
    ) -> ReceiptService:
        return ReceiptService(
            uow,
            access,
            token_reader,
            browser_auth.authenticate,
            redis=resources.redis,
            deployments=HttpProjectReceipts(
                resources.http,
                cfg.projects.url,
                lambda: service_tokens.token("projects", ["projects.receipts.read"]),
            ),
        )

    @provide(scope=Scope.REQUEST)
    def reports(self, uow: UnitOfWork, access: DragonflyAccessChecker) -> ReportService:
        return ReportService(uow, access)

    @provide
    def relay(self, sessions: async_sessionmaker, resources: Resources) -> OutboxRelay:
        settings = RelaySettings(independent_exchange=live_exchange("incidents"))
        return OutboxRelay(sessions, outbox, resources.publisher, settings)

    @provide(scope=Scope.REQUEST)
    def dispatch(
        self, uow: UnitOfWork, ai: HttpAiClient, callbacks: CallbackService
    ) -> DispatchWorker:
        return DispatchWorker(uow, ai, callbacks)

    alerts = provide(AlertWorker, scope=Scope.REQUEST)
    cleanup = provide(CleanupWorker, scope=Scope.REQUEST)

    @provide(scope=Scope.REQUEST)
    def config(
        self,
        uow: UnitOfWork,
        resources: Resources,
        service_tokens: AuthServiceTokenProvider,
    ) -> ConfigWorker:
        source = HttpConfigSource(
            resources.http,
            cfg.projects.url,
            lambda: service_tokens.token("projects", ["projects.config.read"]),
        )
        return ConfigWorker(uow, source)
