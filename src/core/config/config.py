import tomllib
from pathlib import Path
from typing import ClassVar
from urllib.parse import quote

from pydantic import BaseModel, Field
from pydantic_settings import (
    BaseSettings,
    EnvSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    TomlConfigSettingsSource,
)

from src.core.config.exc import ConfigIncompleteError

BASE_DIR = Path(__file__).parent.parent.parent.parent
TOML_SETTINGS_PATH = BASE_DIR / "config.toml"

PATHS_SOURCES: list[tuple[Path, type[PydanticBaseSettingsSource]]] = [
    (TOML_SETTINGS_PATH, TomlConfigSettingsSource),
]


class Service(BaseModel):
    name: str = "incidents"
    version: ClassVar[str] = tomllib.loads(
        (BASE_DIR / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]["version"]
    port: int = 8006
    bind_host: str = "0.0.0.0"
    allowed_origins: tuple[str, ...] = ("http://localhost", "https://localhost")
    worker_shutdown_seconds: float = Field(default=5, gt=0)
    worker_cancel_seconds: float = Field(default=5, gt=0)
    http_timeout: float = Field(default=2, gt=0)


class Database(BaseModel):
    postgres_host: str = ""
    postgres_port: int = 5432
    postgres_db: str = "incidents"
    postgres_username: str = ""
    postgres_password: str = ""
    pool_size: int = Field(default=3, ge=1)
    max_overflow: int = Field(default=0, ge=0)
    pool_timeout: float = Field(default=0.5, gt=0)

    @property
    def async_database_url(self) -> str:
        user = quote(self.postgres_username, safe="")
        password = quote(self.postgres_password, safe="")
        return f"postgresql+asyncpg://{user}:{password}@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"


class Cache(BaseModel):
    host: str = ""
    port: int = 6379
    password: str = ""
    db: int = 0
    key_prefix: str = "incidents:"

    @property
    def url(self) -> str:
        password = quote(self.password, safe="")
        return f"redis://:{password}@{self.host}:{self.port}/{self.db}"


class Rabbitmq(BaseModel):
    url: str = ""


class Auth(BaseModel):
    url: str = "http://auth.apps:8001"
    client_id: str = "incidents"
    client_secret: str = ""


class AlertQueue(BaseModel):
    prefetch: int = Field(default=8, ge=1)
    max_messages: int = Field(default=1000, ge=1)
    max_bytes: int = Field(default=16 * 1024 * 1024, ge=1)
    message_ttl_ms: int = Field(default=15 * 60 * 1000, ge=1)


class Projects(BaseModel):
    url: str = "http://projects.apps:8003"
    timeout: float = Field(default=2, gt=0)


class AiBackend(BaseModel):
    url: str = "http://ai-backend.apps:8000"
    timeout: float = 5.0


class Config(BaseSettings):
    model_config = SettingsConfigDict(
        extra="ignore",
        toml_file=TOML_SETTINGS_PATH,
        env_nested_delimiter="__",
    )

    service: Service = Service()
    database: Database = Database()
    cache: Cache = Cache()
    rabbitmq: Rabbitmq = Rabbitmq()
    auth: Auth = Auth()
    projects: Projects = Projects()
    alert_queue: AlertQueue = AlertQueue()
    ai_backend: AiBackend = AiBackend()

    def check_required(self) -> None:
        required = {
            "database.postgres_host": self.database.postgres_host,
            "database.postgres_db": self.database.postgres_db,
            "database.postgres_username": self.database.postgres_username,
            "database.postgres_password": self.database.postgres_password,
            "cache.host": self.cache.host,
            "cache.password": self.cache.password,
            "rabbitmq.url": self.rabbitmq.url,
            "auth.url": self.auth.url,
            "auth.client_id": self.auth.client_id,
            "auth.client_secret": self.auth.client_secret,
            "projects.url": self.projects.url,
            "ai_backend.url": self.ai_backend.url,
        }
        missing = tuple(name for name, value in required.items() if not value.strip())
        if missing:
            raise ConfigIncompleteError(missing)

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # переменные окружения перебивают config.toml: так хостовой запуск
        # переопределяет адреса кластера, не трогая сам файл
        active_sources = [method(settings_cls) for path, method in PATHS_SOURCES if path.exists()]
        return (EnvSettingsSource(settings_cls), *active_sources)


cfg = Config()  # type: ignore[call-arg]
