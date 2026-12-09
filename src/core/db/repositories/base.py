from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models.base import Base


class BaseRepository[ModelType: Base]:
    model: type[ModelType]

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    def add(self, obj: ModelType) -> None:
        self.session.add(obj)
