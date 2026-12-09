from uuid import UUID

from sqlalchemy import select

from src.core.db.models import ProjectConfig
from src.core.db.repositories.base import BaseRepository


class ProjectConfigRepository(BaseRepository[ProjectConfig]):
    model = ProjectConfig

    async def latest(self, project_id: UUID) -> ProjectConfig | None:
        return await self.session.scalar(
            select(ProjectConfig)
            .where(ProjectConfig.project_id == project_id)
            .order_by(ProjectConfig.version.desc())
            .limit(1)
        )

    async def get(self, project_id: UUID, version: int) -> ProjectConfig | None:
        return await self.session.get(ProjectConfig, (project_id, version))
