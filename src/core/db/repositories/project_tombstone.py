from uuid import UUID

from aiip_kit.errors import ProjectNotFoundError
from sqlalchemy import text

from src.core.db.models import ProjectTombstone
from src.core.db.repositories.base import BaseRepository


class ProjectTombstoneRepository(BaseRepository[ProjectTombstone]):
    model = ProjectTombstone

    async def get(self, project_id: UUID) -> ProjectTombstone | None:
        return await self.session.get(ProjectTombstone, project_id)

    async def lock_project(self, project_id: UUID) -> None:
        await self.session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:project_id))"),
            {"project_id": f"incidents:{project_id}"},
        )

    async def active_locked(self, project_id: UUID) -> bool:
        await self.lock_project(project_id)
        return await self.get(project_id) is None

    async def require_active(self, project_id: UUID) -> None:
        if not await self.active_locked(project_id):
            raise ProjectNotFoundError(project_id)
