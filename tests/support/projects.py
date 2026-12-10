from unittest.mock import Mock

from aiip_kit.access.checker import AccessChecker
from aiip_kit.messaging.message import MessageV1
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.api.incidents.service import IncidentService
from src.core.ai.callbacks import CallbackService
from src.core.db.uow import UnitOfWork
from src.core.projects.catalog import IncidentCatalog
from src.core.projects.context import HttpProjectContextSource
from src.core.projects.topology import ProjectsTopology
from src.worker.cleanup import CleanupWorker


def incident_service(
    uow: UnitOfWork, access: AccessChecker, *, catalog: IncidentCatalog
) -> IncidentService:
    topology = Mock(spec=ProjectsTopology)
    topology.counts.side_effect = AssertionError("Unexpected topology request")
    return IncidentService(uow, access, catalog=catalog, topology=topology)


def callback_service(uow: UnitOfWork) -> CallbackService:
    source = Mock(spec=HttpProjectContextSource)
    source.fetch.side_effect = AssertionError("Unexpected projects context request")
    return CallbackService(uow, source)


async def handle_cleanup(
    sessions: async_sessionmaker[AsyncSession], message: MessageV1, attempt: int
) -> None:
    async with sessions() as session:
        await CleanupWorker(UnitOfWork(session)).handle(message, attempt)
