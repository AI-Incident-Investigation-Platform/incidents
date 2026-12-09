from unittest.mock import Mock

from aiip_kit.access.checker import AccessChecker
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.api.incidents.service import IncidentService
from src.core.ai.callbacks import CallbackService
from src.core.projects.catalog import IncidentCatalog
from src.core.projects.context import HttpProjectContextSource
from src.core.projects.topology import ProjectsTopology


def incident_service(
    sessions: async_sessionmaker[AsyncSession], access: AccessChecker, *, catalog: IncidentCatalog
) -> IncidentService:
    topology = Mock(spec=ProjectsTopology)
    topology.counts.side_effect = AssertionError("Unexpected topology request")
    return IncidentService(sessions, access, catalog=catalog, topology=topology)


def callback_service(sessions: async_sessionmaker[AsyncSession]) -> CallbackService:
    source = Mock(spec=HttpProjectContextSource)
    source.fetch.side_effect = AssertionError("Unexpected projects context request")
    return CallbackService(sessions, source)
