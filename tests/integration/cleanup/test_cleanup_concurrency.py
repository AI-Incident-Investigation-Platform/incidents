import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from uuid import UUID, uuid7

import pytest
import pytest_asyncio
from aiip_kit.errors import InboxConflictError
from aiip_kit.messaging.message import MessageV1
from sqlalchemy import func, insert, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.core.db.models import Evidence, Incident, Investigation, ProjectTombstone, inbox, outbox
from src.core.db.repositories.cleanup import TABLE_FILTERS, CleanupRepository
from tests.support.projects import handle_cleanup


@pytest_asyncio.fixture
async def sessions() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(os.environ["AIIP_TEST_DATABASE_URL"])
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


async def seed_project(
    sessions: async_sessionmaker[AsyncSession], project_id: UUID, attempts: int = 1
) -> UUID:
    incident_id = uuid7()
    investigation_ids = [uuid7() for _ in range(attempts)]
    async with sessions.begin() as session:
        session.add(
            Incident(
                id=incident_id,
                project_id=project_id,
                environment_id=uuid7(),
                display_number=1,
                title="Cleanup",
                severity="high",
                source="manual",
                detected_at=datetime.now(UTC),
            )
        )
        await session.flush()
        # Отдельные INSERT сохраняют порядок FK независимо от ORM-сортировки.
        for index, investigation_id in enumerate(investigation_ids):
            await session.execute(
                insert(Investigation).values(
                    id=investigation_id,
                    incident_id=incident_id,
                    project_id=project_id,
                    attempt=index + 1,
                    status="failed",
                    snapshot={},
                    created_at=datetime.now(UTC),
                    parent_investigation_id=investigation_ids[index - 1] if index else None,
                )
            )
        session.add(
            Evidence(
                investigation_id=investigation_ids[-1],
                kind="log",
                title="Cleanup evidence",
                data={},
            )
        )
    return incident_id


def deleting(project_id: UUID) -> MessageV1:
    return MessageV1.event(
        "project.deleting",
        "projects",
        {"project_id": str(project_id)},
        project_id=project_id,
        lifecycle_version=1,
    )


@pytest.mark.asyncio
@pytest.mark.case(id="INC-CLN-001")
async def test_cleanup_retry_chain_and_project_isolation(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    batches: list[int] = []
    original = CleanupRepository.delete_batch
    interrupted = False

    async def capture(
        self: CleanupRepository, table: str, predicate: str, project_id: UUID, limit: int = 500
    ) -> int:
        nonlocal interrupted
        if table == "investigations" and batches and not interrupted:
            interrupted = True
            raise asyncio.CancelledError
        deleted = await original(self, table, predicate, project_id, limit)
        if table == "investigations":
            batches.append(deleted)
        return deleted

    monkeypatch.setattr(CleanupRepository, "delete_batch", capture)
    project_id, other_id = uuid7(), uuid7()
    await seed_project(sessions, project_id, attempts=501)
    other_incident = await seed_project(sessions, other_id)
    message = deleting(project_id)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(handle_cleanup(sessions, message, 1), timeout=60)
    assert batches == [500]
    async with sessions() as session:
        remaining = select(Investigation.attempt).where(Investigation.project_id == project_id)
        assert (await session.scalars(remaining)).all() == [1]
        assert await session.get(Incident, other_incident) is not None
        assert await session.get(ProjectTombstone, project_id) is not None
        assert (await session.scalars(select(inbox.c.handler))).all() == [
            "project.deleting.reservation"
        ]
        assert await session.scalar(select(func.count()).select_from(outbox)) == 0

    await asyncio.wait_for(handle_cleanup(sessions, message, 2), timeout=60)
    await handle_cleanup(sessions, message, 3)
    assert batches == [500, 1, 0]

    async with sessions() as session:
        assert await session.scalar(select(Incident.id)) == other_incident
        assert await session.scalar(select(Investigation.project_id)) == other_id
        assert await session.scalar(select(func.count()).select_from(Evidence)) == 1
        assert await session.get(ProjectTombstone, project_id) is not None
        assert await session.get(ProjectTombstone, other_id) is None
        bodies = (await session.scalars(select(outbox.c.body))).all()
        assert len(bodies) == 1
        assert bodies[0]["type"] == "cleanup.completed"
        assert bodies[0]["project_id"] == str(project_id)
        assert bodies[0]["causation_id"] == str(message.message_id)
        assert (
            await session.scalar(
                select(func.count()).select_from(inbox).where(inbox.c.handler == "project.deleting")
            )
            == 1
        )


@pytest.mark.asyncio
@pytest.mark.case(id="INC-CLN-005")
async def test_outbox_cleanup_shares_purge_lock(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    project_id = uuid7()
    predicate = dict(TABLE_FILTERS)["outbox"]
    key = "hashtext('aiip_kit.outbox.purge'), hashtext('outbox')"
    exclusive = text(f"SELECT pg_try_advisory_xact_lock({key})")
    shared = text(f"SELECT pg_try_advisory_xact_lock_shared({key})")
    async with sessions() as cleanup, sessions() as observer:
        await cleanup.execute(
            insert(outbox).values(
                message_id=uuid7(),
                destination={},
                body={"project_id": str(project_id), "type": "incident.created"},
            )
        )
        repository = CleanupRepository(cleanup)
        for expected in (1, 0):
            assert await repository.delete_batch("outbox", predicate, project_id) == expected
            assert await observer.scalar(exclusive) is False
            assert await observer.scalar(shared) is True
            await observer.rollback()
            await cleanup.commit()
            assert await observer.scalar(exclusive) is True
            await observer.rollback()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-CLN-002")
async def test_concurrent_payload_conflict_has_no_losing_project_effects(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    project_id, other_id = uuid7(), uuid7()
    await seed_project(sessions, project_id)
    other_incident = await seed_project(sessions, other_id)
    message = deleting(project_id)
    conflicting = message.model_copy(
        update={"project_id": other_id, "data": {"project_id": str(other_id)}}
    )
    reserved, release = asyncio.Event(), asyncio.Event()
    original = CleanupRepository.mark_deleting

    async def pause(repository: CleanupRepository, target: UUID, lifecycle_version: int) -> None:
        if target == project_id:
            reserved.set()
            await release.wait()
        await original(repository, target, lifecycle_version)

    monkeypatch.setattr(CleanupRepository, "mark_deleting", pause)
    winner = asyncio.create_task(handle_cleanup(sessions, message, 1))
    loser = None
    try:
        await asyncio.wait_for(reserved.wait(), timeout=10)
        loser = asyncio.create_task(handle_cleanup(sessions, conflicting, 1))

        async def wait_for_reservation_lock() -> None:
            async with sessions() as session:
                while True:
                    # PostgreSQL кеширует статистику внутри транзакции;
                    # следующая проверка должна увидеть новый ожидающий backend.
                    await session.execute(text("SELECT pg_stat_clear_snapshot()"))
                    if await session.scalar(
                        text(
                            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                            "WHERE datname = current_database() AND wait_event_type = 'Lock' "
                            "AND query LIKE 'INSERT INTO inbox%')"
                        )
                    ):
                        return
                    if loser is not None and loser.done():
                        await loser
                        raise AssertionError("Conflicting delivery did not wait for reservation")
                    await asyncio.sleep(0.01)

        await asyncio.wait_for(wait_for_reservation_lock(), timeout=10)
        release.set()
        await asyncio.wait_for(winner, timeout=10)
        with pytest.raises(InboxConflictError):
            await asyncio.wait_for(loser, timeout=10)
        async with sessions() as session:
            assert await session.scalar(select(Incident.id)) == other_incident
            assert await session.get(ProjectTombstone, other_id) is None
            assert await session.scalar(select(func.count()).select_from(outbox)) == 1
    finally:
        release.set()
        for task in (winner, loser):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *(task for task in (winner, loser) if task is not None), return_exceptions=True
        )


@pytest.mark.asyncio
@pytest.mark.case(id="INC-CLN-003")
async def test_reservation_survives_partial_cleanup_without_premature_completion(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    project_id, other_id = uuid7(), uuid7()
    incident_id = await seed_project(sessions, project_id)
    await seed_project(sessions, other_id)
    message = deleting(project_id)
    original = CleanupRepository.delete_batch
    calls = 0

    async def fail_after_committed_batch(
        repository: CleanupRepository,
        table: str,
        predicate: str,
        target: UUID,
        limit: int = 500,
    ) -> int:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("Injected cleanup interruption")
        return await original(repository, table, predicate, target, limit)

    monkeypatch.setattr(CleanupRepository, "delete_batch", fail_after_committed_batch)
    with pytest.raises(RuntimeError, match="Injected cleanup interruption"):
        await handle_cleanup(sessions, message, 1)
    async with sessions() as session:
        assert await session.get(Incident, incident_id) is not None
        assert await session.get(ProjectTombstone, project_id) is not None
        assert await session.scalar(select(func.count()).select_from(Evidence)) == 1
        assert await session.scalar(select(inbox.c.handler)) == "project.deleting.reservation"
        assert await session.scalar(select(func.count()).select_from(outbox)) == 0
    conflicting = message.model_copy(
        update={"project_id": other_id, "data": {"project_id": str(other_id)}}
    )
    with pytest.raises(InboxConflictError):
        await handle_cleanup(sessions, conflicting, 2)
    monkeypatch.setattr(CleanupRepository, "delete_batch", original)
    await handle_cleanup(sessions, message, 2)
    await handle_cleanup(sessions, message, 3)
    async with sessions() as session:
        assert await session.get(Incident, incident_id) is None
        assert await session.get(ProjectTombstone, other_id) is None
        assert await session.scalar(select(func.count()).select_from(outbox)) == 1


@pytest.mark.asyncio
@pytest.mark.case(id="INC-CLN-004")
async def test_concurrent_identical_cleanup_emits_one_completion(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    project_id = uuid7()
    await seed_project(sessions, project_id, attempts=8)
    message = deleting(project_id)
    await asyncio.wait_for(
        asyncio.gather(
            handle_cleanup(sessions, message, 1),
            handle_cleanup(sessions, message, 2),
        ),
        timeout=15,
    )
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Incident)) == 0
        assert await session.scalar(select(func.count()).select_from(Investigation)) == 0
        assert await session.scalar(select(func.count()).select_from(outbox)) == 1
