from contextlib import aclosing

import pytest
from sqlalchemy import text

from src.core.di import IncidentsProvider


@pytest.mark.asyncio
@pytest.mark.case(id="INC-DB-008")
async def test_closed_idle_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail_ping(_: object) -> bool:
        raise AssertionError("unexpected pre-ping")

    async with aclosing(IncidentsProvider().resources()) as resources:
        engine = (await anext(resources)).engine
        monkeypatch.setattr(engine.dialect, "do_ping", fail_ping)
        async with engine.connect() as first:
            idle = (await first.get_raw_connection()).driver_connection
        await idle.close()
        async with engine.connect() as second:
            replacement = (await second.get_raw_connection()).driver_connection
            assert replacement is not idle
            assert not replacement.is_closed()
            assert await second.scalar(text("SELECT 1")) == 1
        async with engine.connect() as third:
            assert (await third.get_raw_connection()).driver_connection is replacement
