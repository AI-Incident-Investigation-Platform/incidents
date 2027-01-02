import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import uuid7

import httpx
import jwt
import pytest
from aiip_kit.service_auth.jwks import JwksKeys
from cryptography.hazmat.primitives.asymmetric import rsa

from src.core.di import Resources
from src.main import app, container


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-008")
async def test_runtime_lifespan_starts_and_stops_with_real_local_dependencies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    monkeypatch.setattr(JwksKeys, "get", AsyncMock(return_value=key.public_key()))
    now = int(datetime.now(UTC).timestamp())
    claims = {"iss": "auth", "iat": now, "exp": now + 60}
    user, session = uuid7(), uuid7()
    browser = jwt.encode(
        {**claims, "aud": "aiip", "sub": str(user), "sid": str(session)},
        key,
        algorithm="RS256",
        headers={"kid": "test"},
    )
    service_tokens = {
        audience: jwt.encode(
            {
                **claims,
                "aud": audience,
                "sub": service,
                "jti": str(uuid7()),
                "scope": scope,
                "token_use": "service",
            },
            key,
            algorithm="RS256",
            headers={"kid": "test"},
        )
        for audience, service, scope in (
            ("main-ai-sink", "ai-backend", "incidents.ai.context"),
            ("incidents", "content-pdf", "incidents.reports.read"),
        )
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        async with asyncio.timeout(15):
            async with app.router.lifespan_context(app):
                assert (await client.get("/health")).status_code == 200
                assert (await client.get("/ready")).status_code == 200
                resource = uuid7()
                incident = f"/api/v1/incidents/{resource}"
                assert (
                    await client.get(incident, headers={"Authorization": f"Bearer {browser}"})
                ).status_code == 401
                redis = (await container.get(Resources)).redis
                budget = f"aiip:rate:v1:READ:user:{user}"
                assert (
                    await client.get(incident, headers={"Cookie": f"access_token={browser}"})
                ).status_code == 401
                assert not await redis.exists(budget)
                await redis.set(f"auth:session:{session}", "1", ex=60)
                assert (
                    await client.get(incident, headers={"Cookie": f"access_token={browser}"})
                ).status_code == 404
                assert await redis.hget(budget, "balance") == "99000000"
                internal_paths = {
                    "main-ai-sink": f"/internal/v1/ai/incidents/{resource}/context",
                    "incidents": f"/internal/v1/investigations/{resource}/report",
                }
                for audience, path in internal_paths.items():
                    assert (await client.get(path)).status_code == 401
                    for token_audience, token in service_tokens.items():
                        response = await client.get(
                            path, headers={"Authorization": f"Bearer {token}"}
                        )
                        assert response.status_code == (404 if audience == token_audience else 401)
        assert (await client.get("/ready")).status_code == 503
    assert not any(task.get_name() in {"outbox", "dispatch"} for task in asyncio.all_tasks())
