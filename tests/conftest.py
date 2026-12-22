"""Shared pytest fixtures for Agent Communication Hub tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from agent_hub.config import HubSettings
from agent_hub.main import create_app
from agent_hub.service import HubService


@asynccontextmanager
async def _run_app_lifespan(app: FastAPI) -> AsyncIterator[FastAPI]:
    """Run FastAPI lifespan inside a single dedicated task so anyio cancel scopes match."""
    ready = asyncio.Event()
    stop = asyncio.Event()
    errors: list[BaseException] = []

    async def _runner() -> None:
        try:
            async with app.router.lifespan_context(app):
                ready.set()
                await stop.wait()
        except BaseException as exc:
            errors.append(exc)
            ready.set()

    task = asyncio.create_task(_runner())
    await ready.wait()
    if errors:
        await task
        raise errors[0]
    try:
        yield app
    finally:
        stop.set()
        await task


@pytest.fixture
def hub_settings(tmp_path: Path) -> HubSettings:
    """Create isolated HubSettings backed by a temporary SQLite WAL database."""
    return HubSettings(
        db_path=str(tmp_path / "test_hub.db"),
        files_dir=str(tmp_path / "files"),
        api_key=None,
        log_level="WARNING",
        default_wait_timeout=5.0,
        max_wait_timeout=15.0,
    )


@pytest.fixture
async def hub_service(hub_settings: HubSettings) -> AsyncIterator[HubService]:
    """Provide a started HubService instance and shut it down after the test."""
    service = HubService(hub_settings)
    await service.startup()
    try:
        yield service
    finally:
        await service.shutdown()


@pytest.fixture
async def hub_app(hub_settings: HubSettings) -> AsyncIterator[FastAPI]:
    """Provide a FastAPI app with active lifespan (storage + MCP session manager)."""
    app = create_app(hub_settings)
    async with _run_app_lifespan(app):
        yield app


@pytest.fixture
async def auth_hub_app(tmp_path: Path) -> AsyncIterator[FastAPI]:
    """Provide a FastAPI app with HUB_API_KEY enabled."""
    settings = HubSettings(
        db_path=str(tmp_path / "test_auth_hub.db"),
        files_dir=str(tmp_path / "auth_files"),
        api_key="test-secret-hub-key",
        log_level="WARNING",
        default_wait_timeout=5.0,
        max_wait_timeout=15.0,
    )
    app = create_app(settings)
    async with _run_app_lifespan(app):
        yield app


@pytest.fixture
async def api_client(hub_app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """Provide an async httpx client bound to the unauthenticated ASGI app."""
    transport = httpx.ASGITransport(app=hub_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client


@pytest.fixture
async def auth_api_client(auth_hub_app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """Provide an async httpx client bound to the API-key-protected ASGI app."""
    transport = httpx.ASGITransport(app=auth_hub_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client
