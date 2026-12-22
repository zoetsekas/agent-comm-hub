"""FastAPI application factory and uvicorn CLI entry point."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from http.cookies import SimpleCookie
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from mcp.server.transport_security import TransportSecuritySettings
from starlette.routing import Route
from starlette.types import ASGIApp, Receive, Scope, Send

from agent_hub import __version__
from agent_hub.api import is_api_key_valid, router as api_router, ws_router
from agent_hub.auth import SESSION_COOKIE_NAME, auth_router, authenticate_oauth_request
from agent_hub.config import HubSettings, configure_logging, get_settings
from agent_hub.mcp_server import create_mcp_server
from agent_hub.service import HubService

logger = logging.getLogger(__name__)


class _MCPMountAdapter:
    """ASGI adapter exposing Streamable HTTP MCP on both ``/mcp`` and ``/mcp/`` without redirects."""

    def __init__(
        self,
        target_app: ASGIApp,
        api_key: str | None = None,
        *,
        settings: HubSettings | None = None,
        service: HubService | None = None,
    ) -> None:
        self._target_app = target_app
        self._api_key = api_key
        self._settings = settings
        self._service = service

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            headers = {
                k.decode("latin-1").lower(): v.decode("latin-1")
                for k, v in scope.get("headers", [])
            }
            if (
                self._settings is not None
                and self._settings.auth_mode == "google_oauth"
                and self._service is not None
            ):
                cookie_header = headers.get("cookie", "")
                parsed_cookie = SimpleCookie()
                if cookie_header:
                    parsed_cookie.load(cookie_header)
                session_cookie = (
                    parsed_cookie[SESSION_COOKIE_NAME].value
                    if SESSION_COOKIE_NAME in parsed_cookie
                    else None
                )
                query_params = parse_qs(scope.get("query_string", b"").decode("latin-1"))
                query_api_key = (query_params.get("api_key") or [None])[0]
                user = await authenticate_oauth_request(
                    service=self._service,
                    settings=self._settings,
                    session_cookie=session_cookie,
                    authorization=headers.get("authorization"),
                    x_api_key=headers.get("x-api-key"),
                    query_api_key=query_api_key,
                )
                if user is None:
                    response = JSONResponse(
                        status_code=401,
                        content={"detail": "Authentication required"},
                        headers={"WWW-Authenticate": "Bearer"},
                    )
                    await response(scope, receive, send)
                    return
            elif self._api_key or (self._settings is not None and self._settings.auth_mode == "api_key"):
                if not self._api_key or not is_api_key_valid(
                    self._api_key,
                    authorization=headers.get("authorization"),
                    x_api_key=headers.get("x-api-key"),
                ):
                    response = JSONResponse(
                        status_code=401,
                        content={"detail": "Invalid or missing API key"},
                        headers={"WWW-Authenticate": "Bearer"},
                    )
                    await response(scope, receive, send)
                    return

            if scope.get("path") == "/mcp/":
                scope = dict(scope, path="/mcp")

        await self._target_app(scope, receive, send)


def create_app(settings: HubSettings | None = None) -> FastAPI:
    """Create and wire the FastAPI, WebSocket, MCP Streamable HTTP, and Static UI app."""
    resolved_settings = settings or get_settings()
    configure_logging(resolved_settings.log_level)

    service = HubService(resolved_settings)
    mcp_server = create_mcp_server(service)
    mcp_http_app = mcp_server.streamable_http_app(
        streamable_http_path="/mcp",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False,
        ),
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await service.startup()
        try:
            async with mcp_server.session_manager.run():
                logger.info(
                    "Agent Communication Hub listening on %s:%s",
                    resolved_settings.host,
                    resolved_settings.port,
                )
                yield
        finally:
            await service.shutdown()

    app = FastAPI(
        title="Agent Communication Hub",
        version=__version__,
        description="Central MCP, REST, and WebSocket coordination hub for cross-harness AI agents.",
        lifespan=lifespan,
    )
    app.state.settings = resolved_settings
    app.state.service = service
    app.state.mcp_server = mcp_server

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(auth_router)
    app.include_router(api_router)
    app.include_router(ws_router)

    @app.get("/.well-known/mcp", include_in_schema=False)
    @app.get("/.well-known/mcp.json", include_in_schema=False)
    async def mcp_discovery_card() -> dict[str, Any]:
        """Return the MCP Well-Known Discovery Card describing transport and capabilities."""
        if resolved_settings.auth_mode == "google_oauth":
            auth_info: dict[str, Any] = {
                "type": "oauth2_or_pat",
                "headers": ["Authorization", "X-API-Key"],
            }
        elif resolved_settings.api_key or resolved_settings.auth_mode == "api_key":
            auth_info = {"type": "api_key", "headers": ["X-API-Key", "Authorization"]}
        else:
            auth_info = {"type": "none"}

        return {
            "name": "agent-comm-hub",
            "version": __version__,
            "protocol": "mcp",
            "transport": "streamable-http",
            "endpoint": "/mcp",
            "auth": auth_info,
            "capabilities": [
                "projects",
                "rooms",
                "subgroup_fanout",
                "direct_messages",
                "file_passing",
                "capability_matchmaking",
                "room_agency",
                "compact_wire",
                "in_memory_locks",
            ],
        }

    mcp_adapter = _MCPMountAdapter(
        mcp_http_app,
        api_key=resolved_settings.api_key,
        settings=resolved_settings,
        service=service,
    )
    for mcp_path in ("/mcp", "/mcp/"):
        app.router.routes.append(
            Route(
                mcp_path,
                endpoint=mcp_adapter,
                methods=["GET", "POST", "DELETE"],
                include_in_schema=False,
            )
        )

    static_dir = Path(__file__).parent / "static"
    if static_dir.is_dir():
        app.mount("/static", StaticFiles(directory=static_dir), name="static")
        index_path = static_dir / "index.html"

        @app.get("/", include_in_schema=False)
        async def serve_index() -> Any:
            """Serve the Mission Control single-page web UI."""
            if index_path.is_file():
                return FileResponse(index_path)
            return JSONResponse({"status": "ok", "version": __version__})

    from agent_hub.telemetry import configure_telemetry

    configure_telemetry(app, resolved_settings)
    return app


def cli_entry() -> None:
    """Launch the Agent Communication Hub server via uvicorn."""
    settings = get_settings()
    configure_logging(settings.log_level)
    uvicorn.run(
        "agent_hub.main:create_app",
        factory=True,
        host=settings.host,
        port=settings.port,
        log_level=settings.log_level.lower(),
    )


if __name__ == "__main__":
    cli_entry()
