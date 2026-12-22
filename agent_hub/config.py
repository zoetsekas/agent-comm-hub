"""Configuration management for Agent Communication Hub."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class HubSettings(BaseSettings):
    """Application settings loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="HUB_",
        env_file=".env",
        extra="ignore",
    )

    host: str = "0.0.0.0"
    port: int = 8000
    db_path: str = "data/agent_hub.db"
    files_dir: str = "data/files"
    max_file_size_bytes: int = 25 * 1024 * 1024
    api_key: str | None = None
    auth_mode: Literal["none", "api_key", "google_oauth"] = "none"
    google_client_id: str | None = None
    google_client_secret: str | None = None
    jwt_secret: str = "dev-insecure-change-me"
    public_base_url: str | None = None
    log_level: str = "INFO"
    default_wait_timeout: float = 30.0
    max_wait_timeout: float = 120.0
    otel_enabled: bool = False
    otel_service_name: str = "agent-comm-hub"
    otel_exporter_otlp_endpoint: str | None = None
    redis_url: str | None = None
    database_url: str | None = None
    cors_origins: list[str] = Field(default_factory=lambda: ["*"])
    rate_limit_rpm: int = Field(default=240, ge=0)

    @model_validator(mode="after")
    def _load_docker_secrets(self) -> HubSettings:
        """Support Docker Secrets via <ENV_VAR>_FILE (e.g. HUB_API_KEY_FILE=/run/secrets/...)."""
        secret_fields = (
            ("api_key", "HUB_API_KEY_FILE"),
            ("jwt_secret", "HUB_JWT_SECRET_FILE"),
            ("google_client_secret", "HUB_GOOGLE_CLIENT_SECRET_FILE"),
            ("database_url", "HUB_DATABASE_URL_FILE"),
            ("redis_url", "HUB_REDIS_URL_FILE"),
        )
        for attr, env_name in secret_fields:
            file_path = os.getenv(env_name)
            if file_path and Path(file_path).is_file():
                setattr(self, attr, Path(file_path).read_text(encoding="utf-8").strip())
        return self

    def ensure_db_dir(self) -> Path:
        """Ensure parent directory for SQLite database exists."""
        path = Path(self.db_path)
        if self.db_path != ":memory:":
            path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def ensure_files_dir(self) -> Path:
        """Ensure root directory for uploaded project files exists."""
        path = Path(self.files_dir)
        path.mkdir(parents=True, exist_ok=True)
        return path


def configure_logging(level: str = "INFO") -> None:
    """Configure structured standard logging."""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )


def get_settings() -> HubSettings:
    """Create a fresh settings instance from current environment."""
    return HubSettings()
