"""Configuration management for Agent Communication Hub."""

from __future__ import annotations

import logging
from pathlib import Path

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
    api_key: str | None = None
    log_level: str = "INFO"
    default_wait_timeout: float = 30.0
    max_wait_timeout: float = 120.0

    def ensure_db_dir(self) -> Path:
        """Ensure parent directory for SQLite database exists."""
        path = Path(self.db_path)
        if self.db_path != ":memory:":
            path.parent.mkdir(parents=True, exist_ok=True)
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
