"""
Configuration for the Data Producer service.

Values are read from environment variables (see .env.example) so the same
code can run locally, in Docker, or in CI without modification.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

DEFAULT_MTA_API_URL = (
    "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs"
)


@dataclass
class ProducerConfig:
    mta_api_url: str = field(
        default_factory=lambda: os.getenv("MTA_API_URL", DEFAULT_MTA_API_URL)
    )
    mta_api_key: str = field(
        default_factory=lambda: os.getenv("MTA_API_KEY", "")
    )
    fetch_interval_seconds: int = field(
        default_factory=lambda: int(os.getenv("FETCH_INTERVAL", "30"))
    )
    stream_name: str = field(
        default_factory=lambda: os.getenv("STREAM_NAME", "s")
    )
    redis_host: str = field(default_factory=lambda: os.getenv("REDIS_HOST", "localhost"))
    redis_port: int = field(default_factory=lambda: int(os.getenv("REDIS_PORT", "6379")))
    redis_db: int = field(default_factory=lambda: int(os.getenv("REDIS_DB", "0")))
    redis_password: str = field(
        default_factory=lambda: os.getenv("REDIS_PASSWORD", "")
    )
    # Hard cap on how many vehicle entities are pushed per fetch cycle,
    # useful for local demos / load testing.
    max_entities_per_fetch: int = field(
        default_factory=lambda: int(os.getenv("MAX_ENTITIES_PER_FETCH", "0"))
    )

    @property
    def request_headers(self) -> dict:
        """Headers for the MTA API request (API key only if configured)."""
        headers = {"Accept": "application/x-protobuf"}
        if self.mta_api_key:
            headers["x-api-key"] = self.mta_api_key
        return headers
