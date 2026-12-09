from __future__ import annotations

from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    tree_engine_mode: Literal["local", "prod"] = "local"
    database_url: str = "sqlite+aiosqlite:///./tree_engine.db"

    # Kafka settings (active when tree_engine_mode == "prod")
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_runs_topic: str = "agent.runs"
    kafka_dlq_topic: str = "agent.runs.dlq"
    kafka_consumer_group: str = "tree-engine-workers"
    kafka_partitions: int = 6

    # Redis settings (active when tree_engine_mode == "prod")
    redis_url: str = "redis://localhost:6379/0"

    # Worker & reliability parameters
    worker_id: str = "worker-local-1"
    worker_concurrency: int = 4
    lease_ttl_seconds: float = 15.0
    heartbeat_interval_seconds: float = 4.0
    reaper_interval_seconds: float = 5.0
    default_max_retries: int = 3
    tenant_rate_limit_per_min: int = 60
    sse_keepalive_seconds: float = 15.0

    # Optional real LLM provider settings
    llm_base_url: str = ""
    llm_api_key: str = ""
    llm_model: str = "deepseek-chat"
