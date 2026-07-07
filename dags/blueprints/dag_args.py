"""
Custom DAG-level fields for Blueprint YAML files.

Blueprint supports schedule and description by default. This class expands the
YAML surface so the example can set tags, retries, catchup, owner, and start_date
without writing a Python DAG file.
"""

from typing import Any

import pendulum
from blueprint import BaseModel, BlueprintDagArgs, Field
from pydantic import ConfigDict


class S3ToSnowflakeDagArgsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schedule: str | None = None
    description: str | None = None
    start_date: str = Field(default="2026-07-01T00:00:00-05:00")
    catchup: bool = False
    tags: list[str] = Field(default_factory=lambda: ["example", "blueprint"])
    owner: str = "data-team"
    retries: int = Field(default=2, ge=0)


class S3ToSnowflakeDagArgs(BlueprintDagArgs[S3ToSnowflakeDagArgsConfig]):
    def render(self, config: S3ToSnowflakeDagArgsConfig) -> dict[str, Any]:
        # The returned dictionary is passed to the Airflow DAG constructor for
        # every DAG built from Blueprint YAML in this project.
        return {
            "schedule": config.schedule,
            "description": config.description,
            "start_date": pendulum.parse(config.start_date),
            "catchup": config.catchup,
            "tags": config.tags,
            "default_args": {
                "owner": config.owner,
                "retries": config.retries,
            },
        }
