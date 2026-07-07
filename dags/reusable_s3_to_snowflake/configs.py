"""
Configuration shared by the reusable S3-to-Snowflake examples.

The dataclass keeps workflow configuration separate from Airflow operator code.
That makes the examples easier to read and gives DAG authors one place to see
which fields they can customize.
"""

from collections.abc import Sequence
from dataclasses import dataclass, field

from pendulum import DateTime, datetime


@dataclass(frozen=True)
class S3ToSnowflakeConfig:
    # Fields required by the reusable template.
    dag_id: str
    stage: str
    table: str
    file_format: str

    # Connection IDs point to Airflow connections. Credentials should be stored
    # in Airflow, Astro Environment Manager, or a secrets backend, not in DAGs.
    snowflake_conn_id: str = "snowflake_default"
    aws_conn_id: str = "aws_default"
    s3_bucket: str = "example-landing-bucket"

    # group_id is used when the template is rendered as a TaskGroup.
    group_id: str = "s3_to_snowflake"

    # DAG-level defaults used by the whole-DAG factory example.
    schedule: str | None = None
    start_date: DateTime = datetime(2026, 7, 1, tz="America/Chicago")
    catchup: bool = False
    tags: list[str] = field(
        default_factory=lambda: ["example", "s3", "snowflake", "reusable"]
    )
    owner: str = "data-team"
    retries: int = 2

    # Snowflake COPY INTO options exposed by the reusable template.
    schema: str | None = None
    database: str | None = None
    warehouse: str | None = None
    role: str | None = None
    prefix: str | None = None
    s3_prefix: str | None = None
    pattern: str | None = None
    files: Sequence[str] | None = None
    copy_options: str | None = None
    validation_mode: str | None = None

    # Optional extension points for examples that need a post-load SQL step.
    post_load_sql: str | None = None
    template_searchpath: list[str] | None = None
