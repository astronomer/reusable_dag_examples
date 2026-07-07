"""
Example 1: Reuse a whole-DAG Python factory.

This DAG file does not define any operators directly. Instead, it passes a
configuration object into a reusable Python function that builds the complete
S3-to-Snowflake workflow, including DAG-level settings and a post-load SQL step.

Use this pattern when many DAGs should share the same full pipeline structure,
but each DAG has a different schedule, Snowflake table, stage, or source prefix.
"""

from dags.reusable_s3_to_snowflake import S3ToSnowflakeConfig, build_s3_to_snowflake_dag


# The reusable Python factory returns a fully constructed DAG object. Airflow
# discovers it because the function call happens at module import time. The
# factory owns the full graph, including the optional post-load SQL task below.
build_s3_to_snowflake_dag(
    S3ToSnowflakeConfig(
        dag_id="example_01_s3_to_snowflake_python_factory",
        schedule="@daily",
        # The Snowflake external stage is assumed to be pre-created and pointed
        # at the S3 bucket/prefix that contains the landing files.
        stage="RAW_ORDERS_STAGE",
        # This Jinja template is rendered by Airflow at task runtime, so each
        # DAG run loads files from that run's logical date partition.
        prefix="orders/{{ ds_nodash }}/",
        table="ORDERS_RAW",
        schema="RAW",
        database="ANALYTICS",
        warehouse="LOAD_WH",
        file_format="CSV_FILE_FORMAT",
        copy_options="ON_ERROR = CONTINUE",
        post_load_sql="post_load_transform.sql",
        template_searchpath=["/usr/local/airflow/include/sql/s3_to_snowflake"],
        # Connection IDs refer to Airflow connections, not hardcoded credentials.
        snowflake_conn_id="snowflake_default",
        tags=["example", "s3", "snowflake", "python-factory"],
    )
)
