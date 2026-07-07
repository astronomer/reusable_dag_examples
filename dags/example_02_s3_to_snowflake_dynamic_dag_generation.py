"""
Example 2: Dynamic DAG generation from static config.

This file creates several DAGs from one local configuration dictionary. The set
of DAGs is known when Airflow parses this file, so this is dynamic DAG
generation, not dynamic task mapping.

Use this pattern when you have many similar pipelines, such as one load DAG per
source table, customer, region, or product area.
"""

from dags.reusable_s3_to_snowflake import S3ToSnowflakeConfig, build_s3_to_snowflake_dag


# Keep generation metadata local to the DAG file or in another checked-in module.
# Avoid fetching Airflow Variables, database rows, or remote APIs at parse time.
LOAD_CONFIGS = {
    "customers": {
        "schedule": "@daily",
        "stage": "RAW_CUSTOMERS_STAGE",
        "prefix": "customers/{{ ds_nodash }}/",
        "table": "CUSTOMERS_RAW",
        "schema": "RAW",
    },
    "orders": {
        "schedule": "0 * * * *",
        "stage": "RAW_ORDERS_STAGE",
        "prefix": "orders/{{ ds_nodash }}/",
        "table": "ORDERS_RAW",
        "schema": "RAW",
    },
    "products": {
        "schedule": "@daily",
        "stage": "RAW_PRODUCTS_STAGE",
        "prefix": "products/{{ ds_nodash }}/",
        "table": "PRODUCTS_RAW",
        "schema": "RAW",
    },
}


# Sort config keys so DAG generation order is stable across parses. Stable
# ordering keeps the Airflow UI predictable and avoids noisy graph changes.
for load_name, load_config in sorted(LOAD_CONFIGS.items()):
    dag = build_s3_to_snowflake_dag(
        S3ToSnowflakeConfig(
            dag_id=f"example_02_s3_to_snowflake_generated_{load_name}",
            database="ANALYTICS",
            warehouse="LOAD_WH",
            file_format="CSV_FILE_FORMAT",
            snowflake_conn_id="snowflake_default",
            tags=["example", "s3", "snowflake", "dynamic-dag-generation"],
            **load_config,
        )
    )
    # Register each generated DAG in globals() so Airflow can discover it.
    globals()[dag.dag_id] = dag
