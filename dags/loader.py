"""
Blueprint DAG loader.

Airflow parses Python files, not YAML files. This loader asks Blueprint to find
`*.dag.yaml` files, validate them, and build Airflow DAG objects from them.
"""

from blueprint import build_all_dags

from dags.blueprints import S3ToSnowflake, S3ToSnowflakeDagArgs


# Importing the Blueprint classes above makes them discoverable. build_all_dags()
# then registers the DAGs described by YAML files in the dags/ directory.
build_all_dags()
