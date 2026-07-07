"""
Example 6 loader: Build a DAG from YAML with Astronomer's dag-factory library.

Unlike the Python factory function in Example 1, dag-factory reads a YAML file
and creates DAG objects from declarative configuration. This loader points at a
single YAML file so dag-factory does not try to load the Blueprint YAML example.
"""

from pathlib import Path

from dagfactory import load_yaml_dags


DAG_FACTORY_CONFIG = Path(__file__).parent / "dag_factory" / "example_06_s3_to_snowflake_dag_factory.yaml"


# globals_dict=globals() registers generated DAG objects in this module so
# Airflow can discover them after dag-factory builds them from YAML.
load_yaml_dags(
    globals_dict=globals(),
    config_filepath=str(DAG_FACTORY_CONFIG),
)
