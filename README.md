# Reusable Airflow DAG Template Examples

This Astro project contains several examples of reusable Airflow DAG patterns with an S3-to-Snowflake workflow as the shared example.

The example workflow is:

```text
List S3 landing files -> push file list through XCom -> build a load manifest -> copy staged files into Snowflake -> optional archive/delete or downstream work
```

These examples are educational. The connection IDs, bucket names, Snowflake stages, schemas, warehouses, and tables are placeholders that you should adapt to your own environment.

## Requirements

The project uses Astro Runtime `3.2-5`, which ships Apache Airflow 3.2.2.

Additional Python dependencies are declared in `requirements.txt`:

- `airflow-blueprint>=0.3.0`
- `dag-factory>=1.0.0`
- `apache-airflow-providers-amazon`
- `apache-airflow-providers-snowflake`

The examples assume these Airflow connections exist when you run the DAGs:

- `snowflake_default` for Snowflake
- `aws_default` for Amazon S3

The examples use `S3ListOperator` to list landing files and push the list to XCom, then `CopyFromExternalStageToSnowflakeOperator` to run Snowflake `COPY INTO`. The Snowflake operator assumes that the external stage already exists and points at the appropriate S3 location.

## Technique 1: Whole-DAG Python Factory

A whole-DAG Python factory is regular Python code that returns a fully configured Airflow DAG. In this project, the factory accepts an `S3ToSnowflakeConfig` object, sets DAG-level arguments, builds the shared S3-to-Snowflake TaskGroup, and optionally adds a post-load SQL task.

This is not Astronomer's `dag-factory` library. It is a lightweight Python design pattern for standardizing an entire pipeline while keeping full control over Airflow code.

### How It Works

`dags/example_01_s3_to_snowflake_python_factory.py` calls `build_s3_to_snowflake_dag(...)` with one configuration object. The shared factory code in `dags/reusable_s3_to_snowflake/templates.py` creates the DAG, inserts a reusable TaskGroup containing the S3 list, XCom manifest, and Snowflake load steps, and adds a post-load SQL task when `post_load_sql` is configured.

The DAG file stays small because it only describes what changes for that pipeline: DAG ID, schedule, S3 prefix, Snowflake stage, target table, warehouse, connection IDs, and the optional SQL file to run after the load.

### Pros

- Standardizes the full DAG shape, including schedule, tags, retries, load tasks, and post-load tasks.
- Full Python flexibility for complex logic, conditionals, imports, and testing.
- Keeps repeated DAG boilerplate in one place.
- Produces normal Airflow DAG objects, so there is no extra runtime abstraction.

### Cons

- DAG authors still need to understand Python.
- Per-DAG customization is limited to the extension points the factory exposes.
- Without discipline, a generic factory can become too broad and difficult to maintain.
- It does not provide a low-code or no-code authoring surface by itself.

### When To Use It

Use a whole-DAG Python factory when your team is comfortable writing Python and many DAGs should share the same complete pipeline structure with different configuration values. It is a good fit when a platform or data engineering team wants to standardize the entire DAG, not just one section of it.

### Files Involved

- `dags/example_01_s3_to_snowflake_python_factory.py` — minimal DAG file that calls the whole-DAG factory and configures a post-load SQL step.
- `dags/reusable_s3_to_snowflake/configs.py` — dataclass defining the reusable config surface.
- `dags/reusable_s3_to_snowflake/templates.py` — reusable DAG and TaskGroup factory functions.
- `include/sql/s3_to_snowflake/post_load_transform.sql` — example SQL file owned by the factory-generated DAG.

### Documentation

- [Apache Airflow DAGs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html)
- [Apache Airflow TaskFlow API](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html)
- [Apache Airflow XComs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html)
- [Astronomer: Create Airflow DAGs](https://www.astronomer.io/docs/learn/airflow-dag-parameters)

## Technique 2: Dynamic DAG Generation In Python

Dynamic DAG generation creates multiple DAG objects from Python code at parse time. The DAG inventory is known before a DAG run starts, but it is generated from local metadata instead of hand-written one file at a time.

In this project, one Python file creates several S3-to-Snowflake DAGs from a checked-in dictionary of table load configs.

### How It Works

`dags/example_02_s3_to_snowflake_dynamic_dag_generation.py` defines a local `LOAD_CONFIGS` dictionary. The file loops through the sorted config keys, calls the same Python factory function used in Example 1, and registers each returned DAG in `globals()`.

Airflow sees each generated DAG as a separate DAG. For example, one generated DAG can load customers, another can load orders, and another can load products.

### Pros

- Efficient way to create many similar DAGs.
- Reduces copy/paste across table-, tenant-, region-, or customer-specific pipelines.
- Keeps generated DAGs visible as separate DAGs in the Airflow UI.
- Can reuse the same Python factory and config types as hand-authored DAGs.

### Cons

- Generation happens during DAG parsing, so top-level code must stay lightweight.
- Config ordering must be stable to avoid confusing UI churn.
- Dynamic generation can hide how many DAGs are created if the config grows large.
- Pulling config from databases, APIs, or Airflow Variables at parse time can slow the scheduler.

### When To Use It

Use dynamic DAG generation when you know the pipeline inventory before execution and want one DAG per configured entity. Common examples include one DAG per source table, one DAG per customer, or one DAG per region.

Do not use it when the number of work items changes during a DAG run. Use dynamic task mapping for that case.

### Files Involved

- `dags/example_02_s3_to_snowflake_dynamic_dag_generation.py` — loops over local config and registers generated DAGs.
- `dags/reusable_s3_to_snowflake/configs.py` — config dataclass reused for each generated DAG.
- `dags/reusable_s3_to_snowflake/templates.py` — factory that constructs each DAG.

### Documentation

- [Apache Airflow: Dynamic DAG Generation](https://airflow.apache.org/docs/apache-airflow/stable/howto/dynamic-dag-generation.html)
- [Astronomer: Dynamically Generate DAGs](https://www.astronomer.io/docs/learn/dynamically-generating-dags)
- [Apache Airflow Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)

## Technique 3: Reusable TaskGroup

A reusable TaskGroup packages a section of a DAG so it can be embedded inside larger workflows. Unlike a whole-DAG factory, the reusable code does not own the entire DAG. It only owns a grouped set of tasks.

In this project, the reusable TaskGroup contains the shared S3-to-Snowflake workflow, while the example DAG adds custom upstream and downstream TaskFlow tasks. This contrasts with Technique 1: the TaskGroup owns only one section of the graph, while the whole-DAG factory owns the entire DAG shape.

### How It Works

`dags/example_03_s3_to_snowflake_task_group.py` defines a normal Airflow DAG with custom tasks around the shared load step. It calls `s3_to_snowflake_task_group(...)` to insert the reusable group into the DAG's dependency graph.

Inside the group, Airflow runs `S3ListOperator`, passes the result through XCom to TaskFlow manifest tasks, and then runs `CopyFromExternalStageToSnowflakeOperator`.

### Pros

- Good balance between reuse and per-DAG customization.
- Keeps the Airflow UI organized by grouping related tasks.
- Lets authors add custom work before, after, or around the reusable group.
- Easier to adopt incrementally than a framework-driven YAML approach.

### Cons

- DAG authors still write Python.
- The reusable group must be designed carefully so task IDs, group IDs, and dependencies are predictable.
- Not a full low-code authoring pattern.
- Too many nested groups can make DAG graphs harder to scan.

### When To Use It

Use a reusable TaskGroup when a shared pattern is one part of a larger DAG. This is a good choice for common extract/load sections, quality checks, notification bundles, or repeatable setup/teardown blocks.

### Files Involved

- `dags/example_03_s3_to_snowflake_task_group.py` — hand-written DAG that embeds the reusable TaskGroup.
- `dags/reusable_s3_to_snowflake/configs.py` — config dataclass passed into the TaskGroup.
- `dags/reusable_s3_to_snowflake/templates.py` — defines `s3_to_snowflake_task_group(...)`.

### Documentation

- [Apache Airflow DAGs and TaskGroups](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html#taskgroups)
- [Apache Airflow TaskFlow API](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html)
- [Astronomer: Task Groups](https://www.astronomer.io/docs/learn/task-groups)

## Technique 4: Dynamic Task Mapping

Dynamic task mapping creates task instances at runtime from an upstream task's output. Instead of deciding the number of tasks when Airflow parses the DAG file, Airflow decides how many mapped task instances to create when the DAG run reaches that point.

In this project, the DAG lists files in S3 and maps load/archive/delete operations over the discovered file keys.

### How It Works

`dags/example_04_s3_to_snowflake_dynamic_task_mapping.py` uses `S3ListOperator` to discover files for the current logical date. TaskFlow helper tasks transform that file list into inputs for mapped operators.

The mapped flow is:

```text
list_landing_files -> copy_file_into_snowflake.expand(...) -> archive_landing_file.expand_kwargs(...) -> delete_landing_file.expand_kwargs(...)
```

Each file can become its own mapped Snowflake load task, archive task, and delete task.

### Pros

- Handles variable amounts of work from run to run.
- Makes each file independently visible in Airflow task instances.
- Allows parallel processing without manually creating tasks in a loop.
- Good fit for file, partition, table, or API-page lists discovered at runtime.

### Cons

- More complex than a fixed DAG graph.
- Mapped task inputs must be shaped carefully for `.expand(...)` or `.expand_kwargs(...)`.
- Very large maps can create many task instances and require concurrency controls.
- Not the right tool for creating a variable number of DAGs.

### When To Use It

Use dynamic task mapping when an upstream task discovers the units of work during a DAG run. Examples include S3 keys, partitions, API pages, tenant IDs, or changed tables.

Use dynamic DAG generation instead when you know the pipeline inventory before runs start.

### Files Involved

- `dags/example_04_s3_to_snowflake_dynamic_task_mapping.py` — complete runtime mapping example.
- `requirements.txt` — includes the Amazon and Snowflake providers used by the mapped operators.

### Documentation

- [Apache Airflow: Dynamic Task Mapping](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html)
- [Astronomer: Dynamic Tasks](https://www.astronomer.io/docs/learn/dynamic-tasks)
- [Apache Airflow XComs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html)
- [Amazon S3 operators in Airflow](https://airflow.apache.org/docs/apache-airflow-providers-amazon/stable/operators/s3.html)

## Technique 5: Blueprint YAML Composition

Blueprint lets platform authors define reusable Python templates with Pydantic configuration models, then lets DAG authors compose DAGs from YAML. It is useful when you want a governed template interface rather than exposing raw Airflow operator kwargs to YAML authors.

In this project, the Blueprint template renders the same multi-step S3-to-Snowflake workflow as a YAML-configurable step.

### How It Works

`dags/blueprints/s3_to_snowflake.py` defines a `S3ToSnowflake` Blueprint and a Pydantic config model. The YAML file `dags/example_05_s3_to_snowflake_blueprint.dag.yaml` references that template with `blueprint: s3_to_snowflake` and supplies validated fields such as `s3_bucket`, `stage`, `table`, and `warehouse`.

`dags/loader.py` calls `build_all_dags()`, which discovers `*.dag.yaml` files and builds Airflow DAGs from them.

### Pros

- Strong validation through Pydantic models.
- Template authors control exactly which fields YAML authors can set.
- Good fit for governed self-service authoring.
- Generated schemas can power editor assistance and Astro IDE forms.

### Cons

- Requires the `airflow-blueprint` package and loader setup.
- Template authors must maintain Python Blueprint classes and schemas.
- Less direct than plain Python for DAG authors who already need full Airflow flexibility.
- More opinionated than dag-factory because YAML describes template steps, not raw operator wiring.

### When To Use It

Use Blueprint when a central team wants to expose approved, validated building blocks to a broader group of DAG authors. It is especially helpful when authors should configure pipelines without directly editing Airflow operator code.

### Files Involved

- `dags/example_05_s3_to_snowflake_blueprint.dag.yaml` — YAML DAG composed from Blueprint steps.
- `dags/loader.py` — discovers Blueprint YAML files and registers generated DAGs.
- `dags/blueprints/s3_to_snowflake.py` — Blueprint template that renders the S3-to-Snowflake TaskGroup.
- `dags/blueprints/dag_args.py` — Pydantic-backed DAG-level YAML fields.
- `blueprint/generated-schemas/s3_to_snowflake.schema.json` — generated schema for the step template.
- `blueprint/generated-schemas/dag-args.schema.json` — generated schema for DAG-level fields.

### Documentation

- [Blueprint GitHub repository](https://github.com/astronomer/blueprint)
- [Astro IDE Blueprint documentation](https://docs.astronomer.io/astro/ide-blueprint)
- [Blueprint package on PyPI](https://pypi.org/project/airflow-blueprint/)
- [Pydantic documentation](https://docs.pydantic.dev/)

## Technique 6: Astronomer dag-factory YAML

Astronomer's `dag-factory` library creates Airflow DAGs from YAML definitions. Unlike Blueprint, dag-factory YAML describes DAGs, tasks, operators, dependencies, and operator kwargs directly.

In this project, dag-factory builds one YAML-defined DAG with an S3 listing task, a Python manifest task, and a Snowflake load task.

### How It Works

`dags/example_06_load_dag_factory.py` calls `dagfactory.load_yaml_dags(...)` and points it at `dags/dag_factory/example_06_s3_to_snowflake_dag_factory.yaml`.

The YAML file defines the DAG ID, default args, schedule, tags, and task list. Each task names its operator by full import path. dag-factory imports those operators, passes through the YAML fields as kwargs, resolves dependencies, and registers the DAG object in Airflow.

### Pros

- DAG authors can define DAG structure in YAML.
- Good for standard operator-based workflows with clear dependencies.
- Reduces Python boilerplate for teams that prefer declarative configuration.
- Supports defaults, task groups, dependencies, datasets, callbacks, and dynamic task mapping patterns.

### Cons

- Operator kwargs must exactly match the underlying Airflow/provider APIs.
- Less template-interface control than Blueprint because YAML can expose raw operators.
- Complex Python logic usually needs helper files or custom operators.
- Validation catches YAML structure, but import errors and operator API mistakes still surface during Airflow parsing.

### When To Use It

Use dag-factory when your team wants YAML-defined DAGs built from standard Airflow operators and does not need Blueprint's Pydantic-backed template abstraction. It is a good fit for declarative DAG authoring where the YAML author is still expected to understand the operators being used.

### Files Involved

- `dags/example_06_load_dag_factory.py` — Python loader that registers dag-factory DAGs.
- `dags/dag_factory/example_06_s3_to_snowflake_dag_factory.yaml` — declarative DAG definition.
- `include/dag_factory_helpers.py` — helper callable used by the YAML-defined `PythonOperator`.
- `requirements.txt` — includes `dag-factory>=1.0.0`.

### Documentation

- [dag-factory GitHub repository](https://github.com/astronomer/dag-factory)
- [dag-factory documentation](https://astronomer.github.io/dag-factory/latest/)
- [dag-factory package on PyPI](https://pypi.org/project/dag-factory/)
- [Astronomer: Dynamically Generate DAGs](https://www.astronomer.io/docs/learn/dynamically-generating-dags)

## Dynamic DAG Generation vs Dynamic Task Mapping

These two techniques are easy to confuse:

| Question | Dynamic DAG Generation | Dynamic Task Mapping |
| --- | --- | --- |
| When does it happen? | During DAG parsing | During a DAG run |
| What changes? | Number of DAGs or statically defined tasks | Number of mapped task instances |
| Input source | Checked-in config, generated constants, or environment variables | Runtime task output, such as an S3 file list |
| Example file | `dags/example_02_s3_to_snowflake_dynamic_dag_generation.py` | `dags/example_04_s3_to_snowflake_dynamic_task_mapping.py` |
| Common use case | One DAG per source table | One task instance per discovered file |

Use dynamic DAG generation when you know the pipeline inventory before the run starts. Use dynamic task mapping when the work items are discovered during the run.

## Blueprint vs dag-factory

| Question | Blueprint | dag-factory |
| --- | --- | --- |
| Primary audience | Platform teams building governed templates | Teams that want YAML-defined DAGs |
| YAML describes | Validated template steps | DAGs, tasks, operators, dependencies |
| Python role | Defines reusable templates and Pydantic schemas | Optional helpers and loader; YAML names operators directly |
| Validation style | Pydantic config models and generated schemas | YAML linting plus Airflow parse/import checks |
| Astro IDE support | Generates schemas for visual forms | General YAML authoring, not Blueprint form schemas |
| Best fit | Self-service templates with a constrained interface | Declarative DAG definitions using standard operators |

## Validation

Validate the Blueprint YAML:

```bash
uvx --from airflow-blueprint --with apache-airflow-providers-snowflake blueprint lint dags/example_05_s3_to_snowflake_blueprint.dag.yaml --template-dir dags/blueprints
```

Regenerate Blueprint schemas:

```bash
uvx --from airflow-blueprint --with apache-airflow-providers-snowflake blueprint schema s3_to_snowflake --template-dir dags/blueprints -o blueprint/generated-schemas/s3_to_snowflake.schema.json
uvx --from airflow-blueprint --with apache-airflow-providers-snowflake blueprint schema --dag-args --template-dir dags/blueprints -o blueprint/generated-schemas/dag-args.schema.json
```

Validate the dag-factory YAML:

```bash
dagfactory lint dags/dag_factory/example_06_s3_to_snowflake_dag_factory.yaml
```

Check that DAGs parse in the Astro Runtime image:

```bash
astro dev parse
```

## Running Locally

Start Airflow locally with:

```bash
astro dev start
```

Then open the Airflow UI at `http://localhost:8080/`.

Do not trigger these DAGs against real infrastructure until the placeholder values have been replaced with valid S3 buckets, Snowflake stages, Snowflake tables, and Airflow connections.
