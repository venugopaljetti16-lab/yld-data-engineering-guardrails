# YLD Data Engineering Guardrails

**Proof-of-Concept demonstrating production-ready data engineering practices for YLD consultancy role.**

## Overview

This POC showcases end-to-end data engineering capabilities tailored to YLD's Senior Data Engineer role requirements:

- **SQL as engineering**: reviewable, testable SQL with deliberate materialization choices
- **Transformation architecture**: idempotent, incremental, dependency-aware DAG workflows
- **Data testing**: schema contracts, assertion-based validation, and transformation logic tests
- **CI/CD for data**: version control, environment promotion, rollback strategies
- **Data observability**: SRE-style reliability indicators and incident response patterns
- **Platform fluency**: dbt, Airflow, BigQuery, Docker orchestration

## Tech Stack

- **Transformation**: dbt (dimensional modeling, incremental materialization)
- **Orchestration**: Apache Airflow (DAG-based pipeline scheduling)
- **Platform**: BigQuery (cloud data warehouse)
- **Testing**: dbt tests (schema contracts, assertions), pytest (transformation logic)
- **CI/CD**: GitHub Actions (quality gates, environment promotion)
- **Infrastructure**: Docker (reproducible deployment)

## Project Structure

```
yld-data-engineering-guardrails/
├── dbt_project/              # dbt transformation layer
│   ├── models/
│   │   ├── staging/          # Raw data ingestion and type casting
│   │   ├── intermediate/     # Business logic transformation
│   │   └── marts/            # Dimensional models for analytics
│   ├── tests/                # Schema contracts and assertions
│   └── dbt_project.yml
├── airflow_dags/             # Orchestration workflows
│   ├── transform_pipeline.py
│   └── observability.py
├── tests/                    # Transformation logic tests
│   ├── test_idempotency.py
│   ├── test_incremental.py
│   └── test_data_quality.py
├── .github/workflows/        # CI/CD pipelines
│   └── data_quality_gate.yml
├── docker-compose.yml        # Local development environment
└── README.md
```

## Key Features

### 1. SQL as Engineering

All SQL is:
- **Reviewable**: clear CTEs, documented materialization choices, query plan comments
- **Testable**: schema contracts enforce data quality at build time
- **Performant**: materialization strategies (table/view/incremental) optimize cost and query latency

Example dbt model with materialization trade-offs:

```sql
-- models/marts/fact_orders.sql
{{
  config(
    materialized='incremental',
    unique_key='order_id',
    cluster_by=['order_date'],
    partition_by={
      'field': 'order_date',
      'data_type': 'date',
      'granularity': 'day'
    }
  )
}}

-- Incremental strategy reduces cost by only processing new data
-- Partitioning enables pruning for date-range queries
-- Clustering optimizes joins on order_id

with orders as (
  select * from {{ ref('stg_orders') }}
  {% if is_incremental() %}
  where order_date >= (select max(order_date) from {{ this }})
  {% endif %}
)
select
  order_id,
  customer_id,
  order_date,
  order_total,
  order_status
from orders
```

### 2. Transformation Architecture

- **Idempotent**: re-running DAGs produces identical results (no duplicates, no corruption)
- **Incremental**: only new/changed data is processed (cost optimization)
- **Dependency-aware**: dbt DAG ensures correct execution order across staging → intermediate → marts

Example Airflow DAG:

```python
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'yld_transform_pipeline',
    default_args=default_args,
    description='YLD data transformation with observability',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=['data-engineering', 'yld'],
) as dag:

    test_schema = BashOperator(
        task_id='test_schema_contracts',
        bash_command='cd /opt/dbt && dbt test --select tag:schema',
    )

    run_staging = BashOperator(
        task_id='transform_staging',
        bash_command='cd /opt/dbt && dbt run --select staging',
    )

    run_marts = BashOperator(
        task_id='transform_marts',
        bash_command='cd /opt/dbt && dbt run --select marts',
    )

    test_data_quality = BashOperator(
        task_id='test_data_quality',
        bash_command='cd /opt/dbt && dbt test --select tag:quality',
    )

    test_schema >> run_staging >> run_marts >> test_data_quality
```

### 3. Data Testing

Three layers of testing:

1. **Schema contracts** (dbt tests): enforce column types, not-null, uniqueness, relationships
2. **Assertion-based validation** (dbt tests): business rule checks (e.g., order_total >= 0)
3. **Transformation logic tests** (pytest): verify idempotency, incremental behavior, edge cases

Example schema contract:

```yaml
# models/staging/schema.yml
version: 2

models:
  - name: stg_orders
    description: Staged order data with type casting and validation
    columns:
      - name: order_id
        description: Primary key
        tests:
          - unique
          - not_null
      - name: order_date
        description: Order creation date
        tests:
          - not_null
          - dbt_utils.expression_is_true:
              expression: ">= '2020-01-01'"
      - name: order_total
        description: Total order value
        tests:
          - not_null
          - dbt_utils.expression_is_true:
              expression: ">= 0"
```

### 4. CI/CD for Data

GitHub Actions workflow enforces quality gates before merge:

```yaml
# .github/workflows/data_quality_gate.yml
name: Data Quality Gate

on:
  pull_request:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - name: Setup dbt
        run: |
          pip install dbt-bigquery
          cd dbt_project && dbt deps
      - name: Run schema tests
        run: cd dbt_project && dbt test --select tag:schema
      - name: Run incremental transformation test
        run: pytest tests/test_incremental.py
      - name: Validate query plans
        run: pytest tests/test_query_performance.py
```

### 5. Data Observability

SRE-style reliability monitoring:

- **Measurable indicators**: freshness SLAs, row count deltas, schema drift detection
- **Alerting**: Airflow failure callbacks, dbt test failures trigger notifications
- **Incident response**: runbooks for pipeline triage, rollback procedures, root cause analysis

Example observability DAG:

```python
from airflow.operators.python import PythonOperator

def check_data_freshness(**context):
    """Alert if source data is stale."""
    from google.cloud import bigquery
    client = bigquery.Client()

    query = """
        SELECT MAX(updated_at) as last_update
        FROM `project.dataset.orders`
    """
    result = client.query(query).to_dataframe()
    last_update = result['last_update'][0]

    if (datetime.now() - last_update).total_seconds() > 3600:
        raise ValueError(f"Data is stale: last update {last_update}")

freshness_check = PythonOperator(
    task_id='check_freshness',
    python_callable=check_data_freshness,
)
```

## Running Locally

### Prerequisites

- Docker & Docker Compose
- Python 3.9+
- BigQuery service account credentials

### Setup

```bash
# Clone the repository
git clone https://github.com/venugopaljetti16-lab/yld-data-engineering-guardrails.git
cd yld-data-engineering-guardrails

# Set BigQuery credentials
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/credentials.json

# Start Airflow + dbt
docker-compose up -d

# Access Airflow UI
open http://localhost:8080
```

### Running Tests

```bash
# Schema contracts
cd dbt_project && dbt test --select tag:schema

# Transformation logic
pytest tests/

# Idempotency check
pytest tests/test_idempotency.py -v
```

## Key Design Decisions

### Materialization Strategy

| Layer | Materialization | Why |
|-------|----------------|-----|
| Staging | View | Low cost, always fresh, minimal storage |
| Intermediate | Ephemeral | No persistence needed, reduces clutter |
| Marts | Incremental Table | Optimizes query performance, cost-effective for large datasets |

### Testing Philosophy

- **Catch at build time**: schema contracts fail fast before bad data propagates
- **Defer to observability**: runtime checks for data freshness, volume deltas, schema drift

### DAG Design

- **Idempotent by default**: re-running the same date partition produces identical results
- **Dependency-aware**: dbt ref() ensures correct execution order across layers
- **Incremental where possible**: reduces compute cost and runtime for large datasets

## YLD Role Fit

This POC demonstrates capabilities directly aligned with YLD's Senior Data Engineer requirements:

1. **Consultancy-ready**: adapts to different contexts (legacy warehouse migrations, greenfield lakehouses, struggling transformation layers)
2. **SQL as engineering**: reviewable, testable, performant SQL with query planning and materialization awareness
3. **Platform fluency**: dbt, Airflow, BigQuery orchestration with production-ready patterns
4. **Data testing**: schema contracts, assertion-based validation, transformation logic tests
5. **CI/CD for data**: version control, environment promotion, rollback strategies
6. **Data observability**: SRE-style reliability indicators, alerting, incident response
7. **Cost-conscious**: materialization choices, incremental strategies, compute resource management

## Next Steps

To extend this POC for production:

1. Add data lineage tracking (OpenLineage + Marquez)
2. Implement data cataloguing (DataHub or Atlan)
3. Add sensitive data classification (Terraform-managed IAM policies)
4. Expand observability with Prometheus + Grafana dashboards
5. Integrate with data quality frameworks (Great Expectations, Soda)

## Contact

**Venu Gopal Jetti**
- LinkedIn: [linkedin.com/in/venu-gopal-jetti-6a412124b](https://www.linkedin.com/in/venu-gopal-jetti-6a412124b/)
- GitHub: [github.com/venugopaljetti16-lab](https://github.com/venugopaljetti16-lab)
- Email: venugopal.jetti16@gmail.com
