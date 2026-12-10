# W3C Web Logs ETL Pipeline

> I built this pipeline to turn 93 W3C IIS log files from 2009-2011 into a warehouse Power BI can read directly. The repo holds **875** tests collected by pytest, **16** dbt models with **128** manifest test nodes, and **7** GitHub Actions workflow files. The June to September 2026 Azure receipt shows **153,377** Silver rows. The same 18 CSV outputs are in the repo as local exports.

ETL or ELT? I use ETL in the title because the Silver to warehouse leg enriches and validates records before export, and because readers search for that term. Bronze holds raw parsed logs. Silver adds GeoIP and computed fields. dbt then models the star schema after the warehouse load. The medallion shape is the same either way.

<p align="center">
<a href="https://www.databricks.com/"><img src="https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&labelColor=000000&logo=databricks"></a>
<a href="https://delta.io/"><img src="https://img.shields.io/badge/Delta_Lake-4AB197?style=for-the-badge&labelColor=000000&logo=delta"></a>
<a href="https://spark.apache.org/"><img src="https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&labelColor=000000&logo=apachespark"></a>
<a href="https://spark.apache.org/docs/latest/api/python/"><img src="https://img.shields.io/badge/PySpark-FFD43B?style=for-the-badge&labelColor=000000&logo=python"></a>
<a href="https://airflow.apache.org/"><img src="https://img.shields.io/badge/Apache_Airflow-017CEE?style=for-the-badge&labelColor=000000&logo=apache-airflow"></a>
<a href="https://www.getdbt.com/"><img src="https://img.shields.io/badge/dbt-FF694B?style=for-the-badge&labelColor=000000&logo=dbt"></a>
<a href="https://azure.microsoft.com/"><img src="https://img.shields.io/badge/Azure-0078D4?style=for-the-badge&labelColor=000000&logo=microsoftazure"></a>
<a href="https://www.microsoft.com/sql-server"><img src="https://img.shields.io/badge/SQL_Server-CC2927?style=for-the-badge&labelColor=000000&logo=microsoftsqlserver"></a>
<a href="https://www.postgresql.org/"><img src="https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&labelColor=000000&logo=postgresql"></a>
<a href="https://www.terraform.io/"><img src="https://img.shields.io/badge/Terraform-7B42BC?style=for-the-badge&labelColor=000000&logo=terraform"></a>
<a href="https://www.docker.com/"><img src="https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&labelColor=000000&logo=docker"></a>
<a href="https://github.com/features/actions"><img src="https://img.shields.io/badge/GitHub_Actions-2088FF?style=for-the-badge&labelColor=000000&logo=githubactions"></a>
<a href="https://www.python.org/"><img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&labelColor=000000&logo=python"></a>
<a href="https://powerbi.microsoft.com/"><img src="https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&labelColor=000000&logo=powerbi"></a>
<a href="https://prometheus.io/"><img src="https://img.shields.io/badge/Prometheus-E6522C?style=for-the-badge&labelColor=000000&logo=prometheus"></a>
<a href="https://grafana.com/"><img src="https://img.shields.io/badge/Grafana-F46800?style=for-the-badge&labelColor=000000&logo=grafana"></a>
<a href="https://openlineage.io/"><img src="https://img.shields.io/badge/OpenLineage-7C3AED?style=for-the-badge&labelColor=000000&logo=openlineage"></a>
<a href="https://marquezproject.ai/"><img src="https://img.shields.io/badge/Marquez-1F6FEB?style=for-the-badge&labelColor=000000"></a>
<a href="https://redis.io/"><img src="https://img.shields.io/badge/Redis-DC382D?style=for-the-badge&labelColor=000000&logo=redis"></a>
<a href="https://docs.pytest.org/"><img src="https://img.shields.io/badge/Pytest-0A9EDC?style=for-the-badge&labelColor=000000&logo=pytest"></a>
</p>

<p align="center">
  <a href="https://github.com/AhmedIkram05/w3c-etl-pipeline/actions/workflows/ci.yml"><img src="https://github.com/AhmedIkram05/w3c-etl-pipeline/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/AhmedIkram05/w3c-etl-pipeline/actions/workflows/cd.yml"><img src="https://github.com/AhmedIkram05/w3c-etl-pipeline/actions/workflows/cd.yml/badge.svg" alt="CD"></a>
  <a href="https://github.com/AhmedIkram05/w3c-etl-pipeline/actions/workflows/codeql.yml"><img src="https://github.com/AhmedIkram05/w3c-etl-pipeline/actions/workflows/codeql.yml/badge.svg" alt="CodeQL"></a>
  <a href="https://codecov.io/gh/AhmedIkram05/w3c-etl-pipeline"><img src="https://codecov.io/gh/AhmedIkram05/w3c-etl-pipeline/branch/main/graph/badge.svg" alt="Codecov"></a>
</p>

<p align="center">
  <a href="docs/w3c-etl-dashboard.pdf">
    <img src="docs/media/summary.png" alt="W3C ETL Dashboard" width="760"/>
  </a>
  <br/>
  <em>Click the preview to open the PDF export of the 7-page Power BI dashboard. Frames are dated receipts from June to September 2026.</em>
</p>

> Status: the Azure estate is no longer running. I ran it from June to September 2026 and rebuilt the repo in December 2026, so each Azure screenshot and row figure below is a dated receipt from that run. The local Docker stack still runs from this repo.

<details>
<summary>Contents</summary>

- [Architecture Overview](#architecture-overview)
- [Engineering Highlights](#engineering-highlights)
- [Key Metrics at a Glance](#key-metrics-at-a-glance)
- [Proof and Demos](#proof-and-demos)
- [Component Deep Dives](#component-deep-dives)
- [Design Decisions](#design-decisions)
- [Testing](#testing)
- [Infrastructure](#infrastructure)
- [CI CD Pipeline](#ci-cd-pipeline)
- [Security Model](#security-model)
- [Getting Started](#getting-started)
- [Project Structure](#project-structure)
- [Documentation](#documentation)
- [Related Projects](#related-projects)
- [About This Project](#about-this-project)

</details>

## Architecture Overview

I run two paths from the same source logs. The local path runs PySpark jobs on Docker. The Azure path ran Databricks serverless. Both paths land in a warehouse, run dbt, and produce the same 18 CSV exports. Power BI read from Azure SQL in the Azure run, and a weekly Power Automate flow refreshed the report.

```mermaid
flowchart TD
    classDef source fill:#3b82f6,color:#fff,stroke:#1e40af
    classDef ingest fill:#10b981,color:#fff,stroke:#047857
    classDef dlt fill:#8b5cf6,color:#fff,stroke:#6d28d9
    classDef sql fill:#f59e0b,color:#fff,stroke:#d97706
    classDef dbtclass fill:#ef4444,color:#fff,stroke:#dc2626
    classDef bi fill:#ec4899,color:#fff,stroke:#db2777
    classDef lineage fill:#7c3aed,color:#fff,stroke:#5b21b6

    source["93 W3C IIS log files<br/>2009-2011"]:::source

    adls["ADLS Gen2<br/>raw-logs container"]:::ingest
    bronze["DLT Bronze (serverless)<br/>Auto Loader binaryFile<br/>7 expect_or_drop checks"]:::dlt
    silver["DLT Silver (serverless)<br/>readChangeFeed CDC<br/>GeoIP, 3 expectations"]:::dlt
    jdbc["JDBC export notebook<br/>pymssql multi-row INSERT"]:::sql
    azsql["Azure SQL serverless<br/>GP_S_Gen5_1, auto-pause 60 min<br/>dbo.raw_enriched, 31 cols"]:::sql
    dims_azure["Airflow export_dimensions (Azure)<br/>T-SQL MERGE SCD Type 2 dims"]:::dbtclass

    spark["PySpark jobs (local)<br/>bronze_ingestion, silver_enrichment<br/>export_warehouse"]:::ingest
    delta["Delta tables"]:::ingest
    dims_local["Airflow export_dimensions (local)<br/>PostgreSQL SCD Type 2 dims"]:::dbtclass
    pg["PostgreSQL 17<br/>local warehouse"]:::sql

    dbt["dbt: 16 models, 128 test nodes<br/>dual-dialect T-SQL / PostgreSQL"]:::dbtclass
    csv["18 CSV exports"]:::bi
    powerbi["Power BI (7 pages)<br/>served from Azure SQL<br/>weekly Power Automate refresh"]:::bi
    lineage["OpenLineage to Marquez<br/>Airflow listener, dbt-ol and<br/>quality facet on the local path"]:::lineage

    source -->|"ABFSS path (Azure)"| adls
    adls -->|"Auto Loader"| bronze
    bronze -->|"readChangeFeed"| silver
    silver -->|"collect, pymssql batch write"| jdbc
    jdbc --> azsql
    azsql --> dims_azure
    source -->|"local files"| spark
    spark --> delta
    delta -->|"export_warehouse"| pg
    pg --> dims_local
    dims_azure -->|"dataset trigger"| dbt
    dims_local -->|"dataset trigger"| dbt
    dbt -->|"Azure SQL marts"| powerbi
    dbt -->|"self-serve exports"| csv

    dims_local -.->|"task events (local)"| lineage
    dbt -.->|"quality facet (local)"| lineage
```

The local and Azure dimension paths use different SQL, so I kept them separate in the code and in this README. Azure uses a T-SQL MERGE keyed by a SHA2_256 hash of country, region, city, latitude and longitude. Local PostgreSQL uses expire and insert statements keyed by IP address, with a tuple comparison over seven attributes.

## Engineering Highlights

| Area | Decision | Why |
| --- | --- | --- |
| Databricks compute | Serverless DLT pipelines for Bronze and Silver | I chose serverless DLT so I had no cluster sizing or patching to run. Auto Loader watches the raw-logs container in binaryFile format and lands parsed records in Delta. |
| GeoIP in DLT | Pure-Python maxminddb with two UDFs and a lazy singleton reader | Serverless compute cannot install compiled libraries. I used the pure-Python reader with a lazy singleton, so it loads once and returns a struct and an ISP value per record. Local PySpark uses a geoip2 broadcast join on distinct IPs. Standalone Unity Catalog notebooks cover ad hoc checks. |
| Silver to Azure SQL export | pymssql with multi-row INSERT statements of 48 rows at 31 columns | Databricks serverless (Spark Connect) supports JDBC reads only, not writes, so I collect the batch in a notebook task and write it with pymssql. At 48 rows times 31 columns, each statement stays under the 1500 parameter budget. |
| Export reliability | Four connection attempts with 15 times 2 to the power n plus jitter backoff, and a tracking table keyed by source_file | Retries apply only to connection failures reported as unavailable or timeout; the insert path itself has no retry. The tracking row lets a rerun skip a source file that already landed. I filter before collect, so the driver gets only rows that pass the export rules. |
| Dimension loads (Azure) | T-SQL MERGE with SHA2_256(country, region, city, latitude, longitude) and an OUTPUT clause | One MERGE statement expires the current row and inserts its replacement. A filtered unique index allows one current row per hash. ISP is the only tracked attribute outside the hash, through MAX(isp). Dim_useragent uses a MERGE upsert keyed by MD5. |
| Dimension loads (local) | PostgreSQL expire and insert statements keyed by IP, plus INSERT ON CONFLICT DO NOTHING for dim_useragent | The local exporter uses a seven-attribute tuple with IS DISTINCT FROM to decide expiry. I kept this path separate from the Azure MERGE path because the keying and dialect differ. |
| dbt dialect handling | Inline target.type branches plus a macro dispatch file at macros/t_sql_compat.sql | dbt parses duplicate model files as separate models in one DAG. Per-dialect copies would double the model count, so I used inline branches. The same 16 models compile against PostgreSQL and T-SQL. |
| Fact deduplication | A 12-component MD5 unique key with incremental watermark and a three-day lookback | The composite key removes duplicate fact rows across overlapping loads. Watermark refreshes read only the recent window. To reload older data I run a full refresh. |
| Orchestration | Airflow dataset triggers between export_dimensions and dbt, with Airflow scheduling the Databricks workflow on Fridays at 17:00 UTC | Dataset triggers fire when upstream data lands. I used triggers instead of polling sensors in the DAGs. The Databricks workflow has no schedule in Terraform, so Airflow is the single scheduler. |
| Backfill | Salted repartition over log_date and a salt column, default salt 16 and target 32 partitions, with Delta replaceWhere | Heavy crawler IPs load a few partitions hard. Salting spreads those rows. replaceWhere rewrites only the requested date slice. In a test fixture with a 14 times hotspot, the max to min partition ratio fell from 14 to 1.47, with a BroadcastHashJoin in the plan. |
| CSV row handling | tuple(row) iteration in the export loop | I feed tuple(row) straight to the writer in the export loop. I skip building a dictionary for each row, so the 153,377-row June to September 2026 Silver receipt batch moves without that extra allocation. |
| Identity scope | OIDC from GitHub Actions to Azure | The GitHub to Azure leg uses federated tokens. The Databricks secret scope still holds six secrets, including the SQL password and the storage key. Airflow reaches Databricks with a personal access token. |

## Key Metrics at a Glance

I split the table below into two groups. Receipt rows are the Azure and Power BI run from June to September 2026. Reproducible rows are what the committed local data produces today. I kept the groups apart because the pipelines, filters and source scopes differ.

| Scope | Metric | Value |
| --- | --- | --- |
| Receipt, June to September 2026 | Bronze rows ingested | **153,380** with **0** rows dropped by 7 expect_or_drop checks |
| Receipt, June to September 2026 | Silver rows exported to Azure SQL | **153,377** with **3** rows dropped by Silver expectations |
| Receipt, June to September 2026 | Power BI requests across countries | **155.6K** requests across **88** countries |
| Receipt, June to September 2026 | Human and bot split in Power BI | **62%** human traffic |
| Receipt, June to September 2026 | Fact deduplication in dbt | **213** duplicates removed, from 155,570 rows to 155,357 rows |
| Reproducible, local data | Source log files | **93** files with **155,572** data lines |
| Reproducible, local data | Committed fact CSV rows | **153,170** rows in fact_webrequest |
| Reproducible, local data | Dim geolocation CSV | **1,586** rows across **106** countries |
| Reproducible, local data | Dim useragent CSV | **2,041** rows |
| Repo, current | pytest collection | **875** tests total, **845** selected in CI |
| Repo, current | dbt models and test nodes | **16** models and **128** test nodes in the manifest |
| Repo, current | GitHub Actions workflow files | **7** files under .github/workflows |
| Repo, current | Grafana dashboards and Prometheus rules | **3** dashboards with **23** panels, **8** alert rules |

## Proof and Demos

Each frame below is a dated receipt from the June to September 2026 run. I kept every asset at width 760 so the sizes match on the page. Power BI read from Azure SQL, and a weekly Power Automate flow refreshed the dataset. The 18 CSVs are also available as self-serve exports from the same dbt project.

### Power BI Dashboard

I built each page around one question for the site team. The figures come from the June to September 2026 run.

- Page 1, At a Glance: How much traffic arrived, and which countries account for most of it?
- Page 2, What Are People Accessing: Which pages and file types carry the load, and where do visitors hit errors?
- Page 3, Where Are Visitors Coming From: Which countries and cities send the audience, and which referrers matter?
- Page 4, Who Is Hitting the Site: How much traffic comes from people, and how much comes from crawlers?
- Page 5, Who Are the Visitors: Which browsers, devices and networks do visitors use?
- Page 6, How Fast Is the Server: Which files respond slowly, and how does response time vary by content type?
- Page 7, When Is the Site Busiest: Which hours and weekdays carry peak load for capacity planning?

<p align="center">
  <img src="docs/media/powerbi.gif" alt="Power BI dashboard showing all 7 pages" width="760"/>
</p>
<em>Power BI dashboard frames, June to September 2026 receipt. Open the [PDF export](docs/w3c-etl-dashboard.pdf) for the static version of the 7 pages.</em>

### Orchestration

<p align="center">
  <img src="docs/media/orchestration.gif" alt="Airflow DAG graphs and Databricks workflow runs" width="760"/>
</p>
<em>Airflow DAG graphs, Databricks workflow and DLT pipeline runs, and the Power Automate refresh schedule, June to September 2026 receipt.</em>

### Azure Estate

<p align="center">
  <img src="docs/media/azure-estate.gif" alt="Azure resource group, ADLS containers and SQL schema" width="760"/>
</p>
<em>Azure resource group, ADLS containers, Azure SQL schema and Unity Catalog, June to September 2026 receipt. The estate is no longer alive.</em>

### Observability

<p align="center">
  <img src="docs/media/observability.gif" alt="Grafana dashboards and Prometheus targets" width="760"/>
</p>
<em>Grafana dashboards with Prometheus targets and alert rules behind them, June to September 2026 receipt.</em>

### Continuous Integration

<p align="center">
  <img src="docs/media/cicd.gif" alt="CI job runs and CD deployment runs" width="760"/>
</p>
<em>CI runs with lint, test, dbt-compile and terraform jobs, plus recorded CD plan, apply and rollback runs, June to September 2026 receipt. CI carried four jobs, and CD handled plan, apply and rollback. No smoke test job exists in the workflows.</em>

### dbt Modelling

<p align="center">
  <img src="docs/media/dbt.gif" alt="dbt lineage graph and star schema dimensions" width="760"/>
</p>
<em>dbt lineage graph and star schema dimension tables, June to September 2026 receipt.</em>

## Component Deep Dives

I put the full design in [docs/README-full.md](docs/README-full.md), sections 1 to 11. Go there for parser details, notebook code paths and warehouse schema notes.

- [Section 1, Azure Databricks DLT Bronze and Silver](docs/README-full.md#1-azure-databricks-dlt-bronze--silver), including the [Silver range backfill](docs/README-full.md#silver-range-backfill)
- [Section 2, Azure SQL and JDBC Export](docs/README-full.md#2-azure-sql--jdbc-export)
- [Section 3, Apache Airflow Orchestration](docs/README-full.md#3-apache-airflow-orchestration)
- [Section 4, dbt and the T-SQL Migration](docs/README-full.md#4-dbt--the-t-sql-migration)
- [Section 5, Power BI and Semantic Contract](docs/README-full.md#5-power-bi--semantic-contract)
- [Section 6, Terraform Infrastructure as Code](docs/README-full.md#6-terraform-infrastructure-as-code)
- [Section 7, Unity Catalog and Governance](docs/README-full.md#7-unity-catalog--governance)
- [Section 8, CI CD Pipeline](docs/README-full.md#8-cicd-pipeline)
- [Section 9, Monitoring and Observability](docs/README-full.md#9-monitoring--observability)
- [Section 10, Data Lineage and OpenLineage](docs/README-full.md#10-data-lineage--openlineage-marquez)
- [Section 11, Testing Strategy](docs/README-full.md#11-testing-strategy)

## Design Decisions

| Decision | Alternative considered | Reason |
| --- | --- | --- |
| Inline dialect branches in dbt models | Separate Azure model files | I used inline branches because dbt would parse both copies as independent models. One model definition compiles on PostgreSQL and T-SQL. |
| Serverless DLT pipelines | Fixed job clusters with virtual machines | I chose serverless DLT to take cluster management out of the operating work. Auto Loader handles file arrival in the lake container. |
| SCD Type 2 dimension history on both paths, with path-specific SQL | Type 1 overwrite in place | I kept history because geolocation attributes change. Azure uses a MERGE with an OUTPUT clause. Local PostgreSQL uses expire and insert statements keyed by IP. |
| Thin Power BI reports over dbt marts | Business logic inside Power BI measures | I keep transformations in dbt and SQL, and the report presents the mart tables. The warehouse stays the single place where definitions change. |
| Weekly Power Automate refresh | Streaming refresh or a direct connection with no schedule | The source logs cover 2009-2011 and stay fixed. I chose a weekly refresh through the full stack because it exercises every layer on a predictable cadence. |
| OIDC federation from GitHub Actions to Azure | Long-lived client secrets in CI | I used federated tokens to shorten credential lifetime on the GitHub to Azure leg. Databricks still stores six secrets in its secret scope for runtime access. |
| tuple(row) in the CSV and JDBC export loops | Row dictionaries per record | I iterate tuple(row) directly. That avoids building a dictionary for every exported row. |

The full fifteen-row table with alternatives is in [docs/README-full.md](docs/README-full.md#design-decisions).

## Testing

I collect 875 tests with pytest. CI selects 845 of them with the marker expression `not integration and not dbt_compile`. Eighteen integration tests and twelve dbt_compile tests sit outside that selection. Inside the CI selection, 94 tests carry the terraform marker and 32 carry the dag_integrity marker.

CI sends the coverage report to Codecov. I set no coverage gate and no fail_under threshold, so the upload reports a number and blocks nothing.

dbt has 16 models and 128 test nodes in the manifest. Terraform tests run in CI against the platform stack. The CI workflow has four jobs: lint, test, dbt-compile and terraform.

PostgreSQL versions differ by service, and I state them where they matter. Compose pins PostgreSQL 17. The ci.yml dbt-compile job uses PostgreSQL 17. The reusable test workflow uses a PostgreSQL 16 service container.

## Infrastructure

Terraform has two stacks. The platform stack holds four modules. Networking provisions a virtual network at 10.0.0.0/16 with two subnets and two network security groups. Datalake provisions ADLS Gen2 with hierarchical namespace and containers named raw-logs, bronze, silver and gold. The Databricks module provisions the workspace. The warehouse module provisions an Azure SQL serverless database, GP_S_Gen5_1, with auto-pause after 60 minutes.

The Databricks stack declares 25 resources: two DLT pipelines, one workflow with three serverless tasks and no schedule, three Unity Catalog schemas, a secret scope with six secrets, and seven notebooks plus two workspace files. Airflow triggers the workflow on Fridays at 17:00 UTC. That trigger is the only schedule for the Azure path.

I kept Azure Monitor coverage narrow in the current Terraform. One metric alert covers the SQL auto-pause event at info severity. The log alert sits behind a variable that the dev tfvars turn off, so zero log alerts run in dev. Terraform holds no budget resources and no prevent_destroy settings today.

## CI CD Pipeline

I keep seven workflow files under .github/workflows. CD no longer runs. The frames above are receipts from the June to September 2026 run.

| File | Purpose |
| --- | --- |
| ci.yml | Runs lint, test, dbt-compile and terraform jobs on every push |
| _reusable-test.yml | Shared test workflow with a PostgreSQL 16 service container |
| _reusable-lint.yml | Shared lint workflow for ruff and mypy scopes |
| _reusable-terraform.yml | Shared Terraform validation workflow |
| cd.yml | Recorded plan, apply and rollback runs from the live period |
| codeql.yml | CodeQL security analysis |
| dependabot-auto-merge.yml | Automatic merge handling for Dependabot pull requests |

## Security Model

GitHub Actions reaches Azure through OIDC federation. The runner exchanges a token for Azure access, so I store no client secret in GitHub. Databricks holds a secret scope with six secrets, including the SQL password and the storage key, and the pipelines read those values at runtime. Airflow reaches Databricks with a personal access token. Network security groups deny internet ingress to the data subnets in the platform design. The Azure SQL serverless instance pauses after 60 minutes idle, so the warehouse sits open for a shorter window.

## Getting Started

### Prerequisites

| Requirement | Notes |
| --- | --- |
| Python 3.12 or 3.13 | pyproject.toml declares at least 3.12 and below 3.14, and PySpark 4.0.5 runs on these versions |
| Java 17 | Spark 4.0.5 needs a Java 17 JVM on the local path |
| uv | Resolves the pinned dependencies from pyproject.toml and uv.lock |
| MaxMind licence key | Downloads the GeoLite2 City and ASN databases for GeoIP enrichment |
| Terraform CLI | Runs the Terraform tests and provisions the Azure stacks |

The pinned environment uses Spark and PySpark 4.0.5 and Airflow 2.11.2.

### Run the Code Locally

```bash
uv sync --extra dev --extra test
cp pipeline/.env.example pipeline/.env
uv run pytest tests/ -m "not integration and not dbt_compile"
uv run ruff check . && uv run ruff format --check .
uv run mypy --ignore-missing-imports tests/ pipeline/spark/jobs/ pipeline/dags/ pipeline/spark/databricks/
cd terraform/platform && terraform init -backend=false && terraform test
```

Integration tests need live Azure credentials. dbt_compile tests need a database. Terraform tests need an initialised working directory. The marker expression above leaves out the first two groups.

### Run the Full Local Stack

```bash
docker compose -f pipeline/docker-compose.yaml up -d
dbt deps --project-dir pipeline/dbt/w3c --profiles-dir pipeline/dbt
dbt run --project-dir pipeline/dbt/w3c --profiles-dir pipeline/dbt
dbt test --project-dir pipeline/dbt/w3c --profiles-dir pipeline/dbt
```

Compose defines 18 services; 16 start by default. The flower dashboard and the airflow-cli service sit behind profiles and start only when a profile selects them.

This command starts the Compose stack:

<p align="center">
  <img src="docs/media/docker.png" alt="Docker Compose architecture with Airflow, Spark, PostgreSQL and Grafana" width="760"/>
</p>
<em>Local Docker architecture, current repo layout.</em>

For a date-range backfill I run the silver_backfill job with spark-submit. It rewrites the selected log_date slice through Delta replaceWhere. Details are in [docs/README-full.md](docs/README-full.md#silver-range-backfill).

### Environment Variables

I listed only variables the code in this repo reads. I checked each name against the codebase.

| Variable | Where the code uses it |
| --- | --- |
| MAXMIND_LICENSE_KEY | GeoIP download step in Compose |
| W3C_DB_HOST, W3C_DB_PORT, W3C_DB_NAME, W3C_DB_USER, W3C_DB_PASS | Local PostgreSQL connection and the dbt dev profile |
| AZURE_SQL_SERVER, AZURE_SQL_USER | Azure SQL hosts in both the DAG path and the dbt Azure profile |
| AZURE_SQL_DB, AZURE_SQL_PASSWORD | dbt Azure profile only |
| AZURE_SQL_DATABASE, AZURE_SQL_PASS | Airflow DAGs and Compose Azure services |
| GEOIP_DB_PATH, GEOIP_ASN_DB_PATH | Local PySpark enrichment and backfill jobs |
| DATABRICKS_JOB_ID | Azure Airflow DAG that submits Databricks tasks |
| PROBE_INTERVAL_SECONDS | Freshness probe collection interval, default 900 seconds |
| PROBE_PORT | Freshness probe metrics listener, default 8000 |
| OPENLINEAGE_URL, OPENLINEAGE_NAMESPACE | Local lineage emission and the quality facet script |

The Azure SQL variable names differ by component. dbt profiles read AZURE_SQL_DB and AZURE_SQL_PASSWORD. The DAGs and Compose services read AZURE_SQL_DATABASE and AZURE_SQL_PASS. Set both pairs on the Azure path until the names converge.

## Project Structure

```text
w3c-etl-pipeline/
|-- pipeline/
|   |-- dags/                  Airflow DAGs for local and Azure paths
|   |-- spark/
|   |   |-- jobs/              PySpark ingestion, enrichment, export and backfill
|   |   `-- databricks/        DLT pipelines and export notebooks
|   |-- dbt/w3c/               dbt project with 16 models
|   |-- plugins/               Airflow plugins
|   |-- prometheus/            Alert rules and scrape config
|   |-- grafana/               Three dashboards, 23 panels
|   `-- scripts/               Freshness probe and lineage helpers
|-- terraform/
|   |-- platform/              Networking, datalake, workspace, warehouse
|   `-- databricks/            DLT, workflow, Unity Catalog, secrets
|-- tests/                     875 pytest tests collected
|-- docs/
|   |-- README-full.md         Sections 1 to 11 deep dive
|   |-- media/                 Screenshots, GIFs and the hero image
|   `-- w3c-etl-dashboard.pdf  Power BI PDF export
|-- .github/workflows/         Seven workflow files
|-- SECURITY.md
`-- pyproject.toml
```

## Documentation

- [docs/README-full.md](docs/README-full.md) holds the current deep dive across sections 1 to 11, the design decisions table, and local and Azure run instructions.
- [SECURITY.md](SECURITY.md) covers the reporting route for vulnerabilities.
- [pipeline/.env.example](pipeline/.env.example) lists the local environment template for the Compose stack.

## Related Projects

- [LAAD](https://github.com/AhmedIkram05/laad): Kafka ingestion into a three-layer anomaly detection pipeline with a FastAPI service and a React dashboard, plus a RAG diagnostic assistant. I built it to cover streaming ingestion and service design outside batch ETL.
- [DevSync](https://github.com/AhmedIkram05/devsync): A team task tracker with role-based boards, realtime project rooms and GitHub OAuth linking to issues and pull requests. I built it to cover identity, realtime state and external API integration.
- [StockLens](https://github.com/AhmedIkram05/StockLens): A mobile finance app that scans receipts with OCR, tracks a portfolio against LSTM forecasts, and exposes its backend through MCP tools. I built it to cover the path from capture to model output.

## About This Project

I built this pipeline to learn how a medallion lakehouse behaves when the load, the warehouse and the report each impose different constraints. The Azure estate gave me a real serverless target: DLT, Unity Catalog and a pausing SQL database. The local Docker path gave me a repeatable place to test parser and dbt changes without cloud spend. I took the Azure estate down during the December 2026 overhaul and kept the screenshots and row figures as dated receipts. A live Power BI link in 2026 would misrepresent the current state of the project. Power BI and Power Automate work happened outside this repo: the report served from Azure SQL, and a weekly Power Automate flow refreshed it. The two dimension implementations also live apart. Azure uses a MERGE path. Local PostgreSQL uses an expire and insert path. I maintain them in separate code. If I rebuilt the project today, I would put both dimension loaders behind one interface. I would also align the Azure SQL variable names across the DAGs and the dbt profile before adding new models.

---

<p align="center">
  <sub>Built with Azure, Databricks, dbt, Airflow, OpenLineage, Terraform, Python, and SQL.</sub>
</p>
