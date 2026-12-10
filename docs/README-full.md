# W3C Web Logs ETL Pipeline

> ⚠️ This is the **complete design document** (all 11 component deep dives, the full design-decisions table, and every proof image). For a quick overview, see the [main README](../README.md).

> **Status, checked December 2026:** the Azure estate is no longer running. I ran it from June to September 2026 and took it down in the December 2026 overhaul, so Azure figures here are receipts from that run. Figures you can reproduce locally today are labelled as local: 93 source files, a fact CSV with 153,170 rows in `pipeline/data/Star-Schema/`, and the local CSV dimension snapshots. I built the Power BI report and the Power Automate flow outside this repo as part of the project. I describe them here as designed. The dated screenshots and PDF export below cover the dashboard.

> Serverless Databricks DLT ingested 93 W3C IIS log files through a Bronze to Silver medallion architecture in Unity Catalog, June to September 2026 receipts. It exported 153,377 enriched rows to Azure SQL in that run. dbt (16 models, dual-dialect T-SQL/PostgreSQL) built a star schema that Power BI read from Azure SQL. The project also produced 18 self-serve CSV exports. Airflow orchestrated the local Docker path and the Azure path. Terraform managed the infrastructure. Grafana showed the local stack. OpenLineage events went to Marquez from the local stack, from `dbt-ol` on the local dbt DAG, and from Azure dataset inlets and outlets (see section 10).

> **ETL or ELT?** Mostly ELT. I load raw files into Bronze. I transform them in the lake to Silver (GeoIP plus computed fields), then model with dbt after the Azure SQL load. I kept the ETL name because recruiters search for it. The Silver to Azure SQL export leg is ETL in the ordinary sense: enriched rows, loaded via pymssql.

<p align="center">
  <img src="https://img.shields.io/badge/Azure-0078D4?style=for-the-badge&labelColor=000000&logo=microsoftazure" alt="Azure">
  <img src="https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&labelColor=000000&logo=databricks" alt="Databricks">
  <img src="https://img.shields.io/badge/dbt-FF694B?style=for-the-badge&labelColor=000000&logo=dbt" alt="dbt">
  <img src="https://img.shields.io/badge/Airflow-017CEE?style=for-the-badge&labelColor=000000&logo=apache-airflow" alt="Airflow">
  <img src="https://img.shields.io/badge/Terraform-7B42BC?style=for-the-badge&labelColor=000000&logo=terraform" alt="Terraform">
  <img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&labelColor=000000&logo=python" alt="Python">
  <img src="https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&labelColor=000000&logo=powerbi" alt="Power BI">
  <img src="https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&labelColor=000000&logo=apachespark" alt="Spark">
  <img src="https://img.shields.io/badge/PySpark-FFD43B?style=for-the-badge&labelColor=000000&logo=python" alt="PySpark">
  <img src="https://img.shields.io/badge/Delta_Lake-4AB197?style=for-the-badge&labelColor=000000&logo=delta" alt="Delta Lake">
  <img src="https://img.shields.io/badge/SQL_Server-CC2927?style=for-the-badge&labelColor=000000&logo=microsoftsqlserver" alt="SQL Server">
  <img src="https://img.shields.io/badge/PostgreSQL-336791?style=for-the-badge&labelColor=000000&logo=postgresql" alt="PostgreSQL">
  <img src="https://img.shields.io/badge/Redis-DC382D?style=for-the-badge&labelColor=000000&logo=redis" alt="Redis">
  <img src="https://img.shields.io/badge/Grafana-F46800?style=for-the-badge&labelColor=000000&logo=grafana" alt="Grafana">
  <img src="https://img.shields.io/badge/Prometheus-E6522C?style=for-the-badge&labelColor=000000&logo=prometheus" alt="Prometheus">
  <img src="https://img.shields.io/badge/OpenLineage-7C3AED?style=for-the-badge&labelColor=000000&logo=openlineage" alt="OpenLineage">
  <img src="https://img.shields.io/badge/Marquez-1F6FEB?style=for-the-badge&labelColor=000000" alt="Marquez">
  <img src="https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&labelColor=000000&logo=docker" alt="Docker">
  <img src="https://img.shields.io/badge/GitHub_Actions-2088FF?style=for-the-badge&labelColor=000000&logo=githubactions" alt="GitHub Actions">
  <img src="https://img.shields.io/badge/pytest-0A9EDC?style=for-the-badge&labelColor=000000&logo=pytest" alt="pytest">
</p>

<p align="center">
  <a href="https://github.com/AhmedIkram05/w3c-etl-pipeline/actions/workflows/ci.yml"><img src="https://github.com/AhmedIkram05/w3c-etl-pipeline/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://codecov.io/gh/AhmedIkram05/w3c-etl-pipeline"><img src="https://codecov.io/gh/AhmedIkram05/w3c-etl-pipeline/branch/main/graph/badge.svg" alt="Codecov"></a>
</p>

<p align="center">
  <a href="w3c-etl-dashboard.pdf">
    <img src="media/summary.png" alt="W3C ETL Dashboard" width="800"/>
  </a>
  <br/>
  <em>Click the preview to open the PDF export of the 7-page Power BI dashboard. The report is no longer hosted live (checked December 2026); the PDF and screenshots are dated receipts from June to September 2026.</em>
</p>

---

<details>
<summary><b>Table of Contents</b> (click to expand)</summary>

- [Architecture Overview](#architecture-overview)
- [Engineering Highlights](#engineering-highlights)
- [Key Metrics at a Glance](#key-metrics-at-a-glance)
- [Demos](#demos)
- [Component Deep Dives](#component-deep-dives)
  - [Azure Databricks DLT (Bronze → Silver)](#1-azure-databricks-dlt-bronze--silver)
  - [Azure SQL & JDBC Export](#2-azure-sql--jdbc-export)
  - [Apache Airflow Orchestration](#3-apache-airflow-orchestration)
  - [dbt & the T-SQL Migration](#4-dbt--the-t-sql-migration)
  - [Power BI & Semantic Contract](#5-power-bi--semantic-contract)
  - [Terraform Infrastructure as Code](#6-terraform-infrastructure-as-code)
  - [Unity Catalog & Governance](#7-unity-catalog--governance)
  - [CI/CD Pipeline](#8-cicd-pipeline)
  - [Monitoring & Observability](#9-monitoring--observability)
  - [Data Lineage & OpenLineage](#10-data-lineage--openlineage-marquez)
  - [Testing Strategy](#11-testing-strategy)
- [Design Decisions](#design-decisions)
- [Quick Start](#quick-start)
- [Related Projects](#related-projects)

</details>

---

## Architecture Overview

Two paths share the same dbt models and star schema. The Azure path ran Databricks DLT from Bronze through Silver, exported to Azure SQL, ran dimension export and dbt, and served Power BI from Azure SQL. It was live from June to September 2026 and is now decommissioned. The local path runs in Docker Compose. Spark jobs read the same W3C files into a local Delta lake, export to PostgreSQL, and run the same dbt models in the PostgreSQL dialect. Power BI reads the dbt marts directly from Azure SQL on the Azure path, with no CSV hop. The 18 CSV exports ship alongside as self-serve downloads. OpenLineage emission differs by path and is scoped in section 10.

```mermaid
flowchart LR
    classDef source fill:#3b82f6,color:#fff,stroke:#1e40af
    classDef ingest fill:#10b981,color:#fff,stroke:#047857
    classDef dlt fill:#8b5cf6,color:#fff,stroke:#6d28d9
    classDef sql fill:#f59e0b,color:#fff,stroke:#d97706
    classDef dbtclass fill:#ef4444,color:#fff,stroke:#dc2626
    classDef bi fill:#ec4899,color:#fff,stroke:#db2777
    classDef lineage fill:#7c3aed,color:#fff,stroke:#5b21b6

    source["93 W3C IIS log files<br/>2009-2011"]:::source

    adls["ADLS Gen2<br/>raw-logs container"]:::ingest

    bronze["DLT Bronze (serverless)<br/>w3c_etl_databricks.bronze.bronze_raw_logs<br/>Custom W3C parser UDF • 14/18-field detection<br/>7 @dlt.expect_or_drop quality checks<br/>153,380 rows • 0 dropped<br/>Partitioned by log_date"]:::dlt

    silver["DLT Silver (serverless)<br/>w3c_etl_databricks.silver.silver_enriched_logs<br/>7 MaxMind GeoIP fields (maxminddb pure Python)<br/>3 @dlt.expect_or_drop quality checks<br/>5 computed fields • 31 columns total<br/>153,377 rows • 30+ countries<br/>Bronze CDC: checkpointed readChangeFeed stream"]:::dlt

    jdbc["JDBC Export (notebook_task)<br/>pymssql multi-row INSERT<br/>48 rows/statement • 4-attempt retry"]:::sql

    azsql["Azure SQL (serverless GP_S_Gen5, 1 vCore)<br/>dbo.raw_enriched - 31 columns<br/>Auto-pause 60 min idle"]:::sql

    dims["Airflow: export_dimensions<br/>SCD Type 2 dim_geolocation (Azure path)<br/>MERGE upsert dim_useragent<br/>→ dim_geolocation (1,586 local CSV snapshot rows, current state)<br/>→ dim_useragent (2,041 rows)<br/>Fires Dataset trigger"]:::dbtclass

    dbt["dbt - 16 models • 128 tests<br/>10 staging + 6 marts<br/>Dual-dialect T-SQL / PostgreSQL<br/>Runs on Databricks serverless via<br/>self-bootstrapping notebooks"]:::dbtclass

    csv["18 CSV exports<br/>self-serve download"]:::bi

    powerbi["Power BI<br/>7-page dashboard<br/>Weekly refresh via Power Automate"]:::bi

    marquez["OpenLineage → Marquez<br/>Cross-engine lineage<br/>DAG/task runs · dbt models ·<br/>w3cDataQuality facet"]:::lineage

    source -->|"ABFSS path"| adls
    adls -->|"Auto Loader"| bronze
    bronze -->|"Change Data Feed"| silver
    silver -->|"collect() + pymssql"| jdbc
    jdbc --> azsql
    azsql --> dims
    dims -->|"Dataset trigger"| dbt
    dbt -->|"reads marts via Azure SQL"| powerbi
    dbt -->|"self-serve exports"| csv

    dims -.->|"task events"| marquez
    dbt -.->|"dbt-ol + quality facet"| marquez
```

<details>
<summary><b>Docker Dev Environment</b> - A Docker Compose stack (Spark image `apache/spark:4.0.5-python3`, PostgreSQL 17 in Compose, Airflow base 2.11.2) runs the local path for development and CI testing. 18 services are defined; 16 start by default (`flower` and `airflow-cli` are profile-gated). <a href="#quick-start">→ Quick Start</a></summary>
&nbsp;
The Docker pipeline follows the same Bronze to Silver to warehouse pattern. It uses PySpark jobs (`SparkSubmitOperator`), a local Delta lake, a PostgreSQL warehouse, and the same dbt models in the PostgreSQL dialect. I upload `.log` files to ADLS by hand on the Azure path. No code in this repo does that upload. I use this stack for local runs and CI checks without cloud cost.

```mermaid
flowchart LR
    classDef airflow fill:#017CEE,color:#fff,stroke:#005bb5
    classDef spark fill:#E25A1C,color:#fff,stroke:#b83d0e
    classDef storage fill:#10b981,color:#fff,stroke:#047857
    classDef monitor fill:#F46800,color:#fff,stroke:#d45500
    classDef db fill:#f59e0b,color:#fff,stroke:#d97706
    classDef oneshot fill:#8b5cf6,color:#fff,stroke:#6d28d9
    classDef lineage fill:#7c3aed,color:#fff,stroke:#5b21b6

    subgraph Orchestration["Apache Airflow (CeleryExecutor)"]
        ws("webserver :8080"):::airflow
        sched("scheduler"):::airflow
        wk("worker"):::airflow
    end

    subgraph Compute["Spark Cluster (4.0.5)"]
        sm("spark-master :7077"):::spark
        sw("spark-worker<br/>2C · 4GB"):::spark
    end

    subgraph Data["Data Layer"]
        pg("postgres:17 :5432<br/>metastore + warehouse"):::db
        delta("Delta Lake<br/>bronze/ → silver/"):::storage
        logs("W3C log files"):::storage
        geoip("GeoLite2 .mmdb"):::oneshot
    end

    subgraph Monitoring["Observability Stack"]
        statsd("statsd-exporter"):::monitor
        cadvisor("cadvisor"):::monitor
        prom("prometheus :9090"):::monitor
        graf("grafana :3000"):::monitor
        am("alertmanager :9093"):::monitor
        probe("freshness-probe :8000"):::monitor
    end

    subgraph Lineage["Lineage Stack (separate compose project)"]
        mq("marquez api :5000"):::lineage
        mqw("marquez web :3100"):::lineage
    end

    logs --> sw
    geoip --> sw
    sw -->|"bronze → silver"| delta
    wk -->|"SparkSubmitOperator"| sm
    sm --> sw
    sw -->|"JDBC export"| pg
    wk -->|"dbt run (staging → marts)"| pg

    ws --> sched --> wk
    wk -.->|"OpenLineage events<br/>+ dbt-ol + quality facet"| mq
    mq --> mqw
    wk & ws & sched -.->|"StatsD UDP"| statsd
    cadvisor -.->|"container metrics"| prom
    statsd -.->|"airflow metrics"| prom
    probe -.->|"data freshness"| prom
    prom -.-> graf & am
```
</details>

---

## Engineering Highlights

| Area | Highlight | Why It Matters |
|---|---|---|
| **Serverless DLT** | Databricks compute ran on serverless: no VMs, no clusters, auto-scales to zero when idle. | No cluster tuning. No monthly cost figure is claimed: the earlier $0-100/month estimate is withdrawn as unsupported. |
| **GeoIP Enrichment** | 7 MaxMind fields (country → ISP) from a single consolidated struct UDF using `maxminddb` pure Python - per-row UDF invocations cut 7 → 2 (1 struct + 1 ASN instead of 7 scalar UDFs). The local Spark batch path additionally looks up each distinct IP/UA once and broadcast-joins. | **Serverless DLT can't install compiled C libraries.** Pure Python `maxminddb` side-steps this limitation while a lazy singleton pattern avoids PicklingError in distributed execution. |
| **JDBC Export** | Silver → Azure SQL via pymssql with tracking-table idempotency. | **Databricks serverless only supports JDBC reads, not writes.** Export uses pure-Python `pymssql`. |
| **T-SQL Dual-Dialect dbt** | All 16 models compile against both PostgreSQL (dev/CI) and T-SQL (Azure SQL/prod) via inline `{{ "{%" }} if target.type == 'sqlserver' {{ "%" }}}` branches - no separate `_azure.sql` files. | **One model, two databases.** 18 macros + 2 dispatch overrides abstract PostgreSQL syntax (`::casts`, `EXTRACT`, `SPLIT_PART`, `ILIKE`, `MD5`) behind Jinja wrappers. |
| **128 dbt Data Tests** | Manifest count: 48 `not_null`, 17 `unique`, 21 `accepted_values`, 10 `relationships`, 25 `expression_is_true`, and 7 singular tests (3 in `tests/` root plus 4 in `tests/singular/`). | Data quality gates check referential integrity, negative response times, out-of-range percentages, and dedup key collisions across all 16 models before data reaches Power BI. |
| **Terraform with OIDC** | Platform stack (4 modules: networking, datalake, databricks, warehouse; 31 resource blocks) plus Databricks stack (25 resources, including 6 `databricks_secret` values). OIDC covers GitHub Actions to Azure ARM only. | One `terraform apply` provisions the estate including the GitHub to Azure auth chain. Static credentials remain inside the pipeline: the Databricks secret scope, the pyodbc password in the Azure DAGs, and the Airflow Databricks connection token (`databricks_default`). |
| **3 Grafana Dashboards** | 23 panels across Airflow ETL Overview (7), Container System Metrics (6), and Pipeline Health (10), with 8 Prometheus alert rules, 1 active Azure Monitor metric alert (severity 3), 1 further Azure Monitor alert that is count-gated off in dev, and 3 action groups. | Airflow StatsD feeds Prometheus and Grafana for DAG runs, task durations, and data freshness on the local stack. |
| **SCD Type 2 Geolocation** | Azure path: `dim_geolocation` keeps attribute history via `valid_from`, `valid_to`, and `is_current`; a T-SQL `MERGE ... OUTPUT` expires changed versions and re-inserts new ones, with a filtered unique index. Local path: SCD2 by IP address in PostgreSQL (`IS DISTINCT FROM` over seven attributes). The local CSV snapshot (1,586 rows) has no SCD2 columns: it is a current-state snapshot. | Point-in-time analysis on the Azure path, without losing current-state joins through the `is_current = 1` filter. |
| **Cross-Engine Data Lineage** | Emission is scoped by path: local Airflow listener (with `BashOperator` disabled in Compose), `dbt-ol` on the local dbt DAG only, `emit_quality_facet.py` (`w3cDataQuality`) on the local path, and Azure dataset inlets/outlets with `mssql://` URIs. | Unity Catalog only sees Databricks. OpenLineage carries the Airflow, dbt, and Azure SQL edges into one Marquez graph where those emitters ran. |

---

## Key Metrics at a Glance

| Category | Metric | Value |
|---|---|---|
| **Source** | W3C IIS log files | **93 files** (2009-2011) |
| **Bronze** | Rows ingested (Jun-Sep 2026 receipt) | **153,380** (7 Bronze quality expectations, **0 dropped**) |
| **Silver** | Enriched rows (Jun-Sep 2026 receipt) | **153,377** (31 columns, 7 GeoIP + 5 computed; 3 filtered: invalid country) |
| **DLT** | Quality-gate checks | **10** (7 Bronze + 3 Silver, `@dlt.expect_or_drop`) |
| **GeoIP** | Countries resolved | **30+** across 6 continents |
| **GeoIP** | Known-country coverage | **99.99%** |
| **Export** | Silver → Azure SQL | pymssql multi-row INSERT (48 rows/statement) |
| **Warehouse** | Azure SQL database | GP_S_Gen5 serverless, 1 vCore, auto-pause 60 min |
| **dbt models** | Total | **16** (10 staging + 6 marts) |
| **dbt macros** | T-SQL compatibility | **18** macros + **2** dispatch overrides |
| **dbt data tests** | All models (manifest) | **128** (48 not_null + 17 unique + 21 accepted_values + 10 relationships + 25 expression_is_true + 7 singular) |
| **pytest** | Total / CI command | **875 tests** collected; the CI command `-m "not integration and not dbt_compile"` selects **845** (markers: integration 18, dbt_compile 12, terraform 94, dag_integrity 32; markers overlap the total) |
| **Terraform** | HCL assertions | **9** (3 platform + 6 databricks) + **94** Python tests (`-m terraform`) |
| **CI/CD** | Workflow files | **7** (ci, cd, codeql, dependabot-auto-merge, plus 3 reusable workflows) |
| **CI/CD** | Job stages | **4 CI jobs** (lint, test, dbt-compile, terraform matrix) and CD jobs `deploy-switch`, `terraform-plan`, `terraform-apply`, `rollback` (designed; CD is no longer running) |
| **IaC** | Terraform modules | **4** (networking, datalake, databricks, warehouse) |
| **IaC** | Terraform resource blocks | **56** across 2 stacks (31 platform + 25 databricks, counted with `grep -c '^resource '` on each stack) |
| **Observability** | Grafana dashboards | **3** (23 panels) |
| **Observability** | Alert rules | **8** Prometheus + **1** active Azure Monitor metric alert (severity 3) + **1** count-gated Databricks retry alert (0 active in dev) + **3** action groups |
| **Lineage** | OpenLineage emitters | **4** (provider listener, dbt-ol, custom quality facet, inlets/outlets dataset edges) |
| **Cost** | Budget controls | None in Terraform: no consumption or budget resources exist in either stack |
| **Cost** | Monthly estimate | Not claimed. Databricks serverless scales to zero and Azure SQL auto-pauses after 60 minutes idle; the earlier estimate is withdrawn as unsupported |
| **CSV exports** | Self-serve download | **18 files** (~36 MB) |
| **Power Automate** | Refresh schedule | **Friday 17:30** weekly with success/failure email |

---

## Demos

### Power BI Dashboard - 7-Page Analytics Report

> The final deliverable: 155.6K requests across 88 countries, served to Power BI from the Azure SQL star schema. The 18 CSV exports ship alongside for self-serve use. I built each page around one business question from the Bronze to Silver to dbt star schema pipeline. I built Power BI outside this repo as part of the project. The figures below are dated receipts from June to September 2026. The report is no longer hosted live as of December 2026. The PDF export order differs from the page order below, so I name pages by title only.

![At a Glance](media/summary.png)
*At a Glance: 155.6K requests, 88 countries, human vs bot breakdown, busiest days, top countries*

![What Are People Accessing?](media/file-access.png)
*What Are People Accessing?: file types by volume, content type treemap, server errors, broken pages*

![Where are Visitors Coming From?](media/geo.png)
*Where are Visitors Coming From?: world map, referral sources, countries by unique visitors (US 533, China 159)*

![Who's Hitting the Site?](media/traffic-overview.png)
*Who's Hitting the Site?: 155.6K requests, 62% human / 38% bot, request volume over time*

![Who Are The Visitors?](media/visitors.png)
*Who Are The Visitors?: browser breakdown (IE 49K, Firefox 23K, Googlebot 16K), device types, OS split*

![How Fast is the Server?](media/performance.png)
*How Fast is the Server?: avg 470ms, P95 1149ms, top expensive files, status type speed*

![When is the Site Busiest?](media/temporal.png)
*When is the Site Busiest?: hourly × day heatmap, day-of-week bars, AM vs PM patterns*

### Grafana Monitoring - Pipeline Health & Observability

![Grafana Pipeline Health](media/grafana_health_dashboard.png)
*Pipeline Health dashboard (dated receipt): panels are Data Freshness, Pipeline Status, dbt Test Pass Rate, DAG Run Duration, Duration Percentiles, Task Success Rate, Task Failure Rate, and Row Count for Bronze, Silver, and Azure SQL. There is no JDBC latency panel in the committed dashboard JSON.*

![Grafana Container Metrics](media/grafana_containers.png)
*Container System Metrics - CPU, memory, network I/O per container (cAdvisor → Prometheus)*

![Grafana ETL Overview](media/grafana_etl_overview.png)
*Airflow ETL Overview - DAG run duration, task states, dataset events, scheduling delay*

### Pipeline Run - End-to-End Execution

![Airflow DAG Graph View](media/spark_ingestion_azure_airflow_graph.png)
*Airflow DAG graph - `w3c_spark_ingestion_azure` task dependencies and Dataset trigger flow*

![Databricks Workflow Graph](media/databricks-jobs-graph.png)
*Bronze → Silver → JDBC Export - 3 serverless tasks, ~9 min end-to-end*

![dbt DAG Graph View](media/dbt_marts_azure_airflow_graph.png)
*dbt DAG graph - source freshness, run, test, docs, CSV export with dataset wiring*

### CI/CD Pipeline

![CI Pipeline](media/ci.png)
*Recorded CI run (dated receipt): lint, test, dbt-compile, and terraform (matrix) jobs.*

![CD Pipeline](media/cd.png)
*Recorded CD run (dated receipt): deploy-switch, terraform-plan, and terraform-apply jobs.*

![CD Rollback](media/cd_rollback.png)
*Recorded rollback run (dated receipt): the manual `workflow_dispatch` rollback job exists in the CD workflow and re-applies the previous commit.*

---

## Component Deep Dives

### 1. Azure Databricks DLT (Bronze → Silver)

#### Bronze DLT Pipeline

Auto Loader (`binaryFile` format, `maxFilesPerTrigger=10`, `includeExistingFiles=true`) ingests **93 real W3C IIS log files** from ADLS Gen2 into Bronze. A custom per-file UDF reads the full binary content. It detects the `#Fields:` header to pick the **14-field vs 18-field IIS format**, then parses every non-comment data line with `rsplit()` field-counting so unquoted user-agent strings survive. The local Spark path differs in one case: it skips files with no `#Fields:` header, while the DLT parser defaults those files to the 18-field layout. I upload the `.log` files to ADLS by hand. No code in this repo performs that upload.

```mermaid
flowchart LR
    classDef source fill:#3b82f6,color:#fff,stroke:#1e40af
    classDef dlt fill:#8b5cf6,color:#fff,stroke:#6d28d9
    classDef uc fill:#10b981,color:#fff,stroke:#047857

    adls["ADLS Gen2<br/>raw-logs container<br/>93 W3C IIS files"]:::source
    autoloader["Auto Loader<br/>binaryFile format<br/>maxFilesPerTrigger=10<br/>includeExistingFiles=true<br/>CloudFiles Incremental"]:::dlt
    bronzeuc["Unity Catalog<br/>w3c_etl_databricks.bronze.bronze_raw_logs<br/>19 columns · 153,380 rows<br/>Partitioned by log_date<br/>ChangeDataFeed enabled"]:::uc

    adls -->|"ABFSS path notification"| autoloader
    autoloader -->|"@dlt.table append<br/>7 expect_or_drop checks"| bronzeuc

    style adls stroke-width:2px
    style bronzeuc stroke-width:2px
```

![ADLS Gen2 Data Lake](media/adls.png)
*ADLS Gen2 `raw-logs` container - 93 W3C IIS log files ingested by Auto Loader*

![Azure Portal Overview](media/azure.png)
*Azure portal - resource group with Databricks, ADLS, SQL, and monitoring resources*

**7 Bronze quality expectations** (`@dlt.expect_or_drop`); Silver applies 3 more - **10 gate checks total**:

| Expectation | Expression | Rows Dropped |
|---|---|---|
| `valid_log_date` | `log_date IS NOT NULL` | 0 |
| `valid_status` | `status BETWEEN 100 AND 599` | 0 |
| `valid_client_ip` | `client_ip IS NOT NULL AND client_ip != '-'` | 0 |
| `valid_method` | `method IN (...18 verbs...)` (GET, POST, HEAD, PUT, DELETE, OPTIONS, TRACE, PATCH, CONNECT, PROPFIND, PROPPATCH, MKCOL, COPY, MOVE, LOCK, UNLOCK, REPORT, SEARCH) | 0 |
| `valid_uri_stem` | `uri_stem IS NOT NULL` | 0 |
| `valid_user_agent` | `user_agent IS NOT NULL AND user_agent != '-'` | 0 |
| `valid_bytes` | `(bytes_sent IS NULL OR bytes_sent >= 0) AND (bytes_recv IS NULL OR bytes_recv >= 0)` | 0 |

**Result (dated receipt):** **153,380 Bronze rows**, **0 dropped**: all 7 Bronze quality expectations pass on real IIS data. Rows that fail an expectation are dropped by `@dlt.expect_or_drop` and recorded only in the DLT event log; there is no quarantine table for them.

![Databricks DLT Pipelines](media/dlt-pipelines.png)
*Bronze and Silver DLT pipelines in Databricks - both serverless, both green*

| Attribute | Value |
|---|---|
| Pipeline identifier | Serverless DLT (Advanced) pipeline, identifier redacted |
| Type | Serverless DLT (Advanced) |
| Channel | `PREVIEW` |
| Table | `w3c_etl_databricks.bronze.bronze_raw_logs` |
| Partition | `log_date` |
| Delta properties | ChangeDataFeed, autoOptimize, autoCompact, DeletionVectors |
| Storage | Unity Catalog managed (not external) |

#### Silver DLT Pipeline

Silver reads Bronze through a checkpointed streaming read of the Delta **Change Data Feed** (`spark.readStream.option("readChangeFeed", "true")`). Each DLT update processes only Bronze rows committed since the last checkpoint. I enrich each row with MaxMind GeoIP data and compute 5 derived fields. Silver then applies **3 quality expectations** (`@dlt.expect_or_drop`: non-null country, known traffic type, known page category).

I run GeoIP three ways. The DLT path uses `maxminddb` pure Python. The local Spark path uses `geoip2` (with `maxminddb` for the local extra) and broadcast-joins one lookup per distinct IP or user agent. The notebooks in `pipeline/spark/databricks/01_bronze_ingestion.py`, `02_silver_enrichment.py`, and `03_export_warehouse.py` are standalone alternate implementations. Neither the Terraform workflow nor any DAG wires them in.

**GeoIP Enrichment - Key Decisions (DLT path):**

- **Library (DLT):** the environment dependency in `terraform/databricks/main.tf` is `maxminddb==2.8.*` (pure Python). That pin is DLT-specific; do not read it across to the local path.
- **Library (local):** `pyproject.toml` pins `geoip2==5.4.0` with `maxminddb==3.3.0` for the local extra. The local path does one lookup per distinct IP or user agent and broadcast-joins, plus a pandas user-agent UDF.
- **Performance (DLT):** 1 consolidated struct UDF (6 fields from 1 City DB call) plus 1 scalar UDF (ISP from ASN DB): per-row UDF invocations fall from 7 to 2.
- **Pattern:** Lazy singleton `_ensure_geo_reader()` to avoid PicklingError - `maxminddb.Reader` is not serialisable, so UDFs reference helper *functions* (serialisable by name), not reader *instances*
- **Path:** `/Volumes/w3c_etl_databricks/bronze/w3c_data/`. This path is assumed pre-existing: there is no `databricks_volume` resource in Terraform. A missing `.mmdb` file falls back to `Unknown` on both the DLT and local paths.

**7 GeoIP Fields:**

| Field | Source | Method |
|---|---|---|
| `country` | City DB → `country.names.en` | Consolidated struct UDF |
| `region` | City DB → `subdivisions[0].names.en` | Consolidated struct UDF |
| `city` | City DB → `city.names.en` | Consolidated struct UDF |
| `latitude` | City DB → `location.latitude` | Consolidated struct UDF |
| `longitude` | City DB → `location.longitude` | Consolidated struct UDF |
| `postcode` | City DB → `postal.code` | Consolidated struct UDF |
| `isp` | ASN DB → `autonomous_system_organization` | Separate scalar UDF |

**5 Computed Fields:**

| Field | Logic | Example Values |
|---|---|---|
| `page_category` | URI stem pattern matching | Static Asset / API / Admin / Homepage / Content |
| `referrer_domain` | URL domain extraction | google.com / facebook.com / (direct) |
| `traffic_type` | Referrer domain classification | Direct / Search / Social / Referral |
| `is_crawler` | DLT: UA keyword matching. Local: match against the `crawler_ips` Delta table built from the `robots.txt` scan | bot, spider, crawler, curl, python-requests |
| `size_band` | Response size bucketing | < 1KB / 1-10KB / 10-100KB / 100KB-1MB / > 1MB |

**CDC consumption:** Bronze enables `delta.enableChangeDataFeed = true`. Silver consumes that feed as a checkpointed `readChangeFeed` stream, so each update processes only Bronze changes committed since the last checkpoint. One limit: the GeoIP lookup uses a static snapshot of the full Bronze table taken at pipeline start. The change feed covers the stream side only. The geo snapshot does not change as Bronze rows arrive.

**Result (dated receipt):** **153,377 rows** (3 dropped by `valid_country`: private or reserved IPs with no GeoIP match), **31 columns**, **30+ countries**.

#### Silver range backfill

The scheduled `silver_enrichment` task only appends new `source_file` values. When enrichment logic changes (new GeoIP DB, new UA rules) or a date range needs reprocessing, I run the standalone `silver_backfill` Spark job (`pipeline/spark/jobs/silver_backfill.py`). It re-runs the full Silver UDF chain for an explicit `log_date` range and overwrites only those Silver partitions via Delta `replaceWhere`. All other partitions stay untouched.

Use it to reprocess after GeoIP/UA/`transformations` changes, to recover from a bad Silver write, or to backfill dates whose Bronze data arrived late. I did not wire it into the linear bronze >> silver chain on purpose. Trigger it manually with a dagRun conf:

```bash
spark-submit pipeline/spark/jobs/silver_backfill.py \
  --start-date 2009-10-24 --end-date 2009-10-26 \
  --delta-dir /opt/spark/delta --salt-buckets 16 --target-partitions 32
```

Or via the manual-only `silver_backfill` task in the `w3c_spark_ingestion` DAG:

```bash
airflow dags trigger w3c_spark_ingestion \
  --conf '{"start_date": "2009-10-24", "end_date": "2009-10-26"}'
```

Re-running the same range is idempotent: `replaceWhere` swaps exactly those `log_date` partitions, so repeated runs converge to the same row count.

| Knob | Default | Effect |
|---|---|---|
| `--salt-buckets` | 16 | `floor(rand() * N)` salt values spreading hot `log_date`s |
| `--target-partitions` | 32 | Repartition count over `(log_date, salt)` before enrichment |
| `--broadcast-threshold-mb` | 32 | `autoBroadcastJoinThreshold` so the tiny crawler-IP DF uses `BroadcastHashJoin` |
| `--repartition-cols` | `log_date,salt` | Columns for the salted repartition |
| `--dry-run` | off | Compute skew stats without writing Silver |

Metric interpretation: `run()` returns `partitions_before_ratio` (max/min rows per `log_date` - high means skewed input) and `partitions_after_ratio` (max/min rows per salt bucket - near 1.0 means the salt spread the load). `broadcast_used` confirms the crawler-IP join avoided a shuffle. Crawler detection reuses the Bronze `robots.txt` scan. I preserve the `source_file` / `log_date` lineage columns.

---

### 2. Azure SQL & JDBC Export

The JDBC export carries Databricks Silver into Azure SQL. This stage carries the most performance risk because **Databricks serverless (Spark Connect) only supports JDBC reads, not writes**. Spark's `df.write.jdbc` is unavailable.

**Why pymssql:**
- Pure Python driver - no JVM libraries or Maven coordinates
- Works as a job environment dependency on serverless
- A multi-row `INSERT ... VALUES` (48 rows per statement at 31 columns, under SQL Server's 2100-parameter cap)

On a re-run the export leg has an idempotent, effectively-once effect at the row level: `export_files_atomically` commits each source file's data rows and its `dbo.raw_enriched_loaded` tracking row in one transaction, after filter-before-collect has removed already-loaded files. The local COPY export (`export_warehouse.py`) does the same per file. The dbt leg is separate: `fact_webrequest` merges on its 12-component MD5 `raw_log_id` unique key with intra-batch `ROW_NUMBER` dedup, but only inside a 3-day lookback watermark (`fact_webrequest_lookback_days`); a re-upload older than that window needs a full refresh. That lookback is the boundary of the claim.

**Export notes:**

- `.cache()` is unsupported on serverless (`[NOT_SUPPORTED_WITH_SERVERLESS]`), so the export uses `collect()` then `len(rows)` with no redundant `.count()` scan.
- Filter `~col("source_file").isin(loaded_files)` runs **before** `collect()` so reruns with no new files collect ~0 rows instead of the full 153,377-row June to September 2026 Silver receipt.
- Rows feed to `pymssql` via `tuple(row)`, avoiding `row.asDict()` dict construction, then flatten into one multi-row bind tuple per statement.

**Architecture:**
1. Connect to Azure SQL with a 4-attempt retry (15 x 2^n seconds plus jitter), applied only to connection failures reported as unavailable or timeout. The insert path itself has no retry.
2. Ensure `dbo.raw_enriched` (31-column DDL) and `dbo.raw_enriched_loaded` (tracking table) exist via `IF OBJECT_ID(...) IS NULL`
3. Read Silver → select 31 export columns → cast `is_crawler` string → BIT
4. Query tracking table for already-loaded `source_file` values
5. **Filter in Spark BEFORE `collect()`** - critical for incremental idempotency
6. Batch INSERT via a multi-row `INSERT ... VALUES` (48 rows/statement; 1500-parameter budget)
7. Update tracking table with new source files

![Azure SQL Schema](media/azure-sql-schema.png)
*31-column `dbo.raw_enriched` table schema in Azure SQL*

**31 Export Columns:**
- **25 warehouse core:** `log_date`, `log_time`, `server_ip`, `method`, `uri_stem`, `uri_query`, `client_ip`, `user_agent`, `cookie`, `referrer`, `status`, `sub_status`, `win32_status`, `bytes_sent`, `bytes_recv`, `server_port`, `username`, `time_taken`, `source_file`, `postcode`, `page_category`, `referrer_domain`, `traffic_type`, `is_crawler`, `size_band`
- **6 GeoIP:** `country`, `region`, `city`, `latitude`, `longitude`, `isp`

**Dimension Export (Airflow PythonOperator):**

After the JDBC export, Airflow's `export_dimensions` task builds the dimensional tables. I run it as a PythonOperator. It is not a dbt model. The Azure path (`pyodbc`) builds `dim_geolocation` as SCD Type 2 and merges `dim_useragent` by MD5 hash in batches of 250. The local path also keeps SCD Type 2 for `dim_geolocation`, keyed by IP address, and uses `ON CONFLICT (ua_hash) DO NOTHING` for `dim_useragent`:

| Table | Natural Key | SCD Type | Rows | Sentinel |
|---|---|---|---|---|
| `dim_geolocation` (Azure) | `geo_hash` - SHA2_256 of `country\|region\|city\|latitude\|longitude` (`DECIMAL(18,10)`); only `MAX(isp)` is tracked outside the hash | **Type 2** - `valid_from` / `valid_to` / `is_current` | 1,586 current rows in the local CSV snapshot (no SCD2 columns there); history rows exist on the Azure path only | `-1`: Unknown |
| `dim_useragent` (Azure) | `ua_hash` - MD5 of the raw user agent, merged in batches of 250 | Type 1 (in-place upsert) | **2,041** | `-1`: Unknown |

**SCD Type 2 on `dim_geolocation`:** a T-SQL `MERGE` matches source aggregates against **current rows only** (`ON target.geo_hash = source.geo_hash AND target.is_current = 1`). When the tracked attribute drifts (`MAX(isp)` - location fields are already baked into the hash), the MERGE expires the old version (`valid_to = SYSUTCDATETIME()`, `is_current = 0`). It re-inserts a fresh current version from the `$action OUTPUT` log. One MERGE cannot expire and insert in the same branch. A filtered unique index (`... ON (geo_hash) WHERE is_current = 1`) allows one current version per hash and unlimited history. I migrated existing SCD1 deployments in place with a `COL_LENGTH` guard: I drop the old unique constraint and add validity columns. `fact_webrequest` joins with `AND g.is_current = 1` so historical rows do not fan out the fact grain.

On the Azure path the geo hash is computed in SQL via `HASHBYTES('SHA2_256', ...)` inside the MERGE subquery. I compute the user-agent hash in Python with MD5 before the batched merge. Sentinels use `SET IDENTITY_INSERT ON/OFF` for FK integrity.

On the local path, `export_dimensions.py` expires and re-inserts changed geolocation rows by IP address. `GEO_SCD2_EXPIRE_SQL` and `GEO_SCD2_INSERT_SQL` compare seven attributes with `IS DISTINCT FROM` (including postcode). The job reads the source from the Silver Delta table via delta-rs. A missing Silver path is fatal. The job retries three times. The local `dim_useragent` load uses `ON CONFLICT (ua_hash) DO NOTHING`. The local warehouse export (`export_warehouse.py`) uses `psycopg2` COPY in 1,000-row pages. It commits each file together with its tracking row atomically, and runs under Airflow `retries=2`.

![Azure SQL - Table Row Counts](media/azure-sql-row-counts.png)
*Azure SQL table row counts (dated receipt, counts only): `raw_enriched` with 153,377 rows (June to September 2026 receipt) alongside dimension tables (geolocation: 1,586, useragent: 2,041).*

---

### 3. Apache Airflow Orchestration

Airflow runs orchestration for both paths: 4 DAGs across the local Docker path and the Azure path. The Azure path was live from June to September 2026 and is now decommissioned. DAG files hold orchestration only. Spark jobs, plugins, and Databricks notebooks do the processing.

**DAG Architecture:**

| DAG | Schedule | Tasks | Operators | Triggers |
|---|---|---|---|---|
| `w3c_spark_ingestion` (local) | Sat 06:00 UTC (`0 6 * * 6`) | 5 | `SparkSubmitOperator` (bronze, silver, export, conf-gated `silver_backfill`) + `PythonOperator` (`export_dimensions`) | Cron; `silver_backfill` is manual-only and is skipped unless `dag_run.conf` carries start and end dates |
| `w3c_spark_ingestion_azure` | Fri 17:00 UTC (`0 17 * * 5`) | 3 | `DatabricksRunNowOperator` (1) + `PythonOperator` (2: `export_dimensions`, `create_indexes`) | Cron. `create_indexes` emits the Dataset programmatically only on success; if Azure credentials are absent it skips gracefully and emits no Dataset |
| `w3c_dbt_marts` | Dataset-triggered | 6 | `BashOperator` (6) | `Dataset("postgres://...")` |
| `w3c_dbt_marts_azure` | Dataset-triggered | 6 | `DatabricksSubmitRunOperator` (4) + `PythonOperator` (2) | `Dataset("mssql://...")` |

**Dataset-Driven Decoupling (Azure):**

```mermaid
flowchart LR
    classDef dag fill:#017CEE,color:#fff,stroke:#005bb5
    classDef dataset fill:#f59e0b,color:#fff,stroke:#d97706

    ingestion["w3c_spark_ingestion_azure<br/>Friday 17:00 UTC"]:::dag
    dataset["Dataset<br/>mssql://azure-sql/dbo/<br/>raw_enriched_loaded"]:::dataset
    marts["w3c_dbt_marts_azure<br/>Dataset-triggered"]:::dag

    ingestion -->|"outlet (create_indexes task)"| dataset
    dataset -->|"inlet (schedule=[...])"| marts

    style dataset stroke-width:2px,stroke-dasharray: 5 5
```

I kept the two DAGs decoupled on purpose: no DAG-to-DAG imports, no `ExternalTaskSensor`, no hard-coded DAG IDs. With Dataset triggers I can build, test, and monitor ingestion and transformation separately.

**OpenLineage emission differs by path.** Locally, the Airflow OpenLineage listener emits from the Compose stack (with `BashOperator` disabled in `AIRFLOW__OPENLINEAGE__DISABLED_FOR_OPERATORS`). `dbt-ol` runs only in the local `w3c_dbt_marts` DAG. On the Azure path, dataset edges come from task `inlets`/`outlets` with `mssql://` URIs (`raw_enriched` to `dbt_staging` to `dbt_marts`). The provider converts them into dataset-level lineage. Section 10 lists the emitters precisely.

![Airflow Gantt Chart](media/spark_ingestion_azure_airflow_gantt.png)
*Gantt view: `w3c_spark_ingestion_azure` - Bronze, Silver, and JDBC Export task durations*

![Airflow Dashboard](media/airflow_dashboard.png)
*Airflow UI - DAG runs, task states, and scheduling history*

**4 Operator Types Used:**

| Operator | Purpose | Used In |
|---|---|---|
| `DatabricksRunNowOperator` | Triggers `w3c-etl-workflow` (Bronze → Silver → JDBC) as a single atomic run | `spark_ingestion_azure` |
| `DatabricksSubmitRunOperator` | Submits dbt notebooks to serverless compute (source freshness, run, test, docs) | `dbt_marts_azure` |
| `PythonOperator` | Dimension export (`pyodbc` + `MERGE` on Azure; `psycopg2` SCD2 locally), index creation, CSV export, dbt docs sync | Both |
| `SparkSubmitOperator` | Bronze/Silver/Export PySpark jobs against local Spark cluster (Docker dev) | `spark_ingestion` (Docker) |

---

### 4. dbt & the T-SQL Migration

dbt owns the SQL transformations in `dbt_staging` and `dbt_marts`: 16 models across 3 schemas, with 128 data tests in the manifest (48 `not_null`, 17 `unique`, 21 `accepted_values`, 10 `relationships`, 25 `expression_is_true`, 7 singular). The two external dimensions are not dbt models. Both paths keep history for geolocation. The Azure path uses a T-SQL `MERGE` with `$action` OUTPUT in Airflow `export_dimensions`. The local path uses SCD2-by-IP upserts in PostgreSQL. On the Azure path dbt ran as plain dbt in Databricks notebooks bootstrapped by `dbt_common.py`. `dbt-ol` ran only in the local DAG.

**Schema Isolation:**

| Schema | Purpose | Managed By | Number of Tables |
|---|---|---|---|
| `dbo` (Azure) / `public` (PostgreSQL) | Raw ingestion + enrichment dimensions | Airflow + JDBC Export | 4 |
| `dbt_staging` | Core warehouse star schema | dbt | 10 |
| `dbt_marts` | Pre-aggregated BI analytics | dbt | 6 |

**The Dual-Dialect Strategy:**

Every model file uses inline `{{ "{%" }} if target.type == 'sqlserver' {{ "%" }}}...{{ "{%" }} else {{ "%" }}}...{{ "{%" }} endif {{ "%" }}}` branches. I kept separate `_azure.sql` files out on purpose. dbt would parse both as independent models.

{% raw %}
```sql
-- Real example from a dbt model (simplified):
SELECT
    {% if target.type == 'sqlserver' %}
        CAST(field AS BIGINT) AS metric
    {% else %}
        field::BIGINT AS metric
    {% endif %}
FROM {{ source('w3c', 'raw_enriched') }}
```
{% endraw %}

**18 T-SQL Compatibility Macros + 2 Dispatch Overrides:**

| Macro | PostgreSQL Pattern | T-SQL Replacement |
|---|---|---|
| `tsql_cast` | `field::type` | `CAST(field AS type)` |
| `tsql_datepart` | `EXTRACT(YEAR FROM field)` | `DATEPART(year, field)` |
| `tsql_month_name` | `TO_CHAR(field, 'FMMonth')` | `DATENAME(month, field)` |
| `tsql_split_part` | `SPLIT_PART(field, delim, n)` | `CHARINDEX`/`SUBSTRING` expression |
| `tsql_case_insensitive_like` | `field ~* 'pattern'` | `field LIKE 'pattern' COLLATE SQL_Latin1_General_CP1_CI_AS` |
| `tsql_hash_md5` | `MD5(CONCAT(...))` | `CONVERT(VARCHAR(32), HASHBYTES('MD5', CONCAT(...)), 2)` |
| `tsql_generate_series` | `generate_series(0, 23)` | `GENERATE_SERIES(0, 23)` |
| `tsql_percentile_cont` | `PERCENTILE_CONT(...) OVER (...)` | Same syntax (used in separate DISTINCT CTE) |
| `tsql_extract_domain` | `REGEXP_REPLACE(url, pattern)` | Nested `CHARINDEX`/`SUBSTRING` |
| `tsql_true_val` / `tsql_false_val` | `TRUE` / `FALSE` | `1` / `0` |

**Dispatch overrides:** `sqlserver__test_expression_is_true` and `sqlserver__collect_freshness` implement `dbt_utils` functionality for T-SQL. The macro file `macros/t_sql_compat.sql` defines 18 compatibility macros plus these 2 dispatch overrides (20 macro definitions in total, counted from the file). One known limit: `tsql_split_part` implements parts 1 and 2 only on SQL Server. Parts 3 and above return an empty string.

**Model Lineage:**

```
raw_enriched (source)
  ├── dim_date (93 rows in the committed CSV, 22 UK holidays)
  ├── dim_time (1,440 rows, full day in minutes)
  ├── dim_page (13,728 rows in the committed CSV, file_extension classification)
  ├── dim_status (26 rows in the committed CSV, severity labelling)
  ├── dim_method (4 rows in the committed CSV, safe/unsafe classification)
  ├── dim_referrer (2,334 rows in the committed CSV, traffic source classification)
  ├── dim_visit_buckets (6 visit frequency buckets)
  ├── dim_visitortype (3 types: Human / Crawler / Unknown)
  ├── crawler_ips (1,140 rows in the committed CSV, crawler IP tracking table)
  └── fact_webrequest (INCREMENTAL, 12-component MD5 dedup key; watermark lookback of 3 days via var `fact_webrequest_lookback_days`, full refresh needed beyond that; ROW_NUMBER intra-batch dedup)
        ├── mart_page_performance (1 row/page_sk, P95 latency)
        ├── mart_daily_aggregates (1 row/date, 15+ KPIs)
        ├── mart_crawler_analysis (1 row/date, crawler-only metrics)
        ├── mart_timeofday_analysis (1 row/date×hour, hourly breakdown)
        ├── mart_browser_analysis (browser market share over time)
        └── mart_country_browser_share (top browser per country per day)
```

![dbt DAG Execution Gantt](media/dbt_marts_azure_airflow_gantt.png)
*dbt DAG execution Gantt - source freshness, run, test, and docs generation on Databricks serverless*

![Star Schema Dimensions](media/star-schema-dimensions.png)
*SQL output rows from the dimension tables (this image shows query results, not lineage). The lineage graph is the next image (`dbt_lineage_graph.png`).*

![dbt Full Lineage Graph](media/dbt_lineage_graph.png)
*dbt full lineage graph - source freshness → staging → marts → tests across PostgreSQL and Azure SQL targets*

**Star Schema Entity-Relationship Diagram:**

The fact table sits at the centre with 10 surrounding dimension tables. Eight are managed by dbt. Airflow's dimension export maintains the other two (`dim_geolocation`, `dim_useragent`). The diagram below shows the surrogate key relationships between each dimension and `fact_webrequest`.

```mermaid
erDiagram
    fact_webrequest {
        string raw_log_id PK
        int date_sk FK
        int time_sk FK
        int page_sk FK
        int method_sk FK
        int status_sk FK
        int referrer_sk FK
        int geolocation_sk FK
        int user_agent_sk FK
        int visitor_sk FK
        int visit_bucket_sk FK
        bigint bytes_sent
        bigint bytes_received
        int response_time_ms
        int request_count
        boolean is_404
        boolean is_crawler
        string size_band
        string page_category
        string referrer_domain
        string traffic_type
        int request_hour
    }

    dim_date {
        int date_sk PK
        date date UK
        int year
        int month
        string month_name
        int day_number
        string day_name
        int day_of_week
        int quarter
        string is_weekend
        string holiday_flag
    }

    dim_time {
        int time_sk PK
        int hour
        int minute
        string am_pm
        string time_band
        int shift_id
    }

    dim_page {
        int page_sk PK
        string page_path UK
        string query_string
        string directory
        string file_extension
        string page_category
    }

    dim_method {
        int method_sk PK
        string http_method UK
        string description
        string is_safe
    }

    dim_status {
        int status_sk PK
        int status_code
        int sub_status
        int win32_status
        string status_category
        string status_label
        string severity
    }

    dim_referrer {
        int referrer_sk PK
        string referrer_url UK
        string referrer_domain
        string traffic_source
    }

    dim_visitortype {
        int visitor_sk PK
        string crawler_flag
        string visitor_type
    }

    dim_visit_buckets {
        int visit_bucket_sk PK
        string visit_bucket UK
        int visit_bucket_order
        int user_count
    }

    dim_geolocation {
        int geolocation_sk PK
        string geo_hash
        string country
        string region
        string city
        float latitude
        float longitude
        string isp
        datetime valid_from "SCD2"
        datetime valid_to "SCD2"
        bool is_current "SCD2"
    }

    dim_useragent {
        int user_agent_sk PK
        string ua_hash UK
        string user_agent
        string browser_name
        string browser_version
        string operating_system
        string device_type
    }

    dim_date ||--o{ fact_webrequest : "date_sk"
    dim_time ||--o{ fact_webrequest : "time_sk"
    dim_page ||--o{ fact_webrequest : "page_sk"
    dim_method ||--o{ fact_webrequest : "method_sk"
    dim_status ||--o{ fact_webrequest : "status_sk"
    dim_referrer ||--o{ fact_webrequest : "referrer_sk"
    dim_visitortype ||--o{ fact_webrequest : "visitor_sk"
    dim_visit_buckets ||--o{ fact_webrequest : "visit_bucket_sk"
    dim_geolocation |o--o{ fact_webrequest : "geolocation_sk"
    dim_useragent |o--o{ fact_webrequest : "user_agent_sk"
```

> **Legend:** `||--o{` = one-to-many (INNER JOIN). `|o--o{` = zero-or-one-to-many (LEFT JOIN - geolocation and useragent may be Unknown/-1). PK = primary key. UK = unique key. FK = foreign key.

**Fact Table Dedup - 12-Component MD5 Key:**

The `fact_webrequest` incremental model deduplicates with a 12-component MD5 hash. I coalesce nullable text components to a `~NULL~` sentinel before hashing, so NULL and empty string hash differently on both dialects. The incremental filter uses a watermark with a 3-day lookback (`fact_webrequest_lookback_days`). A file re-uploaded older than that window needs a full refresh.

```sql
raw_log_id = MD5(CONCAT(source_file, '|', COALESCE(log_time, '~NULL~'), '|',
    COALESCE(client_ip, '~NULL~'), '|', COALESCE(user_agent, '~NULL~'), '|',
    COALESCE(referrer, '~NULL~'), '|', uri_stem, '|', uri_query, '|',
    method, '|', status, '|', sub_status, '|', win32_status, '|', time_taken))
```

| Category | Count | Description |
|---|---|---|
| Byte-identical duplicates | 202 | Exact row clones |
| Byte-similar (bytes differ only) | 11 | Same key, different payload - tiebreaker keeps max `time_taken` |
| **Total duplicates removed** | **213** | 155,570 raw → 155,357 unique fact rows |

A singular test (`fact_webrequest_dedup_safety.sql`) checks that no hash bucket holds more than one distinct value for any of the 3 disambiguating fields. The dedup counts in the table above come from the dated Azure run (June to September 2026). The committed local fact CSV has 153,170 rows. That is the reproducible local figure.

---

### 5. Power BI & Semantic Contract

_The semantic contract defines what data leaves dbt and enters Power BI: columns, types, and measures below._ I built Power BI outside this repo as part of the project. It connected directly (DirectQuery) to the dbt star schema in Azure SQL (`dbt_staging`, `dbt_marts`, and the `public` dimension tables), with no file hops. The 18 CSV exports are a side artefact for offline use. They are not the BI feed. The report is no longer hosted live as of December 2026. This section describes the artefact as designed. The figures are dated receipts from June to September 2026 (155.6K requests, 88 countries).

**7-Page Dashboard** (pages named by title; the PDF export order differs, so there is no page numbering tied to the PDF):

| Title | Key Visuals |
|---|---|---|
| At a Glance | 155.6K requests, 88 countries, human vs bot donut (62%/38%), busiest days bar, top 10 countries, 4 insight cards |
| What Are People Accessing? | 3.6K unique pages, file types by volume & data served, content type treemap (Image 68K, Dynamic Page 60K), server errors (404: 15,111), broken pages |
| Where are Visitors Coming From? | Azure Maps world choropleth, top referral sources, countries by unique visitors (US 533, China 159), most active cities |
| Who's Hitting the Site? | 155.6K requests, 62% human vs 38% crawler, request volume by year (2009-2011), human vs bot traffic shift over time |
| Who Are The Visitors? | 4.0K unique IPs, browser breakdown (IE 49K, Firefox 23K), device types (Desktop 59K, Bot 12K), OS split, visit frequency, top 10 IPs |
| How Fast is the Server? | Avg 470ms, P95 1,149ms, 6.5% over 1s, top 5 expensive files, response speed by content type (12 months), response size distribution |
| When is the Site Busiest? | 9.4K peak hour, 77.7% weekday traffic, hour × day-of-week heatmap, day-of-week bar (Monday 33K), AM vs PM patterns |

**Key DAX Measures (defined in Power BI):**

| Measure | Formula Logic | Purpose |
|---|---|---|
| Total Requests | `COUNTROWS(fact_webrequest)` | Overall traffic volume |
| Unique Visitors | `DISTINCTCOUNT(fact_webrequest[client_ip])` | Audience reach |
| Avg Response Time | `AVERAGE(fact_webrequest[time_taken])` | Performance baseline |
| P95 Response Time | `PERCENTILEX.INC(fact_webrequest, fact_webrequest[time_taken], 0.95)` | Tail latency |
| Total Bandwidth (MB) | `SUM(fact_webrequest[bytes_sent]) / 1048576` | Data transfer volume |
| Crawler Traffic % | `DIVIDE(COUNTROWS(FILTER(fact_webrequest, fact_webrequest[is_crawler] = TRUE())), COUNTROWS(fact_webrequest))` | Bot traffic ratio |
| Peak Hour | `CALCULATE(MAX('Time'[hour]), TOPN(1, VALUES('Time'[hour]), COUNTROWS(fact_webrequest), DESC))` | Peak traffic hour |

**18 CSV Files (~36 MB total)** - ship to ADLS for self-serve download and auditing; Power BI doesn't read them:

| Directory | Files | Description |
|---|---|---|
| `dbt_staging/` | 10 | `dim_date`, `dim_time`, `dim_page`, `dim_status`, `dim_method`, `dim_referrer`, `dim_visit_buckets`, `dim_visitortype`, `crawler_ips`, `fact_webrequest` |
| `dbt_marts/` | 6 | `mart_page_performance`, `mart_daily_aggregates`, `mart_crawler_analysis`, `mart_timeofday_analysis`, `mart_browser_analysis`, `mart_country_browser_share` |
| `public/` | 2 | `dim_geolocation` (1,586 rows in the local CSV snapshot, current state with no SCD2 columns; history exists on the Azure path only), `dim_useragent` (2,041 rows) |

**Refresh Schedule:**

| Step | Schedule | Mechanism |
|---|---|---|
| Pipeline run | Friday 17:00 UTC | Airflow triggers Databricks Workflow |
| CSV export | After dbt completes | `export_csv_azure.py` writes 18 files to ADLS |
| Power BI refresh | Friday 17:30 UTC | Power Automate cloud flow with success/failure email notification |

I left 30 minutes between pipeline start at 17:00 and refresh at 17:30. The full run took about 15 minutes in the dated receipts, so the buffer gave margin.

![Power Automate - Scheduled Power BI Refresh](media/power-automate.png)
*Power Automate cloud flow (built outside this repo, as designed) that triggered the weekly Power BI dataset refresh every Friday at 17:30 UTC, with success or failure email notification. Dated receipt, June to September 2026.*

**Why weekly?** The source is historical (2009-2011) with no new data arriving. I chose a weekly re-run because it validates the pipeline end to end and detects drift in upstream dependencies (maxminddb, dbt, Airflow, Azure SQL). It kept Power BI fresh for the portfolio audience without unnecessary compute costs. That hosting ended when the Azure estate came down in 2026.

---

### 6. Terraform Infrastructure as Code

I manage the Azure estate as code in **2 Terraform stacks** with a shared Azure Blob Storage backend (`tfstatew3cetl`).

**`terraform/platform` - Core Azure Infrastructure** (4 modules):

| Module | Resources |
|---|---|
| **networking** | Resource Group, VNet (10.0.0.0/16), 2 subnets (Databricks-delegated + SQL), 2 NSGs with security rules |
| **datalake** | ADLS Gen2 Storage Account (Standard LRS, hierarchical namespace), 4 containers (raw-logs, bronze, silver, gold), RBAC assignments, lifecycle policy (Cool after 30 days, Archive after 180 days), and network rules that deny by default with access limited to the Databricks subnet |
| **databricks** | Premium Databricks workspace, access connector (SystemAssigned MI), RBAC, 60s propagation wait |
| **warehouse** | Azure SQL Server (v12.0), serverless database (GP_S_Gen5_1, auto-pause 60 min), firewall rules. No `prevent_destroy` lifecycle guard exists in either stack |

**`terraform/databricks` - Databricks Resources** (25 resources, counted from the stack):

| Category | Resources |
|---|---|
| **DLT Pipelines** | Bronze pipeline, Silver pipeline |
| **Workflows** | `w3c-etl-workflow` (3 serverless tasks). It has no schedule in `terraform/databricks/main.tf`: the schedule was removed deliberately, and the Airflow DAG `w3c_spark_ingestion_azure` (Friday 17:00 UTC) is the single scheduler |
| **Unity Catalog** | 3 schemas (bronze, silver, gold), 1 storage credential, 1 external location, grants |
| **Secrets** | 1 secret scope, 6 secrets (`sql_server`, `sql_database`, `sql_username`, `sql_password`, `storage_key`, `storage_account`) |
| **Workspace** | 7 notebooks, 2 workspace files (dbt_common.py + dbt project ZIP) |

**Network Topology:**

```
VNet: 10.0.0.0/16 (westus3)
├── snet-databricks: 10.0.1.0/24 → Delegated to Databricks
│   └── NSG: nsg-databricks (5 rules: SSH/HTTPS from AzureCloud, VNet-in, Azure-out, deny Internet)
└── snet-sql: 10.0.2.0/24
    └── NSG: nsg-sql (4 rules: Databricks subnet TCP 1433, VNet-in, Azure-out, deny Internet)
```

**OIDC Workload Identity Federation:**

GitHub Actions to Azure ARM authentication uses OIDC. Static credentials remain elsewhere in the pipeline (the Databricks secret scope above, the pyodbc password read as `$AZURE_SQL_PASS` in the Azure DAGs, and the Airflow Databricks connection token `databricks_default`). The OIDC chain is count-gated by `github_oidc_enabled` (default `true`, environment `azure-dev`):

```mermaid
sequenceDiagram
    participant GH as GitHub Actions Runner
    participant OIDC as token.actions.githubusercontent.com
    participant AAD as Azure AD
    participant SP as Service Principal<br/>(w3c-etl-sp)
    participant ARM as Azure ARM API

    GH->>OIDC: Request OIDC JWT<br/>(subject: repo:AhmedIkram05/w3c-etl-pipeline:environment:azure-dev)
    OIDC-->>GH: Signed JWT
    GH->>AAD: Exchange JWT for access token<br/>(via Federated Identity Credential)
    AAD-->>GH: Azure AD access token<br/>(Contributor on rg-w3c-etl)
    GH->>ARM: terraform apply<br/>(with OIDC token)
    ARM-->>GH: Resource deployment
```

Terraform manages the OIDC chain (Azure AD app, service principal, federated credential, role assignment) in `github_oidc.tf`. I upload `.log` files to ADLS by hand. No code in this repo uploads them, so that step sits outside Terraform and outside the DAGs.

![Databricks Workflow Timeline](media/databricks-jobs-timeline.png)
*Workflow execution timeline - Bronze → Silver → JDBC Export with task-level durations*

**Cost Controls:**

| Control | Behaviour |
|---|---|
| Azure SQL serverless | Auto-pauses after 60 min idle |
| Databricks | Serverless DLT auto-scales to zero; no idle VM costs |

There are no consumption or budget resources in either Terraform stack. No monthly estimate is claimed; the earlier estimate is withdrawn as unsupported.

**Terraform Validation (CI):**

| Check | Tool | Runs on Every Push |
|---|---|---|
| HCL formatting | `terraform fmt --check` | ✅ |
| Module resolution | `terraform init -backend=false` | ✅ |
| Config validation | `terraform validate` | ✅ |
| HCL assertions | `terraform test` (9 assertions) | ✅ |
| Python tests | `pytest -m terraform` (94 tests) | ✅ |

No screenshot of `terraform test` output was captured for this file. The platform stack carries 3 assertions and the databricks stack 6, for 9 in total. Run `terraform test` in each stack to reproduce them.

---

### 7. Unity Catalog & Governance

I manage all Databricks data assets through **Unity Catalog** (`w3c_etl_databricks` metastore) for governance, cross-pipeline lineage, and volume-based file access. Pipeline code uses no raw DBFS paths.

**Catalog Structure:**

| Schema | Purpose | Tables / Assets |
|---|---|---|
| `bronze` | Raw W3C ingested data | `bronze_raw_logs` (19 columns, 153,380 rows, partitioned by `log_date`) |
| `silver` | Enriched data, CDC-consumed from Bronze | `silver_enriched_logs` (31 columns, 153,377 rows) |
| `gold` | Reserved for future aggregate views | Currently empty - available for curated analytics datasets |

![Unity Catalog Structure](media/unity_catalog.png)
*Unity Catalog: bronze, silver, gold schemas with storage credential and external location*

**Key Unity Catalog Resources (managed by the `terraform/databricks` stack):**

| Resource | Name | Purpose |
|---|---|---|
| Storage credential | `w3c-storage-credential` | Azure Managed Identity → ADLS Gen2 authentication for external locations |
| External location | `raw-logs` | ABFSS path `abfss://raw-logs@<storage-account>.dfs.core.windows.net/` - read-only access for Auto Loader |
| Volume | `w3c_data` path assumed pre-existing | GeoIP `.mmdb` files are read from `/Volumes/w3c_etl_databricks/bronze/w3c_data/`. There is no `databricks_volume` resource in Terraform; the volume must exist before the DLT job runs. It is the only path accessible by serverless DLT executors for non-tabular data |
| Grants | `USE_SCHEMA` + `SELECT` | Granular permissions per schema, ensuring Silver can read Bronze but not vice versa |

**Why Unity Catalog over DBFS paths:**

| Requirement | DBFS Approach | Unity Catalog Approach |
|---|---|---|
| Cross-pipeline table reads | Hard-coded `dbfs:/user/hive/...` paths | `spark.table('w3c_etl_databricks.bronze.bronze_raw_logs')` - self-documenting, no path guessing |
| GeoIP file access | `/dbfs/Volumes/...` - fails on serverless executors | `/Volumes/w3c_etl_databricks/bronze/w3c_data/` - supported FUSE mount path |
| Permission granularity | Workspace-level ACLs | Table-level grants (`GRANT SELECT ON bronze_raw_logs TO ...`) |
| Data lineage | Manual | Built-in column-level lineage tracking via System Tables |
| Terraform integration | Outside Terraform scope | `databricks_grants`, `databricks_schema`, `databricks_external_location` - full lifecycle via HCL |

---

### 8. CI/CD Pipeline

**7 workflow files**: `ci.yml`, `cd.yml`, `codeql.yml`, `dependabot-auto-merge.yml`, and 3 reusable workflows (`_reusable-lint.yml`, `_reusable-test.yml`, `_reusable-terraform.yml`). CI runs 4 jobs on every push. CD no longer runs (checked December 2026). I describe the CD jobs below as designed.

**CI - Every Push (4 parallel jobs, zero cloud credentials):**

```mermaid
flowchart TD
    ci["Push to any branch or PR to main"] --> lint["lint (reusable)<br/>ruff, mypy, bandit, SQLFluff"]
    ci --> test["test (reusable)<br/>845 pytest (CI command) + coverage + Codecov"]
    ci --> dbtc["dbt-compile (inline)<br/>PostgreSQL 17 + T-SQL compile<br/>+ 12 output validators"]
    ci --> tf["terraform (reusable, matrix)<br/>platform + databricks: fmt, init, validate, test"]
```

| Job | What It Validates |
|---|---|
| **lint** | `_reusable-lint`: `ruff check`, `ruff format --check`, `uv lock --check`, mypy in 4 scopes (`tests/`, `pipeline/spark/databricks/`, `pipeline/spark/jobs/`, `pipeline/dags/`), bandit, and SQLFluff on the dbt models |
| **test** | `_reusable-test`: the CI command `-m "not integration and not dbt_compile"` selects 845 of 875 collected tests. Coverage is collected for `pipeline/spark/jobs`, `pipeline/plugins`, and `pipeline/dags`, then uploaded to Codecov with `fail_ci_if_error: false`. There is no coverage gate. The reusable test job uses a PostgreSQL 16 service container |
| **dbt-compile** | `ci.yml` compiles dbt against PostgreSQL 17 and SQL Server 2022 side by side, plus 12 T-SQL output validators. Note the version split: `ci.yml` dbt-compile uses PostgreSQL 17, while `_reusable-test` uses PostgreSQL 16 |
| **terraform** | `_reusable-terraform` matrix over both stacks: `fmt --check`, `init`, `validate`, `terraform test` (9 HCL assertions) |

**CD (as designed; no longer running as of December 2026):**

```mermaid
flowchart TD
    cd["Push to main"] --> sw["deploy-switch"]
    sw --> plan["terraform-plan<br/>platform + databricks<br/>(read-only)"]
    plan --> apply["terraform-apply<br/>platform (OIDC) + databricks (OIDC + PAT)"]
    cd -->|"manual workflow_dispatch"| rollback["rollback<br/>Checkout HEAD~1 →<br/>terraform apply previous commit"]
```

| CD Job | Key Details |
|---|---|---|
| **deploy-switch** | First CD job: decides the deployment path before plan and apply run |
| **terraform-plan** | Read-only plan. Platform via OIDC. Databricks via PAT (skipped for Dependabot). Plan artifacts uploaded for review |
| **terraform-apply** | Deploys Azure infra (platform) plus Databricks resources. Platform auth is OIDC (GitHub to Azure ARM); Databricks auth in the pipeline still uses a token |
| **rollback** | Manual `workflow_dispatch`. Checks out `HEAD~1` with `fetch-depth: 0`, then applies the previous commit |


**Pre-commit Hooks (15 local quality gates):**

| Category | Hooks | Purpose |
|---|---|---|
| **Python** | ruff (lint + format), mypy | Style, types, PEP8 compliance |
| **Security** | detect-private-key, debug-statements | Catch secrets, security hotspots, stray breakpoints |
| **Infrastructure** | check-yaml, check-json, check-toml, check-ast | Syntax validation for config files |
| **Git hygiene** | trailing-whitespace, end-of-file-fixer, check-merge-conflict, check-added-large-files, name-tests-test | Keep commits clean |

**Security Scanning:**
- **bandit** - Every push (CI `lint` job)
- **CodeQL** - Every push + PR + weekly Monday (Python + GitHub Actions)
- **GitGuardian** - Every push (GitHub org-level)

**Dependabot:** 6 entries (`uv` at the root, `pip` for `/pipeline`, `github-actions`, `terraform` for `/terraform/platform`, `terraform` for `/terraform/databricks`, and `docker` for `/pipeline`), with patch auto-merge for pip dependencies.

---

### 9. Monitoring & Observability

Local-stack observability covers infrastructure, application, and data. Terraform managed the Azure Monitor pieces for the Azure estate. Those are June to September 2026 receipts.

```mermaid
flowchart BT
    classDef infra fill:#ef4444,color:#fff
    classDef app fill:#f59e0b,color:#fff
    classDef data fill:#10b981,color:#fff
    classDef viz fill:#8b5cf6,color:#fff

    AM[Azure Monitor<br/>SQL auto-pause · Job retries]:::infra
    PROM[Prometheus + Alertmanager<br/>Airflow StatsD · cAdvisor metrics<br/>8 alert rules]:::app
    DFP[Data Freshness Probe<br/>4 Prometheus gauges<br/>Freshness/Status/dbt pass rate/Row count]:::data
    GRAF[Grafana<br/>3 dashboards · 23 panels<br/>Airflow ETL · Containers · Pipeline]:::viz

    AM --> GRAF
    PROM --> GRAF
    DFP --> GRAF
```

| Layer | Technology | Scope |
|---|---|---|
| **Infrastructure** | Azure Monitor | 1 metric alert (`azure_sql_auto_pause`, severity 3, info action group) and 1 scheduled-query alert for Databricks job retries that is count-gated by `enable_log_analytics` and defaults to 0 active instances in dev (`terraform.tfvars` sets `enable_log_analytics = false`) |
| **Application** | Prometheus + Alertmanager | Airflow StatsD metrics, container health, Spark executor stats |
| **Data** | Data Freshness Probe | 4 Prometheus gauges: Bronze row count, Silver row count, Azure SQL row count, pipeline status |
| **Visualisation** | Grafana | 3 auto-provisioned dashboards (23 panels total) |

**Grafana Dashboards:**

| Dashboard | Panels | Key Metrics |
|---|---|---|
| **Airflow ETL Overview** | 7 | DAG run duration, task states, dataset events, scheduling delay |
| **Container System Metrics** | 6 | CPU, memory, network I/O per container (cAdvisor → Prometheus) |
| **Pipeline Health** | 10 | Data Freshness, Pipeline Status, dbt Test Pass Rate, DAG Run Duration, Duration Percentiles, Task Success Rate, Task Failure Rate, Row Count Bronze, Row Count Silver, Row Count Azure SQL (panel titles from the committed dashboard JSON). There is no JDBC latency panel |

**Alert Rules (8 Prometheus in `pipeline/prometheus/alert_rules.yml`, plus Azure Monitor):**

| Rule | Condition | Severity |
|---|---|---|
| `AirflowDAGFailureRate` | `rate(airflow_dag_run_duration_seconds_count{status="failed"}[5m]) > 0` for 1m | warning |
| `AirflowTaskFailureRate` | `rate(airflow_ti_finish{state="failed"}[5m]) > 0` for 1m | warning |
| `ContainerRestarts` | more than 2 restarts in 15m | warning |
| `HighCPUUsage` | CPU rate over 2m above 80% | warning |
| `HighMemoryUsage` | memory usage above 85% of limit | warning |
| `PrometheusTargetMissing` | `up == 0` for 1m | critical |
| `DataStaleWarning` | `w3c_data_freshness_seconds > 21600` (6h) for 5m | warning (tier P2) |
| `DataStaleCritical` | `w3c_data_freshness_seconds > 86400` (24h) for 5m | critical (tier P1) |

Azure Monitor (`monitoring.tf`): one metric alert, `azure_sql_auto_pause` at severity 3, routed to the info action group. Three action groups exist in total (critical, warning, info). The `databricks_job_retry` scheduled-query alert is count-gated and contributes 0 active alerts in dev. Neither alert is a P1 critical alert.

![Prometheus Alert Rules](media/prometheus_alerts.png)
*Prometheus Alertmanager (dated receipt): the 8 rules listed above. SQL auto-pause is an Azure Monitor alert, not a Prometheus rule.*

![Prometheus Scrape Targets](media/prometheus_targets.png)
*Prometheus targets - Airflow StatsD exporter, cAdvisor, Data Freshness Probe, and Prometheus itself*

**Data Freshness Probe:**

A custom Python service (`pipeline/scripts/data_freshness_probe.py`, default port from `PROBE_PORT`, `/metrics` endpoint) exposes 4 Prometheus gauges:

| Gauge | Meaning |
|---|---|
| `w3c_data_freshness_seconds{source}` | Seconds since the last successful load for that source |
| `w3c_pipeline_last_run_status{source}` | 1 if the pipeline ran recently for that source, else 0 |
| `w3c_dbt_test_pass_rate` | Fraction of dbt tests passing (0.0 to 1.0) |
| `w3c_row_count{source}` | Row counts for Bronze, Silver, and the warehouse |

The probe collects on an interval from `PROBE_INTERVAL_SECONDS` (default 900 seconds). It caches the values and serves them via `prometheus_client` gauges. Prometheus scrapes the probe job every 60s (`pipeline/prometheus/prometheus.yml`), against a general scrape interval of 15s. These gauges feed the Pipeline Health panels and the two staleness alerts.

---

### 10. Data Lineage & OpenLineage (Marquez)

OpenLineage events go to a self-hosted Marquez collector. Emission is scoped by path, and the scopes differ. Locally I emit through the Airflow provider listener (with `BashOperator` excluded in Compose), through `dbt-ol` in the local `w3c_dbt_marts` DAG only, and through `emit_quality_facet.py`. The Azure DAGs contribute dataset-level edges from task `inlets` and `outlets` with `mssql://` URIs. I make no emitter claim for every run or every stage on either path.

Unity Catalog covers lineage inside Databricks only: it cannot see the Airflow layer or dbt against Azure SQL or PostgreSQL. OpenLineage carries those edges into Marquez:

```mermaid
flowchart LR
    classDef airflow fill:#017CEE,color:#fff,stroke:#005bb5
    classDef ol fill:#7c3aed,color:#fff,stroke:#5b21b6
    classDef mq fill:#1F6FEB,color:#fff,stroke:#1a5fd0

    emitters["Emitters<br/>Local Airflow listener (BashOperator disabled)<br/>dbt-ol (local DAG only)<br/>emit_quality_facet.py w3cDataQuality (local)<br/>Azure dataset inlets/outlets (mssql:// URIs)"]:::airflow
    ol["OpenLineage HTTP transport<br/>api/v1/lineage"]:::ol
    marq("Marquez API :5000"):::mq
    web("Marquez Web UI :3100"):::mq

    emitters -->|"RunEvent + facets"| ol
    ol --> marq
    marq --> web
```

**Four emitters feed one collector:**

| Source | Mechanism | Granularity |
|---|---|---|
| Local Airflow tasks | `apache-airflow-providers-openlineage` listener, with `BashOperator` disabled via `AIRFLOW__OPENLINEAGE__DISABLED_FOR_OPERATORS` in Compose | DAG and task runs on the local path |
| Azure DAG datasets | task `inlets`/`outlets` with `mssql://` URIs, converted by the provider into OpenLineage inputs and outputs | dataset-level edges: `raw_enriched` to `dbt_staging` to `dbt_marts` |
| dbt models (local DAG only) | `dbt-ol` wrapper (`openlineage-dbt`) in `w3c_dbt_marts` | model-level lineage, column-level where SQL parsing allows. The Azure path ran plain dbt in Databricks notebooks via `dbt_common.py`, with no `dbt-ol` |
| dbt test outcomes (local path) | custom `w3cDataQuality` run facet (`scripts/emit_quality_facet.py`) | data quality attached to the producing lineage node |

**Custom run facet - `w3cDataQuality`:**

After `dbt test` on the local path, the `emit_quality` task aggregates `run_results.json` (total, passed, failed, skipped, warnings; failures capped at 20 with truncated messages). It emits a `COMPLETE` RunEvent carrying the facet onto the same job as the `dbt_run` event (`OPENLINEAGE_DBT_JOB_NAME` pins the identity). In Marquez this surfaces as structured data-quality metadata on the transformation node.

I made the failure policy deliberate. Missing results file or unreachable Marquez: warn and exit 0. Lineage is best-effort and never breaks the pipeline. Malformed JSON: exit 1. Real upstream breakage deserves a red task.

**Resilience:** the lineage stack is a separate Compose project with no `depends_on` coupling. If Marquez is down, events fail with a logged transport error and pipeline execution is unaffected.

No screenshot of the Marquez UI was captured for this file. Run the lineage Compose project and open the web UI at `:3100` to see the graph; the emitter wiring above is taken from the DAG and script code.

### 11. Testing Strategy

**Layers of testing:**

| Layer | Framework | Count | Runs In |
|---|---|---|---|
| **All tests** | pytest | 875 collected; 845 selected by the CI command `-m "not integration and not dbt_compile"` | Every push (CI `test`) |
| **Data tests** | dbt test | 128 in the manifest (48 not_null, 17 unique, 21 accepted_values, 10 relationships, 25 expression_is_true, 7 singular) | dbt runs; compile validated in CI `dbt-compile` |
| **IaC validation** | Terraform HCL + Python | 9 assertions + 94 pytest tests (`-m terraform`) | Every push (CI `terraform` matrix) |
| **Static analysis** | ruff, mypy, bandit, SQLFluff, `uv lock --check` | mypy in 4 scopes | Every push (CI `lint`) |
| **Security SAST** | CodeQL | Python and GitHub Actions | Every push, PR, and weekly schedule |

**All Test Suites Passing:**

![Test suite output](media/tests-all-passing.png)
*Terminal card from the December 2026 local test run (see Testing for the full split). The card is regenerated from a real run; no pass count is hard-coded in this caption.*

**Marker split (875 collected):**

| Marker / suite | Count | What It Validates |
|---|---|---|
| CI command selection | 845 | `pytest -m "not integration and not dbt_compile"`: everything except the two markers below, covering unit tests, Terraform tests, and DAG integrity tests |
| `integration` | 18 | Cross-layer checks that need Docker services (Spark to PostgreSQL to dbt, real file I/O and database writes) |
| `dbt_compile` | 12 | Compiled T-SQL output validation against the dbt-sqlserver adapter; run in the `dbt-compile` CI job after compile |
| `terraform` | 94 | Platform (Azure infra) and Databricks (workspace config) structure via mocks, with no cloud credentials |
| `dag_integrity` | 32 | All 4 DAG files load, task graphs match, required args pass, import paths resolve, lineage inlets and outlets wired |
| dbt data tests (manifest) | 128 | 48 not_null, 17 unique, 21 accepted_values, 10 relationships, 25 expression_is_true, 7 singular (3 root files plus 4 in `tests/singular/`) |
| Terraform HCL assertions | 9 | 3 platform plus 6 databricks, via `terraform test` |

Markers overlap the suite total, so the marker rows do not sum to 875. `_reusable-test` collects coverage for `pipeline/spark/jobs`, `pipeline/plugins`, and `pipeline/dags`. It uploads to Codecov with `fail_ci_if_error: false`. There is no coverage gate.

**Key Test Design Decisions:**

- **Marker-based filtering:** Tests carry `@integration`, `@dbt_compile`, `@dag_integrity`, and `@terraform` markers. The CI command `-m "not integration and not dbt_compile"` selects 845 tests; the 18 integration and 12 dbt_compile tests sit outside that selection (875 collected in total).
- **conftest.py** solves PEP 420 namespace shadowing (Airflow's missing `__init__.py`) by adding only specific subdirectories to `sys.path`. It also builds `utils.zip` for PySpark worker serialisation, mirroring the `py_files` pattern.
- **Dual-dialect dbt compile:** the `dbt-compile` job in `ci.yml` validates PostgreSQL (17 service container) and T-SQL (SQL Server 2022 container) compilation in one job. The reusable test job uses PostgreSQL 16 instead; the two versions are stated exactly because they differ.
- **Mock-based Terraform testing:** Tests use `unittest.mock` to simulate Databricks/Terraform provider responses - validating config structure and resource attributes without real cloud credentials or network calls.

---

## Design Decisions

| Decision | Alternative | Why This Won |
|---|---|---|
| **Serverless DLT over classic clusters** | Classic job clusters with fixed VMs | No cluster tuning or VM sizing. Serverless auto-scales to zero when idle. No monthly cost figure is claimed. |
| **`maxminddb` pure Python over `geoip2` (DLT path only)** | `geoip2` with compiled `libmaxminddb` | Serverless DLT cannot install compiled C extensions. The DLT environment dependency in `terraform/databricks/main.tf` is `maxminddb==2.8.*`. The local path is separate: `geoip2==5.4.0` with `maxminddb==3.3.0` for the local extra. |
| **Inline `{{ "{%" }} if target.type == 'sqlserver' {{ "%" }}}` over `_azure.sql` files** | Separate model files per dialect | dbt would parse both `dim_date.sql` and `dim_date_azure.sql` as independent models, creating duplicate DAG entries. Inline branches keep one source of truth. |
| **dbt runs on Databricks serverless, not Airflow** | Run dbt inside Airflow container with ODBC | Airflow container lacks ODBC 18 driver for Azure SQL. Running dbt on Databricks serverless via `DatabricksSubmitRunOperator` keeps Azure SQL traffic in the Databricks runtime. |
| **pymssql over `df.write.jdbc`** | Spark JDBC writer | Databricks serverless only supports JDBC reads, not writes. `pymssql` is pure Python with no JVM dependencies. |
| **OIDC for GitHub to Azure ARM** | A long-lived ARM client secret for the CI to Azure leg | GitHub Actions assumes an Azure AD identity via token exchange for Terraform against Azure ARM. Static credentials remain inside the pipeline itself: the Databricks secret scope, the pyodbc password (`$AZURE_SQL_PASS`), and the Airflow `databricks_default` connection token. |
| **Terraform-managed OIDC auth chain** | Manual Azure AD CLI commands | One `terraform apply` creates the Azure AD app, service principal, federated credential, and role assignment - no manual CLI steps. |
| **`tuple(row)` over `row.asDict()`** | Dictionary serialization for INSERT | `tuple(row)` avoids dict construction overhead (4.7M fewer dict allocations) via Spark `Row.__iter__`. |
| **Unity Catalog over DBFS paths** | Direct DBFS/ABFSS path references | UC provides governance, cross-catalog reads (`spark.table()` e.g. Silver → JDBC export), and volume access for GeoIP databases. |
| **Staging + Marts schema isolation** | Single flat schema | `dbt_staging` for the atomic star schema, `dbt_marts` for pre-aggregated BI - prevents naming collisions and enforces the staging/mart boundary in dbt refs. |
| **Datasets over polling or sensors** | Airflow sensors, external task sensors | Dataset-triggered DAGs decouple ingestion from transformation without polling overhead or hard-coded DAG IDs. A `Dataset("mssql://...")` outlet auto-triggers `dbt_marts_azure`. |
| **Single `azure-dev` environment** | Staging + production | Staging/prod adds complexity without portfolio value for a CV project. Auto-approve on merge to main. dbt runs via Dataset trigger after ingestion completes. |
| **No `prevent_destroy` guards** | A lifecycle guard on storage and SQL | Neither stack sets `prevent_destroy` anywhere (verified by searching the Terraform source). `terraform destroy` therefore proceeds against the resources Terraform manages, with no lifecycle guard to remove first. |
| **Consolidated GeoIP struct UDF over 7 separate UDFs** | 7 PySpark UDFs (one per GeoIP field) | Single struct UDF opens `maxminddb.Reader` once per partition, returns all 6 City DB fields in one call - 2 reader instantiations (City + ASN) instead of 7, and 2 per-row UDF invocations instead of 7 (DLT path; the local batch path dedupes to distinct IP/UA keys). |
| **Weekly Power BI refresh over real-time streaming** | Real-time or daily refresh | Source is historical (2009-2011) with no new data arriving. Weekly cadence validates pipeline health end-to-end and detects drift in 5 upstream dependency layers without unnecessary compute spend. |
| **Separate Marquez compose project over merging into the main stack** | One big docker-compose file | The API image discovers its DB via a literal `postgres` hostname. Keeping Marquez in its own project preserves upstream config untouched, isolates lifecycle, and avoids hostname collisions with the Airflow PostgreSQL. Cross-stack traffic rides `host.docker.internal`. |

---

## Quick Start

### Prerequisites

- Docker Desktop (for local dev - the 16-container stack)
- `uv` for Python dependency management
- MaxMind license key (free) in `pipeline/.env` as `MAXMIND_LICENSE_KEY`. Copy `pipeline/.env.example` to `pipeline/.env` and fill in values there; the example file carries placeholders only.

Environment variables the code reads include: `MAXMIND_LICENSE_KEY`; `W3C_DB_*` (local PostgreSQL host, port, name, user, password); `AZURE_SQL_DB` and `AZURE_SQL_PASSWORD` for the dbt Azure profile, against `AZURE_SQL_DATABASE` and `AZURE_SQL_PASS` in the Azure DAGs (the names differ by component, as committed); `GEOIP_DB_PATH` and `GEOIP_ASN_DB_PATH`; `DATABRICKS_JOB_ID`; `PROBE_INTERVAL_SECONDS` and `PROBE_PORT` for the freshness probe; and `OPENLINEAGE_URL` and `OPENLINEAGE_NAMESPACE` for lineage emission. The Dataset outlet is hard-coded in the DAG code and is not read from the environment, so no variable for it is listed here.

### Local Development

![Docker Compose Architecture](media/docker.png)
*Docker Compose stack: 16 default services of 18 defined (`flower` and `airflow-cli` are profile-gated): Airflow, Spark, PostgreSQL, Prometheus, Grafana, and StatsD.*

```bash
# Start the default stack: 16 of 18 defined services (flower and airflow-cli are profile-gated)
docker compose -f pipeline/docker-compose.yaml up -d

# Run dbt (PostgreSQL dialect - local dev)
dbt deps --project-dir pipeline/dbt/w3c --profiles-dir pipeline/dbt
dbt run  --project-dir pipeline/dbt/w3c --profiles-dir pipeline/dbt
dbt test --project-dir pipeline/dbt/w3c --profiles-dir pipeline/dbt

# Run Python tests (without Docker-dependent suites)
uv run pytest tests/ -v --tb=short -m "not integration and not dbt_compile"

# Run linters
uv run ruff check --output-format=github .
uv run mypy --ignore-missing-imports tests/

# Terraform validation (no cloud credentials needed)
cd terraform/platform && terraform init -backend=false && terraform test
cd terraform/databricks && terraform init -backend=false && terraform test
```

### Data Lineage - OpenLineage → Marquez

On the local path, the Airflow listener (with `BashOperator` disabled in Compose), `dbt-ol` in `w3c_dbt_marts`, and `emit_quality_facet.py` emit to a self-hosted Marquez collector. The Azure DAGs contributed dataset edges with `mssql://` URIs. [Data Lineage & OpenLineage](#10-data-lineage--openlineage-marquez) covers the architecture and the custom data-quality facet.

```bash
# 1. Start the lineage stack first (Marquez API :5000, Web UI :3100)
docker compose -f pipeline/lineage/docker-compose.lineage.yaml up -d

# 2. Start the main stack - OpenLineage env vars are already wired
docker compose -f pipeline/docker-compose.yaml up -d

# 3. Trigger w3c_dbt_marts from the Airflow UI (http://localhost:8080),
#    then open the lineage graph at http://localhost:3100
```

The transport URL (`AIRFLOW__OPENLINEAGE__TRANSPORT`) points at `host.docker.internal:5000` by default. Override it in the environment to point Marquez-aware emitters at any reachable collector. If Marquez is down, events fail with a logged transport error. Pipeline execution stays unaffected on purpose.

### Deploy (Azure)

CD is no longer running as of December 2026. The commands below are the dbt side of the Azure path as designed (live June to September 2026):

```bash
# dbt against Azure SQL (requires AZURE_SQL_* env vars)
dbt compile --project-dir pipeline/dbt/w3c --profiles-dir pipeline/dbt --profile w3c_azure
dbt run    --project-dir pipeline/dbt/w3c --profiles-dir pipeline/dbt --profile w3c_azure
dbt test   --project-dir pipeline/dbt/w3c --profiles-dir pipeline/dbt --profile w3c_azure
```

> **Note:** As designed, the full Azure pipeline (Bronze to Silver to JDBC export to dimensions to dbt to CSV to Power BI refresh) ran weekly. Airflow triggered the Databricks Workflow on Fridays at 17:00 UTC. Power BI refreshed against Azure SQL at 17:30 via Power Automate. The CD workflow deploys infrastructure and DAGs only. I upload `.log` files to ADLS by hand.
>
> **Lineage:** the Azure DAGs contributed dataset-level edges (`raw_enriched` to `dbt_staging` to `dbt_marts`, then CSV exports) into Marquez alongside the local emitters.

---

## Related Projects

- [**LAAD**](https://github.com/AhmedIkram05/laad) - ATM log aggregation & diagnostics platform with Kafka streaming, 3-layer ML/heuristic anomaly detection, and an Agentic RAG diagnostic assistant with multi-signal confidence fusion.
- [**DevSync**](https://github.com/AhmedIkram05/DevSync) - full-stack project tracker with real-time collaboration and GitHub OAuth integration
- [**StockLens**](https://github.com/AhmedIkram05/StockLens) - FinTech mobile app: OCR receipt scanning, portfolio analytics, LSTM forecasting, self-built MCP server

---

<p align="center">
  <sub>Built with Azure, Databricks, dbt, Airflow, OpenLineage, Terraform, Python, SQL, and a lot of pain.</sub>
</p>
