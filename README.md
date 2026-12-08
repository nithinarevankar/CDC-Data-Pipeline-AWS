# Batch CDC Lakehouse Pipeline: Postgres → Kafka/Debezium → S3 → Iceberg (AWS)

A batch Change Data Capture (CDC) pipeline that replicates a transactional PostgreSQL database into an Apache Iceberg lakehouse on AWS. The initial snapshot is loaded with **Airbyte**; ongoing changes are captured with **Debezium + Kafka** (running in Docker) and landed in **S3**. Scheduled **AWS Step Functions** runs **AWS Glue** jobs in parallel to merge the changes into **Iceberg** tables, with run state tracked in **DynamoDB** and failure alerts sent through **SNS**.

> Built from scratch as a learning project to understand log-based CDC end to end. Not a production deployment.

![Batch CDC Lakehouse Pipeline Architecture](docs/diagram.png)

<p align="center">
  <img src="https://img.shields.io/badge/Status-Completed-brightgreen?style=flat-square"/>
  <img src="https://img.shields.io/badge/Cloud-AWS-orange?style=flat-square"/>
  <img src="https://img.shields.io/badge/Architecture-Medallion-blue?style=flat-square"/>
  <img src="https://img.shields.io/badge/CDC-Log--Based-purple?style=flat-square"/>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/PostgreSQL-Database-4169E1?style=for-the-badge&logo=postgresql&logoColor=white"/>
  <img src="https://img.shields.io/badge/Apache_Kafka-Messaging-231F20?style=for-the-badge&logo=apachekafka&logoColor=white"/>
  <img src="https://img.shields.io/badge/Debezium-CDC-FF6B35?style=for-the-badge"/>
  <img src="https://img.shields.io/badge/Airbyte-Initial_Load-615EFF?style=for-the-badge"/>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Amazon_S3-Storage-569A31?style=for-the-badge&logo=amazons3&logoColor=white"/>
  <img src="https://img.shields.io/badge/AWS_Glue-ETL-8C4FFF?style=for-the-badge&logo=amazonaws&logoColor=white"/>
  <img src="https://img.shields.io/badge/Apache_Iceberg-Table_Format-3A78C2?style=for-the-badge"/>
  <img src="https://img.shields.io/badge/Amazon_Athena-SQL-232F3E?style=for-the-badge&logo=amazonaws&logoColor=white"/>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-ETL-3776AB?style=for-the-badge&logo=python&logoColor=white"/>
  <img src="https://img.shields.io/badge/Step_Functions-Orchestration-FF9900?style=for-the-badge&logo=amazonaws&logoColor=white"/>
  <img src="https://img.shields.io/badge/DynamoDB-Run_Tracking-4053D6?style=for-the-badge&logo=amazondynamodb&logoColor=white"/>
  <img src="https://img.shields.io/badge/Amazon_SNS-Alerting-E7157B?style=for-the-badge&logo=amazonaws&logoColor=white"/>
</p>


---

## Table of Contents

1. [Highlights](#highlights)
2. [Architecture](#architecture)
3. [Tech Stack](#tech-stack)
4. [Data Flow](#data-flow)
5. [Repository Structure](#repository-structure)
6. [Orchestration (Step Functions)](#orchestration-step-functions)
7. [Run Tracking with DynamoDB](#run-tracking-with-dynamodb)
8. [Failure Alerting (SNS)](#failure-alerting-sns)
9. [Setup & Running](#setup--running)
10. [Design Decisions](#design-decisions)
11. [Limitations & Future Work](#limitations--future-work)

---

## Highlights

- **Log-based CDC** using Debezium reading the Postgres WAL (logical replication), no polling or timestamp columns needed.
- **Hybrid load strategy**: Airbyte for the one-time historical snapshot, Debezium/Kafka for incremental changes.
- **Batch**: changes accumulate in S3 and are processed in scheduled runs, keeping cost and complexity low.
- **Medallion architecture** (bronze → silver → gold) with **Apache Iceberg** tables on S3, queryable through Athena.
- **Parallel processing**: a Step Functions `Parallel` state runs three Glue jobs concurrently.
- **Run tracking** in a single DynamoDB table (status, watermark, timestamps) so each run only picks up new files.
- **Failure notifications**: each Glue task has a `Catch` that publishes to SNS, so a failed run emails me immediately.

---

## Architecture


```mermaid
flowchart TB

    %% SOURCE
    subgraph SOURCE["01 | SOURCE DATABASE"]
        PG[(PostgreSQL)]
    end

    %% LOCAL CDC
    subgraph LOCAL["02 | CDC & INITIAL EXTRACTION - DOCKER"]
        direction TB
        AB["Airbyte<br/>Initial Snapshot"]
        DBZ["Debezium<br/>PostgreSQL WAL"]
        K["Apache Kafka<br/>CDC Topics"]
        SINK["Aiven S3 Sink Connector"]

        DBZ --> K --> SINK
    end

    PG --> AB
    PG --> DBZ

    %% AWS CLOUD
    subgraph AWS["03 | AWS CLOUD"]
        direction TB

        subgraph S3["AMAZON S3 | BRONZE LAYER"]
            direction LR
            INIT[("Initial Snapshot<br/>bronze/initial/")]
            CDC[("CDC Events<br/>bronze/changes/")]
        end

        AB --> INIT
        SINK --> CDC

        %% INITIAL LOAD
        subgraph INITIAL["04A | ONE-TIME INITIAL LOAD"]
            direction TB
            MANUAL["Manual Trigger"]
            IL["AWS Glue Job<br/>Intial_Load.py"]
            IL --> ILICE[("Iceberg Tables<br/>Initial Data")]
            MANUAL --> IL
        end

        INIT --> IL

        %% CDC PROCESSING
        subgraph CDCPIPE["04B | SCHEDULED CDC PIPELINE"]
            direction TB

            EB["Amazon EventBridge<br/>Scheduled Trigger"]
            SF["AWS Step Functions<br/>Parallel Execution"]

            subgraph GLUE["AWS GLUE | PYSPARK TRANSFORMATIONS"]
                direction LR
                C["Customer_Transformation.py"]
                P["Product_Transformation.py"]
                S["Sales_Transformation.py"]
            end

            EB --> SF
            SF --> C
            SF --> P
            SF --> S
        end

        CDC --> C
        CDC --> P
        CDC --> S

        %% LAKEHOUSE
        subgraph LAKE["05 | APACHE ICEBERG LAKEHOUSE"]
            direction TB
            SILVER[("SILVER LAYER<br/>Current State Tables")]
            GOLD[("GOLD LAYER<br/>Analytics-ready Tables")]
            CATALOG["AWS Glue Data Catalog"]

            SILVER --> GOLD
            CATALOG --- SILVER
            CATALOG --- GOLD
        end

        ILICE --> SILVER
        C --> SILVER
        P --> SILVER
        S --> SILVER

        %% MONITORING
        subgraph MONITOR["06 | MONITORING & ALERTING"]
            direction LR
            DDB[("Amazon DynamoDB<br/>Watermarks & Run Status")]
            SNS["Amazon SNS<br/>Email Failure Alerts"]
        end

        C -.-> DDB
        P -.-> DDB
        S -.-> DDB

        C -. Failure .-> SNS
        P -. Failure .-> SNS
        S -. Failure .-> SNS

        %% QUERY
        ATH["Amazon Athena<br/>SQL Analytics"]
        GOLD --> ATH
    end

    classDef source fill:#e8f1ff,stroke:#3973c6,color:#16365f,stroke-width:1.5px;
    classDef processing fill:#fff2d9,stroke:#d99a27,color:#66430b,stroke-width:1.5px;
    classDef storage fill:#e3f4e9,stroke:#35945a,color:#174b2b,stroke-width:1.5px;
    classDef monitoring fill:#fce8ed,stroke:#c65370,color:#6d2338,stroke-width:1.5px;
    classDef query fill:#eee8ff,stroke:#8062c5,color:#39276c,stroke-width:1.5px;

    class PG source;
    class AB,DBZ,K,SINK,MANUAL,IL,EB,SF,C,P,S processing;
    class INIT,CDC,ILICE,SILVER,GOLD,CATALOG storage;
    class DDB,SNS monitoring;
    class ATH query;

```

*End-to-end architecture: PostgreSQL → Airbyte / Debezium → Kafka → Amazon S3 → AWS Glue → Apache Iceberg → Amazon Athena.*

![Step Function](docs/Step_function.png)

---

## Tech Stack

| Layer | Technology |
|---|---|
| Source database | PostgreSQL (logical replication enabled) |
| Change capture | Debezium (Kafka Connect) |
| Messaging | Apache Kafka |
| Local infrastructure | Docker / Docker Compose |
| Initial load | Airbyte |
| Kafka → S3 | Aiven S3 Sink Connector |
| Storage | Amazon S3 |
| Table format | Apache Iceberg (Glue Data Catalog) |
| Processing | AWS Glue (PySpark) |
| Orchestration | AWS Step Functions |
| Run state | Amazon DynamoDB |
| Alerting | Amazon SNS (email) |
| Querying | Amazon Athena |
| Scheduling | EventBridge |

---

## Data Flow

### 1. Initial load (one-time)
Airbyte reads the full source table(s) from Postgres and writes the snapshot to `s3://<bucket>/bronze/initial/`. It is triggered manually, once per table.

### 2. Change capture (continuous)
Debezium tails the Postgres WAL and publishes row-level change events (insert / update / delete) to Kafka topics. The Aiven S3 sink connector writes those events to `s3://<bucket>/bronze/changes/` in batches.

### 3. Batch processing (scheduled)
On each run, Step Functions starts the Glue jobs in parallel. Each job:

1. Reads its last processed watermark from DynamoDB.
2. Picks up only new files from `bronze/changes/` newer than that watermark.
3. Deduplicates events per primary key, keeping the latest by source timestamp / LSN.
4. Applies the changes to the silver Iceberg table with `MERGE INTO` (insert, update, delete via the Debezium `op` field).
5. Builds or refreshes gold tables from silver.
6. Writes run status and the new watermark back to DynamoDB.

### Layers

| Layer | Location | Contents |
|---|---|---|
| Bronze | `bronze/initial/`, `bronze/changes/` | Raw snapshot and raw Debezium change events |
| Silver | Iceberg tables | Current-state, deduplicated, typed tables |
| Gold | Iceberg tables | Modeled, analytics-ready tables |

---

## Repository Structure

```
.
├── docker/
│   ├── debezium.yaml        # Postgres, Kafka, Kafka Connect (Debezium)
│   config/
│   ├── debezium-source.json
│   └── s3-sink.json
├── glue/
│   ├── job_1.py                  
│   ├── job_2.py
│   └── job_3.py
├── stepfunctions/
│   └── state_machine.json    # Parallel state + Catch + SNS
├── sql/
│   └── gold_models.sql
├── docs/
│   └── architecture.png
└── README.md
```

---

## Orchestration (Step Functions)

The state machine is a single **Parallel** state with three branches. Each branch is a `Glue: StartJobRun` task followed by an error path:

```
Start
  └─ Parallel
       ├─ Glue StartJobRun ───(Catch)──► SNS Publish ─┐
       ├─ Glue StartJobRun (2) ─(Catch)─► SNS Publish ─┤──► End
       └─ Glue StartJobRun (1) ─(Catch)─► SNS Publish ─┘
```

- Branches run **independently and concurrently**, so one slow table does not block the others.
- A failure in any Glue task is caught and routed to its own SNS publish step.
- Successful branches skip the alert and proceed to the end of the workflow.

<!-- Add a screenshot of the state machine graph: ![Step Functions graph](docs/stepfunctions-graph.png) -->

---

## Run Tracking with DynamoDB

A **single DynamoDB table** stores both pipeline control state and run history (a deliberate choice to keep the project scope manageable).

Example item shape (adjust to your schema):

| Attribute | Description |
|---|---|
| `table_name` (PK) | Which table or job the item belongs to |
| `run_id` (SK) | Unique run identifier |
| `status` | `RUNNING`, `SUCCEEDED`, or `FAILED` |
| `last_processed_ts` | Watermark: only files/events after this are processed next run |
| `started_at` / `ended_at` | Run timing |
| `rows_processed` | Optional row counts |
| `error_message` | Populated on failure |

Each batch run is incremental: jobs read the last successful watermark, process only newer data, and advance it only on success.

---

## Failure Alerting (SNS)

Every Glue task in the state machine has a `Catch` block. When a job fails, a notification is published to an **SNS topic** with an **email subscription**, so an email arrives with the failed job and error details.

Setup:

1. Create an SNS topic (e.g. `cdc-pipeline-failures`).
2. Subscribe your email and confirm the subscription.
3. Give the Step Functions execution role `sns:Publish` on the topic.
4. Reference the topic ARN in the `SNS Publish` states.

---

## Setup & Running

### Prerequisites

- Docker & Docker Compose
- AWS account with access to S3, Glue, Step Functions, DynamoDB, SNS, Athena
- AWS CLI configured
- Airbyte (local or cloud)

### 1. Start the local CDC stack

```bash
cd docker
docker compose up -d
```

### 2. Enable logical replication on Postgres

```sql
-- postgresql.conf: wal_level = logical
-- Create a publication / replication slot if your connector config requires it.
```

### 3. Register connectors

```bash
# Debezium source
curl -X POST -H "Content-Type: application/json" \
  --data @connectors/debezium-postgres.json \
  http://localhost:8083/connectors

# Aiven S3 sink
curl -X POST -H "Content-Type: application/json" \
  --data @connectors/aiven-s3-sink.json \
  http://localhost:8083/connectors
```

### 4. Run the initial load (once)

Trigger the Airbyte sync (Postgres → S3 `bronze/initial/`) manually.

### 5. Deploy AWS resources

- Create the S3 bucket and folders (`bronze/initial`, `bronze/changes`, silver, gold).
- Create the Glue jobs and Glue Data Catalog database.
- Create the DynamoDB table.
- Create the SNS topic and email subscription.
- Deploy the Step Functions state machine.

### 6. Run the pipeline

Start the state machine manually, or put a schedule (e.g. EventBridge) in front of it for recurring batch runs.

### 7. Query results

```sql
-- Athena
SELECT * FROM <database>.silver_<table> LIMIT 10;
```

---

## Design Decisions

| Decision | Reasoning |
|---|---|
| **Batch over event-driven** | Simpler, cheaper, and easier to reason about. Changes accumulate in S3 and are merged in scheduled runs. |
| **Airbyte for the initial load** | Purpose-built for bulk snapshots; keeps Debezium focused on ongoing changes. |
| **Iceberg for silver/gold** | Supports `MERGE INTO`, deletes, schema evolution, and time travel on S3. |
| **Single DynamoDB table** | Keeps control state and run log together to limit scope. |
| **Kafka local, AWS for storage and processing** | Cheap to run while learning; cloud used where it adds the most value. |
| **Parallel Glue jobs** | Tables are independent, so they can be processed at the same time. |

---

## Limitations & Future Work

- Kafka and Debezium run locally, not on managed services.
- Schema drift handling and data quality checks can be extended.
- Add SCD Type 2 history on selected silver tables.
- Add CloudWatch dashboards alongside SNS email alerts.
- Add CI/CD and infrastructure as code (Terraform / CloudFormation).
- Extend from the initial table(s) to the full source schema.

---

## Author

**Nithin**: Data Engineering portfolio project.