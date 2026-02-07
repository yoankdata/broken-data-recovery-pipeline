# 🛡️ Resilient Data Pipeline

![Python](https://img.shields.io/badge/Python-3.10%2B-blue?style=for-the-badge&logo=python)
![Prefect](https://img.shields.io/badge/Orchestration-Prefect-orange?style=for-the-badge&logo=prefect)
![PostgreSQL](https://img.shields.io/badge/Database-PostgreSQL-336791?style=for-the-badge&logo=postgresql)
![Docker](https://img.shields.io/badge/Deployment-Docker-2496ED?style=for-the-badge&logo=docker)
![Status](https://img.shields.io/badge/Status-Production%20Ready-success?style=for-the-badge)

A battle-tested, fault-tolerant data ingestion pipeline designed to handle "broken" data streams with zero data loss and guaranteed idempotency.

---

## 📋 Overview

In real-world scenarios, data is messy. Sensors fail, networks jitter, and upstream systems send malformed JSON. This pipeline is built with a **"Crash & Recover"** philosophy: it assumes failure is inevitable and handles it gracefully.

**Key Capabilities:**
*   **Idempotency**: Retrying a failed batch never creates duplicates.
*   **Dead-Letter Queue (DLQ)**: Invalid records are isolated with detailed reason codes, never blocking valid data.
*   **Atomic Line Processing**: Using SQL Savepoints to isolate row-level failures within a batch.
*   **Observability**: Full traceability of every run, batch, and record status via SQL and Prefect UI.

## 🏗️ Architecture

The pipeline follows a robust **Extract-Load-Transform (ELT)** pattern, leveraging PostgreSQL for reliability.

![Architecture Diagram](prefect_ui.png)
*Figure 1: Prefect Flow Execution demonstrating daily ingestion with automatic retries.*

### Workflow Steps
1.  **Generation**: Synthesizes realistic IoT sensor data with configurable corruption rates (missing fields, type errors, drift).
2.  **Ingestion (Extract)**: Computes a deterministic hash (`row_hash`) for every record.
3.  **Routing (Load/Transform)**:
    *   **Raw Layer**: Inserts all data into `raw_events` (Idempotent).
    *   **Validation**: Validates schema and business rules (e.g., value ranges).
    *   **Clean Layer**: Valid records flow to `clean_events`.
    *   **Rejection**: Invalid records are captured in `rejected_events` with a JSON payload of the error.

## 🚀 Getting Started

### Prerequisites
*   Docker & Docker Compose
*   Python 3.10+

### Setup

1.  **Clone the repository:**
    ```bash
    git clone https://github.com/your-repo/broken-data-recovery-pipeline.git
    cd broken-data-recovery-pipeline
    ```

2.  **Initialize Environment:**
    ```bash
    python -m venv .venv
    .\.venv\Scripts\Activate  # Windows
    pip install -r requirements.txt
    ```

3.  **Start Infrastructure:**
    ```bash
    docker-compose up -d
    ```

### Execution

Run the pipeline with default settings:
```bash
python run_pipeline.py
```

## ⚙️ Configuration

The pipeline is fully parameterizable via environment variables for testing and CI/CD integration.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DB_DSN` | `postgresql://...` | Database connection string. |
| `SEED` | `42` | Integet seed for deterministic data generation. |
| `N_ROWS` | `50` | Number of records per batch. |
| `CORRUPTION_RATE` | `0.35` | Probability of a record being malformed (0.0 - 1.0). |
| `CRASH_AFTER` | `0` | (Debug) Simulate a process crash after N records. |

**Example:**
```powershell
$env:SEED="123"; $env:N_ROWS="1000"; python run_pipeline.py
```

## 🛡️ Reliability & Testing

This pipeline has passed rigorous stress testing scenarios.

### 1. Idempotency Verification
**Scenario:** A batch is partially processed, the worker crashes, and the batch is re-run.
**Result:** Zero duplicates in all tables.

Verify with:
```sql
SELECT
  (SELECT COUNT(*) - COUNT(DISTINCT row_hash) FROM raw_events) AS raw_dupes,
  (SELECT COUNT(*) - COUNT(DISTINCT row_hash) FROM clean_events) AS clean_dupes,
  (SELECT COUNT(*) - COUNT(DISTINCT row_hash) FROM rejected_events) AS rej_dupes;
-- All counts must be 0
```

### 2. Dead-Letter Analysis
**Scenario:** High corruption rate (50%+).
**Result:** Valid data is ingested; invalid data is captured with specific error codes.

Analyze rejection reasons:
```sql
SELECT reason_code, COUNT(*) as count
FROM rejected_events
GROUP BY reason_code
ORDER BY count DESC;
```

### 3. Deterministic Reproducibility
**Scenario:** Debugging a specific edge case.
**Result:** Using the same `SEED` generates the exact same dataset, allowing precise bug reproduction. Parameters are logged in `ingestion_runs.error_summary` for audit trails.

## 📊 Data Quality Rules

| Field | Rule | Rejection Code |
| :--- | :--- | :--- |
| `event_id` | Not Null | `MISSING_FIELDS` |
| `event_ts` | ISO 8601 Format | `INVALID_DATE` |
| `value_num` | Numeric & -50 < x < 150 | `TYPE_ERROR_VALUE` / `OUT_OF_RANGE` |
| `sensor_id` | Present (no rename) | `BREAKING_CHANGE_RENAMED_FIELD` |

## 🛠️ Tech Stack

*   **Python**: Core logic and data generation.
*   **Prefect**: Workflow orchestration, retries, and observability.
*   **PostgreSQL**: Acid-compliant storage and distinct constraints.
*   **Pydantic**: Robust data validation and serialization.
*   **Docker**: Containerized database environment.

---
*Maintained by Nubi. v1.0 Released.*
