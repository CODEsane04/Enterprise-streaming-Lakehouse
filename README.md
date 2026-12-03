# Enterprise Agentic Streaming Lakehouse

[![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-336791?style=flat-square&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Debezium 2.7](https://img.shields.io/badge/Debezium-2.7_CDC-4DB33D?style=flat-square)](https://debezium.io/)
[![Redpanda](https://img.shields.io/badge/Redpanda-C++_Raft-E44032?style=flat-square)](https://redpanda.com/)
[![Apache Flink 1.20](https://img.shields.io/badge/Apache_Flink-1.20-E6526F?style=flat-square&logo=apacheflink&logoColor=white)](https://flink.apache.org/)
[![Apache Iceberg v2](https://img.shields.io/badge/Apache_Iceberg-v2_MoR-00A1E0?style=flat-square&logo=apache&logoColor=white)](https://iceberg.apache.org/)
[![Apache Polaris](https://img.shields.io/badge/Apache_Polaris-REST_Catalog-D22128?style=flat-square&logo=apache&logoColor=white)](https://polaris.apache.org/)
[![MinIO S3](https://img.shields.io/badge/MinIO-S3_Storage-C72E49?style=flat-square&logo=minio&logoColor=white)](https://min.io/)
[![Trino 442](https://img.shields.io/badge/Trino-442_MPP-DD00A1?style=flat-square&logo=trino&logoColor=white)](https://trino.io/)
[![FastMCP](https://img.shields.io/badge/FastMCP-Gateway-111827?style=flat-square)](https://gofastmcp.com/)
[![sqlglot](https://img.shields.io/badge/sqlglot-AST_Firewall-0F766E?style=flat-square)](https://sqlglot.com/)
[![LangGraph](https://img.shields.io/badge/LangGraph-Multi--Agent-1C3C3C?style=flat-square&logo=langchain&logoColor=white)](https://www.langchain.com/langgraph)

A production single-tier Kappa lakehouse architecture featuring real-time PostgreSQL Change Data Capture (CDC), shift-left Apache Flink stream quality validation, Apache Iceberg v2 storage on MinIO S3, Apache Polaris REST catalog synchronization, Trino distributed SQL, and deterministic `sqlglot` AST-governed multi-agent querying.

---

## Architecture

```mermaid
flowchart TD
    subgraph P1["Plane 1 · Transactional Ingestion (CDC)"]
        direction LR
        PG["PostgreSQL 16<br/>Logical WAL (pgoutput)"]
        DBZ["Debezium Server 2.7<br/>Quarkus CDC"]
        RP["Redpanda C++ Broker<br/>7 Partitioned Topics"]
        PG -->|"WAL Stream"| DBZ -->|"JSON Events"| RP
    end

    subgraph P2["Plane 2 · Stream Quality Gate"]
        direction LR
        FLINK["Apache Flink 1.20<br/>debezium-json · 5s Watermark · 60s Ckpt"]
        DLQ["Redpanda DLQ<br/>ecommerce.dlq.order_items"]
        FLINK -->|"Quarantine (price < 0 / NULL)"| DLQ
    end

    subgraph P3["Plane 3 · Storage & Open Catalog"]
        direction LR
        MINIO["MinIO S3<br/>Iceberg v2 MoR · Zstd Parquet + Pos Deletes"]
        POLARIS["Apache Polaris REST Catalog<br/>CAS Snapshots · OAuth2 Sidecar"]
        POLARIS <-.->|"Metadata Manifests"| MINIO
    end

    subgraph P4["Plane 4 · Semantic Query & Agentic AI"]
        direction LR
        TRINO["Trino 442 MPP<br/>metadata-cache-ttl = 15s"]
        MCP["FastMCP AST Firewall<br/>sqlglot · Allow-list · LIMIT 1000"]
        AGENT["LangGraph Multi-Agent<br/>Streamlit SSE UI"]
        AGENT -->|"NL2SQL Intent"| MCP -->|"AST-Verified SQL"| TRINO
    end

    RP -->|"Raw CDC Stream"| FLINK
    FLINK -->|"1. Stage Parquet & Delete Deltas"| MINIO
    FLINK -->|"2. Atomic CAS Commit"| POLARIS
    TRINO -.->|"REST Split Pruning"| POLARIS
    TRINO -->|"Direct Columnar Scan"| MINIO

    style DLQ stroke:#cf222e,stroke-width:2px
    style MCP stroke:#0f766e,stroke-width:2px
```

### Core Highlights
* **Zero JVM Message Broker Overhead:** Sub-millisecond messaging via C++ Redpanda Raft broker.
* **Shift-Left Quality Quarantine:** In-stream anomaly interception routing corrupted records (`price < 0`) to a Dead Letter Queue before reaching storage.
* **ACID Streaming Lakehouse:** Apache Iceberg v2 Merge-on-Read (MoR) with positional deletes, minimizing write amplification ($1.18\times$).
* **Open Catalog Concurrency:** Centralized REST catalog metadata and snapshot arbitration via Apache Polaris.
* **Deterministic AI Security:** Model Context Protocol (MCP) gateway enforcing recursive AST query validation and `LIMIT 1000` clamping.

---

## Quickstart

### Prerequisites
* Docker Engine 24+ & Docker Compose v2
* Python 3.11+
* At least 10 GB free host RAM

### 1. Environment Setup
```bash
git clone https://github.com/CODEsane04/Enterprise-streaming-Lakehouse.git
cd Enterprise-streaming-Lakehouse

cp .env.example .env
```

### 2. Launch Infrastructure
```bash
docker-compose up -d
```
Verify all 13 containers report healthy:
```bash
docker-compose ps
```

### 3. Bootstrap Catalog & Sync Credentials
```bash
# Sync dynamic Polaris OAuth2 credentials
python update_creds.py

# Initialize catalog namespace
python scripts/bootstrap_polaris.py
```

### 4. Start Streaming Quality Pipeline
```bash
docker exec -i flink-jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink/sql/run_all.sql
```

### 5. Replay Live Mutations & Query
```bash
# In terminal 1: Stream e-commerce orders with simulated anomalies
python scripts/data_mutator.py

# In terminal 2: Launch multi-agent analytical UI
streamlit run frontend/app.py
```

---

## Service Directory

| Service | Container | Port | Interface |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 16** | `postgres` | `5434` | Relational source (`wal_level=logical`) |
| **Redpanda Console** | `redpanda-console` | `8088` | Stream management: http://localhost:8088 |
| **Flink Dashboard** | `flink-jobmanager` | `8081` | Stream monitoring: http://localhost:8081 |
| **MinIO Console** | `minio` | `9001` | Object storage: http://localhost:9001 |
| **Apache Polaris** | `polaris` | `8181` | Iceberg REST catalog API |
| **Trino Coordinator** | `trino` | `8089` | Distributed SQL console: http://localhost:8089 |
| **FastAPI Backend** | `backend-api` | `8002` | API documentation: http://localhost:8002/docs |
| **Streamlit UI** | `frontend-ui` | `8501` | Multi-agent interface: http://localhost:8501 |

---

## Benchmark & Empirical Summary

| Dimension | Baseline / Alternative | Production Implementation | Measured Impact |
| :--- | :--- | :--- | :--- |
| **Write Amplification (WAF)** | Iceberg v2 Copy-on-Write (`4.82×` WAF, `680 ms` ingest) | Iceberg v2 Merge-on-Read with positional deletes (`1.18×` WAF, `142 ms` ingest) | **79.1% lower** ingestion latency; **4.08×** WAF reduction |
| **Storage & Scan Performance** | Raw JSON (`142.8 MB`, `1,420 ms` Trino scan) | Zstandard Parquet (`18.4 MB`, `68 ms` Trino scan) | **87.1% smaller** storage footprint; **20.8×** scan speedup |
| **Inline Quality Interception** | Unvalidated ingest (`100%` defect escape, `-$19,999.80` GMV error) | Flink inline SQL gate + Redpanda DLQ (`0%` defect escape) | **100% (20/20)** anomalies quarantined; **-7.04%** GMV drift prevented |
| **Checkpoint Tuning (`τ_ckpt`)** | Aggressive `10s` interval (`8,640` files/table/day, `1,240 ms` commit) | Optimal knee at `60s` interval (`1,440` files/table/day, `< 410 ms` commit) | **83.3% fewer** S3 small files while preserving sub-minute freshness |
| **AST Security Gate** | Unchecked LLM Text-to-SQL (`9/9` injections leaked, `+450 MB` OOM spikes) | Deterministic `sqlglot` AST firewall + `LIMIT 1000` clamping | **100% (9/9)** adversarial attacks blocked in **`< 2 ms`** |
| **Infrastructure TCO** | Equivalent AWS stack (MSK + EMR Flink + S3 + Athena/EKS) | 13-container local Docker Compose deployment | **₹8.49 lakh / year** (`$10,111 USD`) annual cloud spend avoided |

---

## Automated Tests

Run the full verification suite across security guardrails, MCP server wrappers, and multi-agent workflows:

```bash
pytest tests/ -v
```

---

## Repository Structure

```
Enterprise-streaming-Lakehouse/
├── docker-compose.yml         # 13-container production orchestration
├── requirements.txt           # Python dependencies
├── core-site.xml              # Hadoop S3A MinIO connector configuration
├── mcp_config.json            # Model Context Protocol client specification
├── update_creds.py            # Automated OAuth2 credential synchronizer
├── Group1_Project_Tracker.xlsx# Agile delivery ledger & Little's Law telemetry
├── README.md                  # System overview & quickstart
│
├── benchmarks/                # 20-scenario benchmark suite & evaluation results
├── data/olist/                # Brazilian E-Commerce dataset for streaming replay
├── debezium/                  # Debezium Quarkus CDC configuration
├── flink/                     # Flink 1.20 SQL quality pipelines & Dockerfile
├── frontend/                  # Streamlit Multi-Agent UI
├── postgres/                  # PostgreSQL transactional schema initialization
├── scripts/                   # Data mutator, Polaris bootstrap, and maintenance SQL
├── src/                       # Application source (security, mcp, agent, api)
├── tests/                     # Automated pytest test suites
└── trino/                     # Trino Iceberg catalog & coordinator configs
```

---

## Team & Credits

Developed as the course project for **Data Engineering (CSL4030) | IIT Jodhpur**.

* **Advaith Moholkar** (B23ES1005) - *Project Lead, Redpanda Streaming & Flink Quality Gate*
* **Debjit Ghorai** (B23ES1013) - *FastMCP Server, sqlglot AST Firewall & LangGraph Multi-Agent*
* **Aditya Jain** (B23ES1004) - *PostgreSQL 16 Operational WAL & Debezium CDC Pipeline*
* **Adithya Subhash** (B23ES1003) - *MinIO S3 Storage, Iceberg v2 MoR & Polaris REST Catalog*
