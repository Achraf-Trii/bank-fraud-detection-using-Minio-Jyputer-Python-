# FraudGuard — Big Data & AI

**An end-to-end banking fraud detection and analytics platform built with Python, Apache Spark, machine learning, a Medallion data lake, and Power BI.**

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.5-E25A1C?logo=apachespark&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-PBIP-F2C811?logo=powerbi&logoColor=black)
![License](https://img.shields.io/badge/License-MIT%20(proposed)-green)
![Data](https://img.shields.io/badge/Data-Synthetic-lightgrey)

FraudGuard simulates banking transactions, cleans and transforms them, identifies suspicious behavior using rules and supervised learning, and exposes the results to analysts through SQL, REST APIs, Streamlit and Power BI.

> Academic and portfolio project. All data is synthetic. An alert is a case for investigation, not a confirmed fraud. The system is not validated for live banking decisions.

![FraudGuard Power BI overview](docs/screenshots/01-overview.webp)

## Contents

- [Key features](#key-features)
- [Architecture](#architecture)
- [Reference results](#reference-results)
- [Power BI dashboard](#power-bi-dashboard)
- [Quick start with Docker](#quick-start-with-docker)
- [Run without Docker](#run-without-docker)
- [REST API and SQL](#rest-api-and-sql)
- [Repository structure](#repository-structure)
- [Testing and validation](#testing-and-validation)
- [Limitations and roadmap](#limitations-and-roadmap)
- [License](#license)

## Key features

- Synthetic transaction generation, including injected invalid rows and duplicates to exercise data-quality checks.
- Bronze, Silver and Gold layers with CSV and Parquet storage; Apache Spark ETL, with a lightweight pandas alternative.
- Three fraud detection strategies: business rules, a histogram gradient boosting classifier (scikit-learn), and a hybrid risk score.
- Chronological training, validation and test splits; threshold selected on validation rather than test data.
- Risk levels and human-readable alert reasons; critically flagged cases can be prioritized for review.
- Versioned MinIO run archives and a PostgreSQL analytics warehouse refreshed by the pipeline.
- Streamlit operational dashboard, FastAPI endpoints and a four-page editable Power BI report.
- Docker Compose orchestration, Jupyter notebook, SQL examples and regression tests.

## Architecture

```mermaid
flowchart TD
    G["Synthetic transaction generator"] --> B["BRONZE · raw CSV"]
    B --> ETL["Spark / pandas · clean, validate, deduplicate"]
    ETL --> S["SILVER · validated Parquet"]
    S --> ML["Feature engineering · rules + scikit-learn"]
    ML --> GO["GOLD · scored transactions, alerts, evaluation, KPIs"]
    B --> LAKE["MinIO · versioned S3-compatible archives"]
    S --> LAKE
    GO --> LAKE
    GO --> DB["PostgreSQL · analytic tables and views"]
    DB --> BI["Power BI · interactive reports"]
    GO --> WEB["Streamlit · dashboard"]
    GO --> API["FastAPI · REST API"]
```

The pipeline stages its files locally before publishing each run to MinIO. PostgreSQL contains the latest Gold data, while MinIO retains separate run prefixes under `fraud-lake/runs/<run_id>/`. The API and Streamlit read local Gold files; Power BI imports PostgreSQL data. This is a **batch** architecture, not a streaming or distributed production deployment.

| Component | Technology | Responsibility |
|---|---|---|
| Generation | Python / NumPy | Create repeatable fictitious bank transactions |
| Processing | PySpark / pandas | Data quality, transformation and Parquet output |
| Detection | scikit-learn | Train and evaluate classification; combine with rules |
| Data lake | MinIO | Retain Bronze, Silver and Gold run artifacts |
| Data warehouse | PostgreSQL | Queryable transactions, daily KPIs, model evaluation |
| Service | FastAPI | Retrieve health, KPIs and paginated alerts |
| Dashboards | Streamlit / Power BI | Risk monitoring, comparison and investigation |
| Local infrastructure | Docker Compose | Build and coordinate services |
| Exploration | JupyterLab | Inspect each stage interactively |

## Reference results

### Data quality and alert volume

| Indicator | Reference run |
|---|---:|
| Raw Bronze rows | 100,700 |
| Invalid rows removed | 200 |
| Duplicate rows removed | 500 |
| Clean Silver transactions | 100,000 |
| Simulated positive fraud labels | 4,869 |
| Flagged transactions | 4,114 |
| Alert rate | 4.114% |
| Critical alerts | 3,069 |
| High-risk alerts | 1,045 |
| Flagged transaction amount | ~€12.90M |

Flagged volume and amount are not confirmed losses or prevented losses. Alert totals are across the scored dataset, while the following model evaluation uses only the held-out test period.

### Model comparison

Chronological split: **60,000 training**, **20,000 validation**, **20,000 test** transactions; reference ML threshold: **0.35**. The test set includes 978 synthetic fraud labels.

| Strategy | Precision | Recall | F1 | ROC-AUC | False positives | False negatives |
|---|---:|---:|---:|---:|---:|---:|
| Business rules | 38.97% | 71.88% | 50.54% | 0.836 | 1,101 | 275 |
| Machine learning | **77.23%** | 57.57% | **65.96%** | **0.950** | **166** | 415 |
| Hybrid | 72.70% | 59.92% | 65.70% | 0.948 | 220 | 392 |

Rules recover more simulated fraud cases but create more false positives. The ML strategy achieves the highest precision and F1 on this synthetic test; the hybrid increases recall compared with ML at the cost of additional false positives. ROC-AUC measures ranking quality, not the percentage of frauds detected.

See the original [benchmark exports](docs/results/) for exact values. The user's Spark run reproduced the clean count, alert count, and rounded metrics. Dependency changes may affect reproduction. No real-world performance claim is made.

## Power BI dashboard

The four screenshots below are from the user's actual Power BI Desktop report. The project includes the editable [PBIP report and semantic model](powerbi/), not a binary PBIX or imported dataset cache.

| Page | Purpose |
|---|---|
| 01 — Overview | Volume, alert rate, flagged amount, trends and filters |
| 02 — Alert analysis | Severity, alert reasons, transaction types and channels |
| 03 — AI performance | Precision, recall, F1, ROC-AUC and classification errors |
| 04 — Investigation | Ranked transaction-level review queue |

### 02 — Alert analysis
![Alert analysis](docs/screenshots/02-alert-analysis.webp)

### 03 — AI performance
![AI performance](docs/screenshots/03-ai-performance.webp)

The original capture shows an empty detail table on this page. In this pack, its bindings were changed to the evaluation table's original columns. Charts were preserved. The revised visual still needs a Windows Desktop verification.

### 04 — Investigation
![Investigation](docs/screenshots/04-investigation.webp)

### Connect the report

1. Complete the Docker quick start and wait for PostgreSQL publication to finish.
2. Open `powerbi/FraudGuard.pbip` in Power BI Desktop on Windows.
3. If necessary, enable PBIP and enhanced PBIR in Options > Preview features and restart Desktop.
4. Select **Home > Refresh**; choose database authentication with the following settings:

   | Setting | Value |
   |---|---|
   | Server | `localhost:5433` |
   | Database | `fraudguard` |
   | Username | `POSTGRES_USER` from your private `.env` |
   | Password | `POSTGRES_PASSWORD` from your private `.env` |

5. Validate the four pages and their filters. If you need a standalone binary report, choose **File > Save as > Power BI Desktop (*.pbix)**. Do not commit the imported binary if it contains sensitive data.

The report includes date relationships, a separate model-evaluation table, DAX measures and a consistent theme. See [Power BI instructions](powerbi/README.md).

## Quick start with Docker

**Prerequisites:** Docker Desktop or Docker Engine with Compose v2, a running Docker daemon, available local ports and sufficient RAM/disk for Python and Spark. Power BI Desktop is optional.

Extract the ZIP, then open a terminal inside the `FraudGuard-BigData-AI` directory (where `docker-compose.yml` is located).

### 1. Configure private credentials

Windows CMD:

```cmd
copy .env.example .env
notepad .env
```

Linux/macOS:

```bash
cp .env.example .env
```

Set your own `MINIO_ROOT_PASSWORD` (at least eight characters) and `POSTGRES_PASSWORD` in `.env`. Do not commit that file. The supplied example has empty password fields, so Compose intentionally refuses to start until they are filled.

If reusing an existing PostgreSQL volume, use its existing credentials: changing `.env` does not reset database users or passwords.

### 2. Build the Spark/Python image

```bash
docker compose --profile jobs build pipeline
```

The Dockerfile installs Python 3.11, Java 17, PySpark 3.5.5 and the application dependencies.

### 3. Start the infrastructure

```bash
docker compose up -d minio postgres dashboard api
docker compose ps
```

MinIO uses a pinned historical release tag by default. If your registry does not provide it, set `MINIO_IMAGE` in `.env` to an accessible, trusted compatible image or local tag. The exact registry availability was not retested in this pack.

### 4. Execute the pipeline

```bash
docker compose run --rm pipeline
```

This generates 100,000 clean transactions by default, trains/evaluates the detector, writes Gold output, creates the MinIO bucket if needed, and loads PostgreSQL tables and views. The pipeline container exits when finished; the infrastructure stays running.

For a smaller demonstration:

```bash
docker compose run --rm pipeline python run_pipeline.py --transactions 10000 --engine spark --publish
```

Wait for the final Gold message before refreshing the dashboards. Initial Spark startup can take some time; the native Hadoop library warning alone does not imply failure.

### 5. Open the services

| Service | Local address |
|---|---|
| Streamlit | http://localhost:8501 |
| FastAPI Swagger | http://localhost:8000/docs |
| MinIO console | http://localhost:9001 |
| MinIO S3 API | http://localhost:9000 |
| PostgreSQL / Power BI | localhost:5433 |
| Optional JupyterLab | http://localhost:8888 |

MinIO console credentials are the `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` from `.env`.

Optional notebook:

```bash
docker compose --profile notebook up -d jupyter
docker compose logs jupyter
```

Use the token printed by Jupyter in the logs, and open `notebooks/01_pipeline_fraudguard.ipynb`.

### 6. Stop the services

```bash
docker compose --profile notebook down
```

Named volumes retain MinIO and PostgreSQL contents. Avoid `down -v` unless you intentionally want to delete those volumes.

## Run without Docker

Use Python 3.11 or 3.12 in a virtual environment:

```bash
python -m venv .venv
```

Activate it with `.venv\Scripts\activate` (Windows CMD) or `source .venv/bin/activate` (Linux/macOS), then:

```bash
python -m pip install -r requirements.txt
python run_pipeline.py --engine pandas
streamlit run dashboard.py
```

To start the API in another terminal:

```bash
uvicorn api:app --host 127.0.0.1 --port 8000
```

This lightweight mode does not publish to PostgreSQL/MinIO unless you configure and request publication separately. Use Docker for the full Power BI workflow.

## REST API and SQL

| Method | Endpoint | Description |
|---|---|---|
| GET | `/health` | API status and Gold data availability |
| GET | `/kpis` | Latest summary and test metrics |
| GET | `/alerts?limite=20&offset=0` | Paginated alerts, ordered by risk |
| GET | `/alerts?niveau=CRITIQUE&canal=WEB` | Filter by severity/channel |

Examples:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/kpis
curl "http://localhost:8000/alerts?niveau=CRITIQUE&limite=5"
```

The API is intentionally local and does not implement production authentication.

Connect to PostgreSQL (default username shown; substitute your configured username if changed):

```bash
docker compose exec postgres psql -U fraudguard -d fraudguard
```

```sql
SELECT COUNT(*) FROM transactions;
SELECT * FROM evaluation ORDER BY f1 DESC;
SELECT * FROM v_kpi_canal;
SELECT * FROM v_alertes ORDER BY score_risque DESC LIMIT 10;
```

The `transactions` table contains the scored facts; `evaluation` contains held-out model metrics; `kpi_journaliers` contains daily aggregates. See [schema](sql/schema.sql) and [example queries](sql/analyses.sql).

## Repository structure

```text
FraudGuard-BigData-AI/
├── .github/workflows/tests.yml   # Automated test workflow
├── .env.example                 # Configuration template, no secrets
├── .gitignore
├── .dockerignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── requirements-docker.txt
├── generate_data.py             # Bronze ingestion
├── clean_data.py                # Silver ETL
├── fraud_detection.py           # Gold scoring and evaluation
├── publish_data.py              # MinIO + PostgreSQL
├── run_pipeline.py              # Pipeline orchestration
├── api.py                       # REST service
├── dashboard.py                 # Streamlit app
├── data/                        # Ignored generated data
├── notebooks/                   # Reproducible exploration
├── sql/                         # Warehouse schema and analysis
├── powerbi/                     # Editable PBIP, DAX and themes
├── docs/
│   ├── screenshots/            # Four original Power BI captures
│   └── results/                # Lightweight reference evidence
├── tests/
├── LICENSE
└── README.md
```

Large generated datasets, model binaries, credentials and Power BI caches are intentionally excluded. Python source comments retain the original French language.

## Testing and validation

```bash
python -m unittest discover -s tests -v
```

Testing includes chronological partition checks, valid balances, unique IDs, risk score bounds and confusion-matrix totals. The GitHub Actions workflow runs the CPU-based test suite on pushes and pull requests when the repository is published.

See [validation notes](tests/validation.md) for checks completed and remaining platform-specific tests.

## Limitations and roadmap

- Batch execution only. Kafka and Airflow are potential future extensions, not included or required.
- Spark runs locally; ML runs in scikit-learn on a single machine.
- The synthetic dataset and injected fraud scenarios do not represent a real bank population.
- Train/validation/test partitions are evaluated chronologically; the operational demonstration scores all transactions, including those used for training.
- No production access control, TLS, audit system, monitoring or model-drift management. Local ports bind to loopback.
- Future work could add streaming ingestion, scheduled orchestration, model registry and drift monitoring, richer fraud scenarios, and blinded real-data evaluation.

## License

The included [MIT License](LICENSE) is proposed for release. The project owner should confirm ownership, the copyright notice and the intended license before publishing. Third-party dependencies retain their respective licenses.
