# databricks-etl-pipeline

Four-stage ETL pipeline (Bronze → Silver → Gold medallion architecture) on NYC Yellow Taxi data using Databricks Community Edition and Delta Lake. ~3 million trips processed through ingest, clean, transform, and aggregate stages. Delta Lake provides ACID transactions, time travel, schema enforcement, and OPTIMIZE. Pre-computed results served via FastAPI on Azure App Service.

**Live demo → [databricks-etl-xoc.azurewebsites.net](https://databricks-etl-xoc.azurewebsites.net)**
&nbsp;&nbsp;·&nbsp;&nbsp;
**API docs → [/docs](https://databricks-etl-xoc.azurewebsites.net/docs)**
&nbsp;&nbsp;·&nbsp;&nbsp;
**Notebook → [notebook.ipynb](notebook.ipynb)**

![Python 3.11](https://img.shields.io/badge/Python-3.11-blue)
![PySpark](https://img.shields.io/badge/PySpark-Databricks-orange)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-enabled-brightgreen)
![FastAPI](https://img.shields.io/badge/FastAPI-0.110-009688)
![Azure App Service](https://img.shields.io/badge/Azure-App_Service-0078D4)

---

## 0. Prerequisites

No local Spark or Java installation required. The pipeline runs on **Databricks Community Edition** — free, no credit card needed.

Sign up at: [community.cloud.databricks.com](https://community.cloud.databricks.com)

The API and tests run locally with Python only (`pip install -r requirements.txt`).

---

## 1. If you are cloning this repo

**Path A — Run the full pipeline on Databricks**
1. Sign up at [community.cloud.databricks.com](https://community.cloud.databricks.com)
2. Create a cluster: Runtime 13.x LTS, single node, auto-terminate 120 min
3. Import notebooks from `databricks_notebooks/` into your workspace
4. Run in order: `01_ingest.py` → `02_clean.py` → `03_transform.py` → `04_aggregate.py`
5. Run `delta_demo.py` for Delta Lake feature demonstrations
6. Download JSON results from `/tmp/nyctaxi_results/` to `outputs/`
7. Run `python visualise.py` to generate plots
8. Commit `outputs/` and `plots/` to your fork

**Path B — Run the API locally with pre-computed results (no Databricks needed)**
```bash
pip install -r requirements.txt
uvicorn main:app --reload
# Visit http://localhost:8000
```
The API will load results from `outputs/` if present, or return 503 with a helpful message.

**Path C — Deploy your own Azure instance**

Fork note: `AZURE_CREDENTIALS` is not inherited by forks. You will need to create your own service principal. See the CI/CD section below.

---

## 2. Project Structure

```
databricks-etl-pipeline/
├── config.py                      ← single source of truth for all constants
├── main.py                        ← FastAPI app — serves pre-computed results
├── visualise.py                   ← generate charts from outputs/ JSON
├── delta_demo.py                  ← Delta Lake demos — runs on Databricks
├── conftest.py
├── Dockerfile
├── startup.txt                    ← Azure App Service startup command
├── notebook.ipynb                 ← local architecture walkthrough
├── README.md
├── requirements.txt               ← no pyspark — API is Python-only
├── portfolio.yaml
├── .gitignore
├── .github/
│   └── workflows/
│       └── ci.yml                 ← test + deploy (no Java needed)
├── databricks_notebooks/
│   ├── 01_ingest.py               ← Bronze: raw Parquet → Delta
│   ├── 02_clean.py                ← Clean: apply data quality rules
│   ├── 03_transform.py            ← Silver: derive business columns
│   ├── 04_aggregate.py            ← Gold: compute metrics + JSON export
│   └── html/                      ← exported HTML notebooks (post-run)
├── templates/
│   └── index.html                 ← tabbed dashboard (Chart.js)
├── tests/
│   └── test_api.py
├── outputs/                       ← committed after Databricks run
│   ├── hourly_demand.json
│   ├── payment_breakdown.json
│   ├── airport_trips.json
│   ├── daily_summary.json
│   ├── speed_by_hour.json
│   ├── top_pickup_zones.json
│   └── pipeline_summary.json
├── plots/                         ← committed after running visualise.py
└── data/                          ← gitignored
```

---

## 3. The Medallion Architecture

| Layer | Delta Path | Contents |
|---|---|---|
| Bronze | `/tmp/nyctaxi_delta/raw` | Raw ingested Parquet, as-is |
| Silver | `/tmp/nyctaxi_delta/clean` → `/silver` | Cleaned, enriched with derived columns |
| Gold | `/tmp/nyctaxi_delta/gold/*` | Aggregated business metrics |

Each layer is a separate Delta table. If a downstream stage has a bug, re-run from the appropriate upstream layer — no re-ingestion required.

---

## 4. Delta Lake Features

| Feature | What it does | Where demonstrated |
|---|---|---|
| ACID transactions | Atomic writes — readers always see a consistent snapshot | All four notebooks |
| Time travel | Query any historical version: `option('versionAsOf', 0)` | `delta_demo.py` |
| Schema enforcement | Rejects writes that don't match the table schema | `delta_demo.py` |
| OPTIMIZE + ZORDER | Compacts small files; co-locates data by column for faster queries | `delta_demo.py` |

---

## 5. The Pipeline

| Stage | Notebook | Input | Output | Key step |
|---|---|---|---|---|
| 1 — Ingest | `01_ingest.py` | Raw CSV | Bronze Delta | Read Dec 2019 (most recent in dataset) |
| 2 — Clean | `02_clean.py` | Bronze Delta | Clean Delta | Apply distance/fare/duration bounds |
| 3 — Transform | `03_transform.py` | Clean Delta | Silver Delta | Add hour, day, speed_mph, tip_pct |
| 4 — Aggregate | `04_aggregate.py` | Silver Delta | Gold Delta + JSON | 6 aggregations exported |

Row counts: TBD — populate after running on Databricks.

---

## 6. Key Findings from the NYC Taxi Analysis

*TBD — populate after running the pipeline.*

- **Demand:** TBD — peak hours and overnight trough
- **Payment:** TBD — credit card vs cash split, average tip percentage
- **Airport:** TBD — JFK vs Newark fare and distance comparison
- **Speed:** TBD — rush hour slowdown magnitude
- **Data quality:** TBD — retention rate and primary drop reasons

---

## 7. How This Extends pyspark-local-pipeline

| Aspect | pyspark-local-pipeline | databricks-etl-pipeline |
|---|---|---|
| Execution | `local[*]` — single machine | Databricks managed cluster |
| Storage format | Parquet | Delta Lake (ACID, time travel, schema enforcement) |
| Architecture pattern | Script-based | Bronze → Silver → Gold medallion |
| Data quality | Basic cleaning | Explicit thresholds + retention reporting |
| Feature demonstrations | Local benchmark | Time travel, schema enforcement, OPTIMIZE |
| Deployment | Docker on Azure | Python-only serving layer on Azure |

The PySpark API is identical between the two projects — only the execution environment and storage layer change.

---

## 8. API Reference

| Endpoint | Method | Description |
|---|---|---|
| `/` | GET | Dashboard (tabbed Chart.js interface) |
| `/health` | GET | Health check — `results_loaded` flag |
| `/api/hourly-demand` | GET | Trips by hour of day |
| `/api/payment-breakdown` | GET | Payment type distribution + avg fare |
| `/api/airport-trips` | GET | JFK vs Newark comparison |
| `/api/daily-summary` | GET | Trips + fare by day of week |
| `/api/speed-by-hour` | GET | Avg + median speed by hour |
| `/api/top-pickup-zones` | GET | Top 20 pickup location IDs |
| `/api/pipeline-summary` | GET | Row counts, retention rate, findings |
| `/plots/{filename}` | GET | Serve plot images |
| `/docs` | GET | Auto-generated OpenAPI docs |

---

## 9. Deployment

**Create the App Service:**
```bash
az group create --name databricks-etl-rg --location westeurope
az appservice plan create --name databricks-etl-plan \
  --resource-group databricks-etl-rg --sku B1 --is-linux
# Scale to F1 via portal after creation
az webapp create --name databricks-etl-xoc \
  --resource-group databricks-etl-rg \
  --plan databricks-etl-plan \
  --runtime "PYTHON:3.11"
az webapp config set --name databricks-etl-xoc \
  --resource-group databricks-etl-rg \
  --startup-file "gunicorn main:app --workers 1 --worker-class uvicorn.workers.UvicornWorker --bind 0.0.0.0:8000 --timeout 600"
az webapp config appsettings set --name databricks-etl-xoc \
  --resource-group databricks-etl-rg \
  --settings SCM_DO_BUILD_DURING_DEPLOYMENT=true
```

**Manual deploy (use curl, not `az webapp deploy` — hangs on F1):**
```bash
zip -rq deploy.zip \
  main.py visualise.py config.py \
  requirements.txt startup.txt outputs/ plots/ templates/
TOKEN=$(az account get-access-token --query accessToken -o tsv)
curl -X POST \
  "https://databricks-etl-xoc.scm.azurewebsites.net/api/zipdeploy" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/zip" \
  --data-binary @deploy.zip
```

---

## 10. CI/CD

Two jobs: `test` then `deploy`. No Java required — the API is Python-only.

The `deploy` job runs only on pushes to `main`. It uses `curl` to Kudu zipdeploy — not `az webapp deploy` (which hangs indefinitely on F1 free tier) and not `azure/webapps-deploy` (broken on Linux F1).

**One-time setup:**
```bash
az ad sp create-for-rbac \
  --name "databricks-etl-gh-actions" \
  --role contributor \
  --scopes /subscriptions/<sub-id>/resourceGroups/databricks-etl-rg \
  --sdk-auth | gh secret set AZURE_CREDENTIALS \
  --repo xavier-oc-programming/databricks-etl-pipeline
```

Fork note: `AZURE_CREDENTIALS` is scoped to my resource group and is not inherited by forks. You will need to create your own service principal and secret.

---

## 11. Design Decisions

**Why Databricks Community Edition over local Spark for this project**
The goal was to demonstrate a managed cloud platform, not just a local script. Databricks Community Edition provides the same runtime as production Azure Databricks — including Delta Lake, auto-cluster management, and collaborative notebooks — at no cost. Local PySpark can't demonstrate time travel or schema enforcement without additional setup.

**Why Delta Lake over plain Parquet**
Parquet is a storage format. Delta Lake is a transactional storage layer built on Parquet. The difference matters in production: Delta provides ACID guarantees (no partial writes), time travel (instant rollback of bad pipeline runs), schema enforcement (catches upstream changes before they corrupt downstream tables), and OPTIMIZE for file compaction. These are all demonstrated in `delta_demo.py`.

**Why the medallion architecture**
The Bronze → Silver → Gold pattern makes the pipeline reprocessable at any stage. If the cleaning logic changes, re-run from Bronze. If the aggregation changes, re-run from Silver. This is the architecture Accenture implements for enterprise data lakehouse migrations — each layer is an independent, queryable Delta table.

**Why the API serves pre-computed results**
Databricks Community Edition doesn't support always-on clusters or programmatic cluster management from outside the platform. The API is a serving layer only — it loads JSON results committed after the Databricks run. This keeps the container small (no Java, no PySpark) and the API fast to start.

**Why NYC Taxi over the Stack Overflow survey**
NYC Taxi is a canonical dataset for distributed data engineering — it's used in Databricks documentation and tutorials. ~3M rows in a single month is large enough to benefit from Spark (slow with pandas) but not so large that it exceeds the Community Edition cluster limits. The domain (transport analytics) has clear business metrics: demand patterns, payment behaviour, airport routes, speed analysis.

---

## 12. Databricks vs Local PySpark

| | Local PySpark | Databricks |
|---|---|---|
| Cluster management | Manual | Managed |
| Scaling | Single machine | Multi-node (paid tiers) |
| Delta Lake | Separate install | Built-in |
| Notebooks | Jupyter | Databricks collaborative |
| Cost | Hardware | Community Edition: free |
| Enterprise use | Prototyping | Production standard |

---

## 13. Dependencies

| Package | Version | Purpose |
|---|---|---|
| pandas | ≥2.0 | Local result loading and display |
| numpy | ≥1.24,<2.0 | Numerical operations |
| matplotlib | ≥3.7 | Plot generation |
| seaborn | ≥0.12 | Plot styling |
| plotly | ≥5.0 | Interactive charts |
| fastapi | ≥0.110 | REST API framework |
| uvicorn | ≥0.27 | ASGI server (local) |
| gunicorn | ≥21.0 | WSGI server (Azure) |
| pydantic | ≥2.0 | Request/response models |
| jupyter | ≥1.0 | Notebook support |
| pytest | ≥7.0 | API tests |
| httpx | ≥0.27 | Test client dependency |
| python-multipart | ≥0.0.9 | FastAPI form support |

`pyspark` is not in requirements.txt — the pipeline runs on Databricks which has PySpark pre-installed. The local serving layer is Python-only.
