# This API serves pre-computed pipeline results from outputs/.
# The pipeline runs on Databricks Community Edition — not locally.
# After running all four notebooks on Databricks, download the JSON
# results from /tmp/nyctaxi_results/ and commit them to outputs/.
# The FastAPI app then serves those results without requiring Databricks.

import json
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, FileResponse
from pydantic import BaseModel

app = FastAPI(
    title="NYC Taxi ETL Pipeline — Databricks + Delta Lake",
    description=(
        "Pre-computed results from a four-stage PySpark ETL pipeline run on "
        "Databricks Community Edition. Bronze → Silver → Gold medallion architecture. "
        "Delta Lake for ACID transactions, time travel, and schema enforcement."
    ),
    version="1.0.0",
)

OUTPUTS_DIR = Path("outputs")
PLOTS_DIR = Path("plots")

PIPELINE_STAGES = ["Bronze (raw)", "Silver (clean)", "Gold (aggregated)"]

_results: dict = {}


def _load_results() -> None:
    for json_file in OUTPUTS_DIR.glob("*.json"):
        with open(json_file) as f:
            _results[json_file.stem] = json.load(f)


if OUTPUTS_DIR.exists():
    _load_results()

RESULTS_LOADED = bool(_results)


class HealthResponse(BaseModel):
    status: str
    results_loaded: bool
    dataset: str
    pipeline_stages: list[str]


def _get_result(key: str):
    if key not in _results:
        raise HTTPException(
            status_code=503,
            detail=(
                f"Results not available. Run the Databricks pipeline notebooks, "
                f"download JSON outputs from /tmp/nyctaxi_results/, "
                f"and commit them to outputs/."
            ),
        )
    return _results[key]


@app.get("/", response_class=HTMLResponse)
def index():
    html_path = Path("templates/index.html")
    if not html_path.exists():
        raise HTTPException(status_code=404, detail="Dashboard not found.")
    return HTMLResponse(html_path.read_text())


@app.get("/health", response_model=HealthResponse)
def health():
    return HealthResponse(
        status="ok",
        results_loaded=RESULTS_LOADED,
        dataset="NYC Yellow Taxi — December 2019",
        pipeline_stages=PIPELINE_STAGES,
    )


@app.get("/api/hourly-demand")
def hourly_demand():
    return _get_result("hourly_demand")


@app.get("/api/payment-breakdown")
def payment_breakdown():
    return _get_result("payment_breakdown")


@app.get("/api/airport-trips")
def airport_trips():
    return _get_result("airport_trips")


@app.get("/api/daily-summary")
def daily_summary():
    return _get_result("daily_summary")


@app.get("/api/speed-by-hour")
def speed_by_hour():
    return _get_result("speed_by_hour")


@app.get("/api/top-pickup-zones")
def top_pickup_zones():
    return _get_result("top_pickup_zones")


@app.get("/api/pipeline-summary")
def pipeline_summary():
    if "pipeline_summary" in _results:
        return _results["pipeline_summary"]
    return {
        "dataset": "NYC Yellow Taxi — December 2019",
        "rows_raw": None,
        "rows_clean": None,
        "retention_rate": None,
        "pipeline_stages": PIPELINE_STAGES,
        "delta_features_used": [
            "ACID transactions",
            "time travel",
            "schema enforcement",
            "OPTIMIZE",
        ],
        "platform": "Databricks Community Edition",
        "key_findings": ["Run the Databricks pipeline to populate findings."],
    }


@app.get("/plots/{filename}")
def serve_plot(filename: str):
    plot_path = PLOTS_DIR / filename
    if not plot_path.exists():
        raise HTTPException(status_code=404, detail=f"Plot '{filename}' not found.")
    return FileResponse(plot_path)
