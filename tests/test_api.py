from fastapi.testclient import TestClient
from main import app

client = TestClient(app)


def test_health():
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    assert "results_loaded" in data


def test_pipeline_summary():
    response = client.get("/api/pipeline-summary")
    assert response.status_code == 200


def test_hourly_demand():
    response = client.get("/api/hourly-demand")
    assert response.status_code in (200, 503)


def test_payment_breakdown():
    response = client.get("/api/payment-breakdown")
    assert response.status_code in (200, 503)


def test_daily_summary():
    response = client.get("/api/daily-summary")
    assert response.status_code in (200, 503)


def test_speed_by_hour():
    response = client.get("/api/speed-by-hour")
    assert response.status_code in (200, 503)
