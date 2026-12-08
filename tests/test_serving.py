"""serving/app.py via FastAPI's TestClient.

No Redis, no S3, no model file. `lifespan` is the only place that constructs
`ETAPredictor` and `GoldAnalyticsClient`, and it resolves both names from the
`serving.app` module at call time -- so monkeypatching them there replaces the real
dependencies while still exercising startup, shutdown and the route wiring for real.
These tests never request the `spark` fixture, so no JVM starts.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

import serving.app
from ml.features import FEATURE_COLUMNS
from serving.app import app

PREDICT_PAYLOAD = {
    "zone_id": "zone_001",
    "dasher_id": "d_001",
    "vehicle_type": "scooter",
    "cuisine_type": "indian",
    "prep_time_baseline_mins": 18.0,
    "total_amount": 42.5,
}

# Mirrors ETAPredictor.predict()'s real return shape (ml/predict_eta.py).
PREDICT_RESULT = {
    "predicted_delivery_mins": 18.6362,
    "latency_ms": {"redis_fetch": 1.204, "model_inference": 0.631, "total": 1.835},
    "cache_hits": {"zone": True, "dasher": True},
    "model_delta_version": 3,
    "features_used": {"zone_id": "zone_001", "hour": 12, "dasher_pings_15m": 7.0},
}

KPI_ROWS = [
    {
        "zone_id": "zone_001",
        "order_date": "2026-12-03",
        "total_orders": 140,
        "delivered_orders": 131,
        "avg_delivery_mins": 23.36,
    }
]
MENU_ROWS = [
    {"item_id": "mi_001", "item_name": "Lamb Rogan Josh", "units_sold": 58}
]
FULFILLMENT_ROWS = [
    {"order_id": "o_abc123", "zone_id": "zone_001", "final_status": "DELIVERED"}
]


@pytest.fixture
def fake_predictor() -> MagicMock:
    predictor = MagicMock(name="ETAPredictor")
    predictor.metadata = {
        "delta_version": 3,
        "trained_at_utc": "2026-12-03T16:05:11.482913+00:00",
        "feature_columns": list(FEATURE_COLUMNS),
    }
    predictor.redis.ping.return_value = True
    predictor.predict.return_value = dict(PREDICT_RESULT)
    return predictor


@pytest.fixture
def fake_analytics() -> MagicMock:
    analytics = MagicMock(name="GoldAnalyticsClient")
    analytics.get_zone_daily_kpis.return_value = list(KPI_ROWS)
    analytics.get_menu_item_performance.return_value = list(MENU_ROWS)
    analytics.get_order_fulfillment.return_value = list(FULFILLMENT_ROWS)
    return analytics


@pytest.fixture
def client(monkeypatch, fake_predictor, fake_analytics):
    monkeypatch.setattr(serving.app, "ETAPredictor", lambda *a, **kw: fake_predictor)
    monkeypatch.setattr(serving.app, "GoldAnalyticsClient", lambda *a, **kw: fake_analytics)
    with TestClient(app) as test_client:
        yield test_client


# --- GET /health --------------------------------------------------------------------


def test_health_reports_ok_when_redis_answers(client, fake_predictor):
    response = client.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["redis_connected"] is True
    assert body["model_delta_version"] == 3
    assert body["model_trained_at_utc"].startswith("2026-12-03T16:05")
    assert body["feature_count"] == len(FEATURE_COLUMNS) == 15


def test_health_reports_degraded_when_redis_is_down(client, fake_predictor):
    """A dead Redis must degrade, not 500 -- the model can still serve on defaults."""
    fake_predictor.redis.ping.side_effect = ConnectionError("Connection refused")

    response = client.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "degraded"
    assert body["redis_connected"] is False
    assert body["model_delta_version"] == 3, "model metadata is still reported"


def test_health_survives_a_redis_that_returns_falsey(client, fake_predictor):
    fake_predictor.redis.ping.return_value = False

    assert client.get("/health").json()["status"] == "degraded"


# --- POST /predict/eta --------------------------------------------------------------


def test_predict_eta_returns_the_full_response_contract(client, fake_predictor):
    response = client.post("/predict/eta", json=PREDICT_PAYLOAD)

    assert response.status_code == 200
    body = response.json()
    assert body["predicted_delivery_mins"] == pytest.approx(18.6362)
    assert body["latency_ms"] == PREDICT_RESULT["latency_ms"]
    assert body["cache_hits"] == {"zone": True, "dasher": True}
    assert body["model_delta_version"] == 3
    assert body["features_used"]["zone_id"] == "zone_001"


def test_predict_eta_forwards_every_field_to_the_predictor(client, fake_predictor):
    client.post("/predict/eta", json={**PREDICT_PAYLOAD, "request_time": "2026-12-03T12:00:00Z"})

    kwargs = fake_predictor.predict.call_args.kwargs
    assert kwargs["zone_id"] == "zone_001"
    assert kwargs["dasher_id"] == "d_001"
    assert kwargs["vehicle_type"] == "scooter"
    assert kwargs["cuisine_type"] == "indian"
    assert kwargs["prep_time_baseline_mins"] == 18.0
    assert kwargs["total_amount"] == 42.5
    assert kwargs["request_time"] is not None


def test_predict_eta_defaults_request_time_to_none(client, fake_predictor):
    client.post("/predict/eta", json=PREDICT_PAYLOAD)

    assert fake_predictor.predict.call_args.kwargs["request_time"] is None


@pytest.mark.parametrize(
    "mutation, reason",
    [
        ({"prep_time_baseline_mins": -1.0}, "ge=0.0 on prep baseline"),
        ({"total_amount": -0.01}, "ge=0.0 on amount"),
        ({"zone_id": None}, "zone_id is required"),
    ],
)
def test_predict_eta_rejects_invalid_payloads(client, mutation, reason):
    response = client.post("/predict/eta", json={**PREDICT_PAYLOAD, **mutation})

    assert response.status_code == 422, reason


def test_predict_eta_rejects_a_missing_required_field(client, fake_predictor):
    payload = {k: v for k, v in PREDICT_PAYLOAD.items() if k != "dasher_id"}

    response = client.post("/predict/eta", json=payload)

    assert response.status_code == 422
    assert any(err["loc"] == ["body", "dasher_id"] for err in response.json()["detail"])
    fake_predictor.predict.assert_not_called()


# --- GET /features/live/{zone_id} ---------------------------------------------------


def test_live_features_returns_the_cached_hash(client, fake_predictor):
    fake_predictor.redis.pipeline.return_value.execute.return_value = [
        {"zone_active_dashers_15m": "6", "zone_utilization_rate_15m": "0.6667"},
        300,
    ]

    response = client.get("/features/live/zone_001")

    assert response.status_code == 200
    body = response.json()
    assert body["zone_id"] == "zone_001"
    assert body["ttl_seconds"] == 300
    assert body["features"]["zone_active_dashers_15m"] == "6"


def test_live_features_404s_on_a_cache_miss(client, fake_predictor):
    """Empty hash plus Redis' -2 ("no such key") must become a 404, not an empty 200."""
    fake_predictor.redis.pipeline.return_value.execute.return_value = [{}, -2]

    response = client.get("/features/live/zone_999")

    assert response.status_code == 404
    assert "zone_999" in response.json()["detail"]


def test_live_features_uses_the_contract_key_and_no_transaction(client, fake_predictor):
    fake_predictor.redis.pipeline.return_value.execute.return_value = [{"a": "1"}, 60]

    client.get("/features/live/zone_002")

    fake_predictor.redis.pipeline.assert_called_once_with(transaction=False)
    pipe = fake_predictor.redis.pipeline.return_value
    pipe.hgetall.assert_called_once_with("feature:zone:zone_002")
    pipe.ttl.assert_called_once_with("feature:zone:zone_002")


# --- GET /analytics/* ---------------------------------------------------------------


def test_zone_kpis_returns_rows(client, fake_analytics):
    response = client.get("/analytics/zones/kpis")

    assert response.status_code == 200
    assert response.json() == KPI_ROWS
    fake_analytics.get_zone_daily_kpis.assert_called_once_with(zone_id=None, limit=100)


def test_zone_kpis_passes_filters_through(client, fake_analytics):
    client.get("/analytics/zones/kpis", params={"zone_id": "zone_002", "limit": 5})

    fake_analytics.get_zone_daily_kpis.assert_called_once_with(zone_id="zone_002", limit=5)


def test_zone_kpis_503s_when_the_gold_query_fails(client, fake_analytics):
    """A SeaweedFS/Delta failure is unavailability, not a 500."""
    fake_analytics.get_zone_daily_kpis.side_effect = RuntimeError("delta_scan: IO error")

    response = client.get("/analytics/zones/kpis")

    assert response.status_code == 503
    assert "Gold query failed" in response.json()["detail"]
    assert "delta_scan: IO error" in response.json()["detail"]


def test_menu_performance_returns_rows(client, fake_analytics):
    response = client.get("/analytics/menu/performance")

    assert response.status_code == 200
    assert response.json() == MENU_ROWS
    fake_analytics.get_menu_item_performance.assert_called_once_with(limit=50)


def test_menu_performance_503s_when_the_gold_query_fails(client, fake_analytics):
    fake_analytics.get_menu_item_performance.side_effect = RuntimeError("no such table")

    response = client.get("/analytics/menu/performance")

    assert response.status_code == 503
    assert "Gold query failed" in response.json()["detail"]


def test_order_fulfillment_returns_rows(client, fake_analytics):
    response = client.get("/analytics/orders/fulfillment")

    assert response.status_code == 200
    assert response.json() == FULFILLMENT_ROWS
    fake_analytics.get_order_fulfillment.assert_called_once_with(zone_id=None, limit=100)


def test_order_fulfillment_503s_when_the_gold_query_fails(client, fake_analytics):
    fake_analytics.get_order_fulfillment.side_effect = RuntimeError("connection refused")

    response = client.get("/analytics/orders/fulfillment")

    assert response.status_code == 503
    assert "Gold query failed" in response.json()["detail"]


@pytest.mark.parametrize(
    "path, params",
    [
        ("/analytics/zones/kpis", {"limit": 0}),
        ("/analytics/zones/kpis", {"limit": 1001}),
        ("/analytics/menu/performance", {"limit": 501}),
        ("/analytics/orders/fulfillment", {"limit": 0}),
    ],
)
def test_analytics_limit_bounds_are_enforced(client, path, params):
    assert client.get(path, params=params).status_code == 422


# --- lifespan -----------------------------------------------------------------------


def test_lifespan_builds_and_tears_down_both_dependencies(
    monkeypatch, fake_predictor, fake_analytics
):
    monkeypatch.setattr(serving.app, "ETAPredictor", lambda *a, **kw: fake_predictor)
    monkeypatch.setattr(serving.app, "GoldAnalyticsClient", lambda *a, **kw: fake_analytics)

    with TestClient(app) as test_client:
        assert test_client.app.state.predictor is fake_predictor
        assert test_client.app.state.analytics is fake_analytics
        fake_predictor.redis.ping.assert_called()  # pool warmed on startup

    fake_analytics.close.assert_called_once()
    fake_predictor.redis.close.assert_called_once()


def test_lifespan_starts_even_if_the_startup_ping_fails(
    monkeypatch, fake_predictor, fake_analytics
):
    """Redis being down at boot must not prevent the app from serving."""
    fake_predictor.redis.ping.side_effect = ConnectionError("Connection refused")
    monkeypatch.setattr(serving.app, "ETAPredictor", lambda *a, **kw: fake_predictor)
    monkeypatch.setattr(serving.app, "GoldAnalyticsClient", lambda *a, **kw: fake_analytics)

    with TestClient(app) as test_client:
        assert test_client.get("/health").json()["status"] == "degraded"
