from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request

from ml.predict_eta import ETAPredictor
from serving.analytics import GoldAnalyticsClient
from serving.schemas import (
    ETAPredictionRequest,
    ETAPredictionResponse,
    HealthResponse,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    predictor = ETAPredictor()
    # Warm the Redis TCP connection pool on startup
    try:
        predictor.redis.ping()
    except Exception:
        pass

    analytics = GoldAnalyticsClient()

    app.state.predictor = predictor
    app.state.analytics = analytics
    try:
        yield
    finally:
        analytics.close()
        predictor.redis.close()


app = FastAPI(
    title="Dispatch ETA Lakehouse API",
    version="0.1.0",
    lifespan=lifespan,
)


@app.get("/health", response_model=HealthResponse)
def health(request: Request) -> HealthResponse:
    predictor: ETAPredictor = request.app.state.predictor
    try:
        redis_ok = bool(predictor.redis.ping())
    except Exception:
        redis_ok = False

    meta = predictor.metadata
    return HealthResponse(
        status="ok" if redis_ok else "degraded",
        redis_connected=redis_ok,
        model_delta_version=meta["delta_version"],
        model_trained_at_utc=meta["trained_at_utc"],
        feature_count=len(meta["feature_columns"]),
    )


@app.post("/predict/eta", response_model=ETAPredictionResponse)
def predict_eta(payload: ETAPredictionRequest, request: Request) -> ETAPredictionResponse:
    predictor: ETAPredictor = request.app.state.predictor
    result = predictor.predict(
        zone_id=payload.zone_id,
        dasher_id=payload.dasher_id,
        vehicle_type=payload.vehicle_type,
        cuisine_type=payload.cuisine_type,
        prep_time_baseline_mins=payload.prep_time_baseline_mins,
        total_amount=payload.total_amount,
        request_time=payload.request_time,
    )
    return ETAPredictionResponse(**result)


@app.get("/features/live/{zone_id}")
def get_live_zone_features(zone_id: str, request: Request) -> dict[str, Any]:
    """Inspect real-time zone supply/demand features directly from Redis."""
    predictor: ETAPredictor = request.app.state.predictor
    key = f"feature:zone:{zone_id}"
    pipe = predictor.redis.pipeline(transaction=False)
    pipe.hgetall(key)
    pipe.ttl(key)
    data, ttl = pipe.execute()

    if not data:
        raise HTTPException(status_code=404, detail=f"No live features cached for {zone_id}")
    return {"zone_id": zone_id, "ttl_seconds": ttl, "features": data}


@app.get("/analytics/zones/kpis")
def zone_daily_kpis(
    request: Request,
    zone_id: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=1000),
) -> list[dict[str, Any]]:
    analytics: GoldAnalyticsClient = request.app.state.analytics
    try:
        return analytics.get_zone_daily_kpis(zone_id=zone_id, limit=limit)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Gold query failed: {exc}") from exc


@app.get("/analytics/menu/performance")
def menu_performance(
    request: Request,
    limit: int = Query(default=50, ge=1, le=500),
) -> list[dict[str, Any]]:
    analytics: GoldAnalyticsClient = request.app.state.analytics
    try:
        return analytics.get_menu_item_performance(limit=limit)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Gold query failed: {exc}") from exc


@app.get("/analytics/orders/fulfillment")
def order_fulfillment(
    request: Request,
    zone_id: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=1000),
) -> list[dict[str, Any]]:
    analytics: GoldAnalyticsClient = request.app.state.analytics
    try:
        return analytics.get_order_fulfillment(zone_id=zone_id, limit=limit)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Gold query failed: {exc}") from exc