from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class ETAPredictionRequest(BaseModel):
    zone_id: str = Field(..., examples=["zone_001"])
    dasher_id: str = Field(..., examples=["d_001"])
    vehicle_type: str = Field(..., examples=["scooter"])
    cuisine_type: str = Field(..., examples=["indian"])
    prep_time_baseline_mins: float = Field(..., ge=0.0, examples=[18.0])
    total_amount: float = Field(..., ge=0.0, examples=[42.5])
    request_time: datetime | None = Field(
        default=None,
        description="Optional ISO-8601 UTC timestamp; defaults to current UTC time.",
    )


class LatencyBreakdown(BaseModel):
    redis_fetch: float
    model_inference: float
    total: float


class CacheHits(BaseModel):
    zone: bool
    dasher: bool


class ETAPredictionResponse(BaseModel):
    predicted_delivery_mins: float
    latency_ms: LatencyBreakdown
    cache_hits: CacheHits
    model_delta_version: int
    features_used: dict[str, Any]


class HealthResponse(BaseModel):
    status: str
    redis_connected: bool
    model_delta_version: int
    model_trained_at_utc: str
    feature_count: int