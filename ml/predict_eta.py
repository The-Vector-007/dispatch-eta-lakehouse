import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pandas as pd
import redis

from ml.features import (
    REDIS_COUNT_DEFAULTS,
    REDIS_RATIO_FEATURES,
    build_feature_vector,
    parse_redis_float,
    spark_dayofweek,
)

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
ARTIFACT_DIR = Path(os.getenv("ML_ARTIFACT_DIR", "ml/artifacts"))

class ETAPredictor:
    def __init__(
        self,
        artifact_dir: Path = ARTIFACT_DIR,
        redis_host: str = REDIS_HOST,
        redis_port: int = REDIS_PORT,
    ) -> None:
        model_path = artifact_dir / "eta_model.txt"
        metadata_path = artifact_dir / "metadata.json"

        if not model_path.exists() or not metadata_path.exists():
            raise FileNotFoundError(
                f"Model artifacts missing in {artifact_dir}. Run `python -m ml.train_eta` first."
            )

        self.booster = lgb.Booster(model_file=str(model_path))
        self.metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        self.category_vocab: dict[str, list[str]] = self.metadata["category_vocab"]
        
        pool = redis.ConnectionPool(
            host=redis_host,
            port=redis_port,
            decode_responses=True,
            socket_timeout=1.0,
            max_connections=32,
        )
        self.redis = redis.Redis(connection_pool=pool)
    
    def fetch_online_features(
        self, zone_id: str, dasher_id: str
    ) -> tuple[dict[str, str], dict[str, str], float]:
        t0 = time.perf_counter()
        pipe = self.redis.pipeline(transaction=False)
        pipe.hgetall(f"feature:zone:{zone_id}")
        pipe.hgetall(f"feature:dasher:{dasher_id}")
        zone_hash, dasher_hash = pipe.execute()
        redis_ms = (time.perf_counter() - t0) * 1000.0
        return zone_hash, dasher_hash, redis_ms
    
    def predict(
        self,
        *,
        zone_id: str,
        dasher_id: str,
        vehicle_type: str,
        cuisine_type: str,
        prep_time_baseline_mins: float,
        total_amount: float,
        request_time: datetime | None = None,
    ) -> dict[str, Any]:
        ts = (request_time or datetime.now(timezone.utc)).astimezone(timezone.utc)
        zone_hash, dasher_hash, redis_ms = self.fetch_online_features(zone_id, dasher_id)

        merged_redis = {**zone_hash, **dasher_hash}
        row: dict[str, Any] = {
            "zone_id": zone_id,
            "vehicle_type": vehicle_type,
            "cuisine_type": cuisine_type,
            "prep_time_baseline_mins": prep_time_baseline_mins,
            "total_amount": total_amount,
            "hour": ts.hour,
            "day_of_week": spark_dayofweek(ts),
        }
        
        for feat, default_val in REDIS_COUNT_DEFAULTS.items():
            row[feat] = parse_redis_float(merged_redis.get(feat), default=default_val)

        for feat in REDIS_RATIO_FEATURES:
            row[feat] = parse_redis_float(merged_redis.get(feat), default=np.nan)
            
        t1 = time.perf_counter()
        X = build_feature_vector(row, category_vocab=self.category_vocab)
        raw_pred = float(self.booster.predict(X)[0])
        predicted_mins = round(max(0.0, raw_pred), 4)
        inference_ms = (time.perf_counter() - t1) * 1000.0
        
        return {
            "predicted_delivery_mins": predicted_mins,
            "latency_ms": {
                "redis_fetch": round(redis_ms, 3),
                "model_inference": round(inference_ms, 3),
                "total": round(redis_ms + inference_ms, 3),
            },
            "cache_hits": {
                "zone": bool(zone_hash),
                "dasher": bool(dasher_hash),
            },
            "model_delta_version": self.metadata["delta_version"],
            "features_used": {
                k: (None if isinstance(v, float) and np.isnan(v) else v)
                for k, v in row.items()
            },
        }

def main() -> None:
    parser = argparse.ArgumentParser(description="Live ETA prediction using Redis online features.")
    parser.add_argument("--zone", required=True, help="Zone ID (e.g. zone_001)")
    parser.add_argument("--dasher", required=True, help="Dasher ID (e.g. d_001)")
    parser.add_argument("--vehicle", default="scooter", help="Vehicle type (bicycle|scooter|car)")
    parser.add_argument("--cuisine", default="indian", help="Cuisine type")
    parser.add_argument("--prep-baseline", type=float, default=18.0, help="Merchant prep baseline mins")
    parser.add_argument("--amount", type=float, default=35.0, help="Order total amount")
    args = parser.parse_args()

    predictor = ETAPredictor()
    result = predictor.predict(
        zone_id=args.zone,
        dasher_id=args.dasher,
        vehicle_type=args.vehicle,
        cuisine_type=args.cuisine,
        prep_time_baseline_mins=args.prep_baseline,
        total_amount=args.amount,
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()