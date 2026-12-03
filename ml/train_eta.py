import json
import os
from datetime import datetime, timezone
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pandas as pd
from deltalake import DeltaTable

from ml.features import (
    CATEGORICAL_FEATURES,
    FEATURE_COLUMNS,
    TARGET_COLUMN,
    build_feature_frame,
)

DELTA_TABLE_URI = os.getenv(
    "ETA_FEATURES_URI", "s3://lakehouse/gold/dasher_eta_features"
)
STORAGE_OPTIONS = {
    "AWS_ENDPOINT_URL": os.getenv("S3_ENDPOINT_URL", "http://localhost:9000"),
    "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
    "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
    "AWS_REGION": os.getenv("AWS_REGION", "us-east-1"),
    "AWS_ALLOW_HTTP": "true",
}

ARTIFACT_DIR = Path(os.getenv("ML_ARTIFACT_DIR", "ml/artifacts"))
MODEL_PATH = ARTIFACT_DIR / "eta_model.txt"
METADATA_PATH = ARTIFACT_DIR / "metadata.json"

def load_training_data() -> tuple[pd.DataFrame, int]:
    dt = DeltaTable(DELTA_TABLE_URI, storage_options=STORAGE_OPTIONS)
    version = dt.version()
    df = dt.to_pandas()
    return df, version

def train_eta_model() -> None:
    df, delta_version = load_training_data()

    # Chronological ordering prevents future delivery patterns from leaking into training
    df = df.sort_values("placed_at").reset_index(drop=True)
    y = pd.to_numeric(df[TARGET_COLUMN], errors="coerce").astype("float64")
    valid_mask = y.notna() & (y >= 0)
    df = df.loc[valid_mask].reset_index(drop=True)
    y = y.loc[valid_mask].reset_index(drop=True)

    n_rows = len(df)
    if n_rows < 5:
        raise ValueError(
            f"Only {n_rows} valid training rows found. Run `make produce` and `jobs.gold` to generate more orders."
        )
        
    split_idx = max(1, int(n_rows * 0.8))
    train_df, val_df = df.iloc[:split_idx], df.iloc[split_idx:]
    y_train, y_val = y.iloc[:split_idx], y.iloc[split_idx:]
    
    X_train, category_vocab = build_feature_frame(train_df)
    X_val, _ = build_feature_frame(val_df, category_vocab=category_vocab)
    # Scale min_child_samples down on small local dev datasets so trees actually split
    min_child_samples = max(2, min(20, len(X_train) // 4))

    model = lgb.LGBMRegressor(
        objective="regression",
        n_estimators=100,
        learning_rate=0.05,
        num_leaves=15,
        min_child_samples=min_child_samples,
        random_state=42,
        verbosity=-1,
    )
    model.fit(
        X_train,
        y_train,
        categorical_feature=CATEGORICAL_FEATURES,
    )

    val_preds = np.clip(model.predict(X_val), 0.0, None)
    mae = float(np.mean(np.abs(y_val - val_preds)))
    rmse = float(np.sqrt(np.mean((y_val - val_preds) ** 2)))

    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    model.booster_.save_model(str(MODEL_PATH))

    metadata = {
        "model_type": "lightgbm_regressor",
        "target_column": TARGET_COLUMN,
        "feature_columns": FEATURE_COLUMNS,
        "categorical_features": CATEGORICAL_FEATURES,
        "category_vocab": category_vocab,
        "source_table": DELTA_TABLE_URI,
        "delta_version": delta_version,
        "n_rows_total": n_rows,
        "n_rows_train": len(X_train),
        "n_rows_val": len(X_val),
        "metrics": {
            "val_mae_mins": round(mae, 4),
            "val_rmse_mins": round(rmse, 4),
        },
        "trained_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    METADATA_PATH.write_text(json.dumps(metadata, indent=2), encoding="utf-8")

    print(f"Trained ETA model on {n_rows} rows (Delta v{delta_version})")
    print(f"Validation MAE: {mae:.4f} mins | RMSE: {rmse:.4f} mins")
    print(f"Saved model    -> {MODEL_PATH}")
    print(f"Saved metadata -> {METADATA_PATH}")


if __name__ == "__main__":
    train_eta_model()