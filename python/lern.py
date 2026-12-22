#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import time
import signal
import pickle
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor, RandomForestClassifier
from sklearn.metrics import (
    mean_absolute_error,
    mean_squared_error,
    r2_score,
    roc_auc_score,
    precision_score,
    recall_score,
    f1_score,
)


def log(msg):
    print(msg, flush=True)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(msg + "\n")


DATA_DIR = Path("python_merge")
LOG_FILE = Path("python_final/time_python_lern.txt")
MODEL_DIR = Path("python_final/model_python")
NUM_ESTIMATORS = 180
MAX_DEPTH = 20
MIN_SAMPLES_SPLIT = 20
MIN_SAMPLES_LEAF = 5
CLASS_WEIGHT = {0: 1.0, 1: 5.0}

FEATURES = [
    "n_trx",
    "total_amt",
    "mean_amt",
    "std_amt",
    "min_amt",
    "max_amt",
    "n_event_types",
    "n_trx_last_30d",
    "n_trx_last_90d",
    "days_since_last_trx",
    "n_credits",
    "n_od5",
    "n_od530",
    "n_od3060",
    "n_od6090",
    "n_od90",
    "total_overdue",
    "total_limit",
    "total_out",
    "util",
    "mean_cost",
    "monthly_debt",
    "paym_mean",
    "paym_max",
    "paym_min",
    "paym_std",
    "paym_last3_mean",
    "paym_trend",
    "paym_recent_bad",
    "paym_ever_bad",
    "mean_level",
    "max_level",
    "level_std",
    "level_unique",
    "level_trend",
    "level_diff_last",
    "rn_corr",
]

LOG_COLS = ["total_amt", "mean_amt", "std_amt", "max_amt", "n_trx"]

start_time = time.perf_counter()


def print_time():
    current_time = datetime.now().strftime("%H:%M:%S")
    elapsed = time.perf_counter() - start_time
    print(f"{current_time} | {elapsed:.1f}", flush=True)


LOG_FILE.write_text("", encoding="utf-8")

print_time()
files = sorted(DATA_DIR.glob("*.parquet"))

dfs = []
for path in files:
    dfs.append(pd.read_parquet(path))

df = pd.concat(dfs, ignore_index=True)
del dfs

print_time()
for col in LOG_COLS:
    df[col] = np.log1p(df[col].clip(lower=0))

print_time()
rng = np.random.default_rng(42)
mask = rng.random(len(df)) < 0.2
val = df[mask].copy()
train = df[~mask].copy()
del df

log(f"train={len(train)}, val={len(val)}")

print_time()
X_train = train[FEATURES].values
X_val = val[FEATURES].values

y_reg_train = train["target_sum"].values
y_reg_val = val["target_sum"].values

y_cls_train = train["target_flag"].values.astype(int)
y_cls_val = val["target_flag"].values.astype(int)

print_time()
reg = RandomForestRegressor(
    n_estimators=NUM_ESTIMATORS,
    max_depth=MAX_DEPTH,
    min_samples_split=MIN_SAMPLES_SPLIT,
    min_samples_leaf=MIN_SAMPLES_LEAF,
    n_jobs=-1,
    random_state=42,
)
reg.fit(X_train, y_reg_train)

print_time()
pred = reg.predict(X_val)
r2 = r2_score(y_reg_val, pred)
mae = mean_absolute_error(y_reg_val, pred)
rmse = np.sqrt(mean_squared_error(y_reg_val, pred))

print_time()
cls = RandomForestClassifier(
    n_estimators=NUM_ESTIMATORS,
    max_depth=MAX_DEPTH,
    min_samples_split=MIN_SAMPLES_SPLIT,
    min_samples_leaf=MIN_SAMPLES_LEAF,
    class_weight=CLASS_WEIGHT,
    n_jobs=-1,
    random_state=42,
)
cls.fit(X_train, y_cls_train)

print_time()
proba = cls.predict_proba(X_val)[:, 1]
auc = roc_auc_score(y_cls_val, proba)

pred_bin = (proba >= 0.5).astype(int)
prec = precision_score(y_cls_val, pred_bin, zero_division=0)
rec = recall_score(y_cls_val, pred_bin, zero_division=0)
f1 = f1_score(y_cls_val, pred_bin, zero_division=0)

print_time()
MODEL_DIR.mkdir(parents=True, exist_ok=True)

with open(MODEL_DIR / "reg_model.pkl", "wb") as f:
    pickle.dump(reg, f)

with open(MODEL_DIR / "cls_model.pkl", "wb") as f:
    pickle.dump(cls, f)

log(f"Модели сохранены в {MODEL_DIR}")

total_time = time.perf_counter() - start_time
log(f"ОБЩЕЕ ВРЕМЯ: {total_time:.1f} сек")
