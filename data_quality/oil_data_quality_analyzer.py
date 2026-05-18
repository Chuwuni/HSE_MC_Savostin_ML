"""
data_quality.py
────────────────────────────────────────────
Проверки качества данных:
  - Процент NULL
  - Выбросы (z-score)
  - Диапазоны значений
  - Дубликаты
"""

import os
import logging
import json
from dataclasses import dataclass, field, asdict
from typing import Any

import pandas as pd
import numpy as np
from sqlalchemy import create_engine, text

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

PG_HOST     = os.getenv("POSTGRES_HOST",     "localhost")
PG_PORT     = os.getenv("POSTGRES_PORT",     "5432")
PG_DB       = os.getenv("POSTGRES_DB",       "oildb")
PG_USER     = os.getenv("POSTGRES_USER",     "postgres")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")


@dataclass
class DQResult:
    table:   str
    check:   str
    column:  str
    status:  str        # PASS / WARN / FAIL
    value:   Any = None
    details: str = ""


def get_engine():
    url = f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    return create_engine(url)


# ─── Проверки ─────────────────────────────────

def check_null_pct(df: pd.DataFrame, table: str, threshold_pct: float = 5.0):
    results = []
    for col in df.columns:
        pct = df[col].isna().mean() * 100
        status = "PASS" if pct <= threshold_pct else ("WARN" if pct <= 20 else "FAIL")
        results.append(
            DQResult(table, "null_pct", col, status, round(pct, 2),
                     f"{pct:.1f}% NULL (threshold {threshold_pct}%)")
        )
    return results


def check_outliers_zscore(df: pd.DataFrame, table: str, threshold: float = 3.0):
    results = []
    numeric_cols = df.select_dtypes(include=[np.number]).columns
    for col in numeric_cols:
        series = df[col].dropna()
        if len(series) < 10:
            continue
        z = np.abs((series - series.mean()) / series.std())
        outlier_cnt = (z > threshold).sum()
        pct = outlier_cnt / len(series) * 100
        status = "PASS" if pct < 1 else ("WARN" if pct < 5 else "FAIL")
        results.append(
            DQResult(table, "outliers_zscore", col, status, round(pct, 2),
                     f"{outlier_cnt} outliers ({pct:.1f}%), z>{threshold}")
        )
    return results


def check_duplicates(df: pd.DataFrame, table: str, key_cols: list = None):
    if key_cols:
        dup_cnt = df.duplicated(subset=key_cols).sum()
    else:
        dup_cnt = df.duplicated().sum()
    status = "PASS" if dup_cnt == 0 else "FAIL"
    return [DQResult(table, "duplicates", str(key_cols), status, dup_cnt,
                     f"{dup_cnt} duplicate rows")]


def check_value_range(df: pd.DataFrame, table: str, rules: dict):
    """
    rules = {
        "oil_ton": {"min": 0, "max": 500},
        "downtime_hours": {"min": 0, "max": 24},
    }
    """
    results = []
    for col, bounds in rules.items():
        if col not in df.columns:
            continue
        series = df[col].dropna()
        lo = bounds.get("min", -np.inf)
        hi = bounds.get("max",  np.inf)
        violations = ((series < lo) | (series > hi)).sum()
        pct = violations / len(series) * 100 if len(series) else 0
        status = "PASS" if violations == 0 else ("WARN" if pct < 5 else "FAIL")
        results.append(
            DQResult(table, "value_range", col, status, violations,
                     f"{violations} values outside [{lo}, {hi}]")
        )
    return results


# ─── Конфиг проверок ──────────────────────────

CHECKS = {
    "production": {
        "range_rules": {
            "oil_ton":        {"min": 0, "max": 1000},
            "downtime_hours": {"min": 0, "max": 24},
            "temperature":    {"min": 0, "max": 200},
            "pressure":       {"min": 0, "max": 500},
        },
        "key_cols": ["well_id", "date"],
    },
    "well_telemetry": {
        "range_rules": {
            "pump_speed_rpm": {"min": 0,   "max": 5000},
            "temperature":    {"min": 0,   "max": 200},
            "oil_flow_rate":  {"min": 0,   "max": 100},
        },
        "key_cols": None,
    },
    "pump_sensors": {
        "range_rules": {
            "temperature": {"min": 0,  "max": 200},
            "vibration":   {"min": 0,  "max": 50},
            "current":     {"min": 0,  "max": 500},
            "rpm":         {"min": 0,  "max": 5000},
        },
        "key_cols": None,
    },
    "deliveries": {
        "range_rules": {
            "volume_ton":   {"min": 0,   "max": 200},
            "cost_usd":     {"min": 0,   "max": 100000},
            "delay_hours":  {"min": 0,   "max": 72},
            "distance_km":  {"min": 0,   "max": 5000},
        },
        "key_cols": None,
    },
}


def run_all_checks(engine) -> list[DQResult]:
    all_results = []
    for table, cfg in CHECKS.items():
        log.info(f"Running DQ checks on: {table}")
        df = pd.read_sql(f"SELECT * FROM {table}", engine)
        if df.empty:
            log.warning(f"  {table} is empty, skipping")
            continue

        all_results += check_null_pct(df, table)
        all_results += check_outliers_zscore(df, table)
        all_results += check_duplicates(df, table, cfg.get("key_cols"))
        all_results += check_value_range(df, table, cfg.get("range_rules", {}))

    return all_results


def print_report(results: list[DQResult]):
    pass_cnt = sum(1 for r in results if r.status == "PASS")
    warn_cnt = sum(1 for r in results if r.status == "WARN")
    fail_cnt = sum(1 for r in results if r.status == "FAIL")

    print("\n" + "="*60)
    print(" DATA QUALITY REPORT")
    print("="*60)
    print(f"  PASS: {pass_cnt}  WARN: {warn_cnt}  FAIL: {fail_cnt}")
    print("="*60)

    for r in results:
        if r.status != "PASS":
            icon = "⚠️ " if r.status == "WARN" else "❌"
            print(f"{icon} [{r.table}] {r.check}.{r.column}: {r.details}")

    print("="*60 + "\n")


def main():
    engine = get_engine()
    results = run_all_checks(engine)
    print_report(results)

    # Сохраняем JSON-отчёт
    report = [asdict(r) for r in results]
    ts = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
    fname = f"/tmp/dq_report_{ts}.json"
    with open(fname, "w") as f:
        json.dump(report, f, indent=2, default=str)
    log.info(f"DQ report saved: {fname}")

    # Завершаемся с ошибкой, если есть FAIL
    if any(r.status == "FAIL" for r in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
