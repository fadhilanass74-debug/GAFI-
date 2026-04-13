"""
╔══════════════════════════════════════════════════════════════════════════════╗
║  LAYER 5 — SCORING & SEUILLAGE DYNAMIQUE                                   ║
║  Vote pondéré IF+RF+XGB → composite_score → LOW/MEDIUM/HIGH                ║
╚══════════════════════════════════════════════════════════════════════════════╝
"""

import logging
import numpy as np
import pandas as pd
from typing import Tuple, Dict

log = logging.getLogger("GAFI.L5")

WEIGHTS = {"if": 0.35, "rf": 0.40, "xgb": 0.25}
IQR_K   = 1.5


def _norm(s: pd.Series) -> pd.Series:
    mn, mx = s.min(), s.max()
    if mx == mn: return pd.Series(np.zeros(len(s)), index=s.index)
    return (s - mn) / (mx - mn)


def aggregate_scores(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    comps = {}
    comps["if"]  = _norm(-df["if_score"])   if "if_score"       in df.columns else pd.Series(0.0, index=df.index)
    comps["rf"]  = _norm(df["rf_proba"])     if "rf_proba"       in df.columns else (df["rf_flag"].astype(float) if "rf_flag" in df.columns else pd.Series(0.0, index=df.index))
    comps["xgb"] = _norm(df["xgb_risk_score"]) if "xgb_risk_score" in df.columns else (df["xgb_flag"].astype(float) if "xgb_flag" in df.columns else pd.Series(0.0, index=df.index))

    active = {k: v for k, v in WEIGHTS.items() if comps[k].sum() > 0}
    if not active:
        df["composite_score"] = 0.0
    else:
        total = sum(active.values())
        df["composite_score"] = sum(comps[k] * (w / total) for k, w in active.items()).clip(0, 1)

    flags = [c for c in ["if_flag","rf_flag","xgb_flag"] if c in df.columns]
    df["consensus_flag"] = (df[flags].sum(axis=1) >= max(1, len(flags) // 2 + 1)).astype(int) if flags else 0

    log.info(f"[L5] composite_score : mean={df['composite_score'].mean():.3f}")
    return df


def compute_thresholds(df: pd.DataFrame, method: str = "iqr") -> Dict[str, float]:
    if "composite_score" not in df.columns:
        return {"low_medium": 0.40, "medium_high": 0.70}
    scores = df["composite_score"].dropna()
    if method == "iqr":
        q1, q3 = scores.quantile(0.25), scores.quantile(0.75)
        iqr = q3 - q1
        t_med  = float(min(q3 + 0.5 * iqr, 0.95)) if iqr else float(q3)
        t_high = float(min(q3 + IQR_K * iqr, 0.98)) if iqr else float(q3 + 0.01)
    else:
        t_med  = float(scores.quantile(0.75))
        t_high = float(scores.quantile(0.92))
    log.info(f"[L5/{method.upper()}] LOW<{t_med:.3f}≤MEDIUM<{t_high:.3f}≤HIGH")
    return {"low_medium": round(t_med, 4), "medium_high": round(t_high, 4)}


def classify_criticality(df: pd.DataFrame, thresholds: dict = None, method: str = "iqr") -> pd.DataFrame:
    df = df.copy()
    if "composite_score" not in df.columns:
        df["criticality"] = "LOW"; return df
    if thresholds is None:
        thresholds = compute_thresholds(df, method)
    t_med, t_high = thresholds["low_medium"], thresholds["medium_high"]

    def _level(row):
        s, c = row["composite_score"], row.get("consensus_flag", 0)
        if s >= t_high or (s >= t_med and c == 1): return "HIGH"
        if s >= t_med or c == 1: return "MEDIUM"
        return "LOW"

    df["criticality"] = df.apply(_level, axis=1)
    dist = df["criticality"].value_counts().to_dict()
    log.info(f"[L5] Criticité : {dist}")
    return df


def run_scoring(df: pd.DataFrame, method: str = "iqr",
                weights: dict = None) -> Tuple[pd.DataFrame, dict]:
    global WEIGHTS
    if weights:
        total = sum(weights.values())
        if total > 0:
            WEIGHTS = {k: v / total for k, v in weights.items()}

    df = aggregate_scores(df)
    thr = compute_thresholds(df, method)
    df  = classify_criticality(df, thr, method)

    n  = len(df)
    h  = int((df["criticality"] == "HIGH").sum())
    m  = int((df["criticality"] == "MEDIUM").sum())
    l  = int((df["criticality"] == "LOW").sum())

    report = {
        "threshold_method": method, "thresholds": thr,
        "total": n, "HIGH": h, "MEDIUM": m, "LOW": l,
        "HIGH_pct": round(h / max(n, 1) * 100, 1),
        "MEDIUM_pct": round(m / max(n, 1) * 100, 1),
    }
    log.info(f"[L5] HIGH:{h} MEDIUM:{m} LOW:{l}")
    return df, report
