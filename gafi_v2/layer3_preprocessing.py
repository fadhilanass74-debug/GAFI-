"""
╔══════════════════════════════════════════════════════════════════════════════╗
║  LAYER 3 — PRÉTRAITEMENT, NETTOYAGE, TRANSFORMATION                        ║
║  • Nettoyage : nulls, doublons, outliers                                    ║
║  • Encodage : LabelEncoder + ordinal sémantique                             ║
║  • Normalisation : StandardScaler / MinMaxScaler                            ║
║  • Feature engineering : ratios, indicateurs, temporel                      ║
║  • Export : Parquet, CSV, JSON (Data Lake)                                  ║
║  • Rapport de qualité des données                                           ║
╚══════════════════════════════════════════════════════════════════════════════╝
"""

import os, json, logging, datetime
import numpy as np
import pandas as pd
from sklearn.preprocessing import StandardScaler, LabelEncoder, MinMaxScaler

log = logging.getLogger("GAFI.L3")

LAKE_DIR = os.path.join(os.path.dirname(__file__), "data", "lake")
NULL_THR  = 0.95
DEDUP_KEY = ["source_file", "raw_text"]

_ENCODERS: dict = {}
_SCALERS:  dict = {}


# ══════════════════════════════════════════════════════════════════════════════
# 3.1 — RAPPORT QUALITÉ DES DONNÉES
# ══════════════════════════════════════════════════════════════════════════════

def data_quality_report(df: pd.DataFrame) -> dict:
    """Analyse la qualité du DataFrame avant traitement."""
    if df.empty:
        return {"status": "empty"}
    total = len(df)
    report = {
        "total_rows":     total,
        "total_cols":     len(df.columns),
        "duplicate_rows": int(df.duplicated().sum()),
        "columns":        {},
        "source_types":   df["source_type"].value_counts().to_dict() if "source_type" in df.columns else {},
        "warnings":       [],
    }
    for col in df.columns:
        null_pct = round(df[col].isnull().mean() * 100, 1)
        dtype    = str(df[col].dtype)
        info     = {"null_pct": null_pct, "dtype": dtype}
        if pd.api.types.is_numeric_dtype(df[col]):
            info["min"] = round(float(df[col].min()), 3) if not df[col].isnull().all() else None
            info["max"] = round(float(df[col].max()), 3) if not df[col].isnull().all() else None
            info["mean"]= round(float(df[col].mean()), 3) if not df[col].isnull().all() else None
        else:
            info["unique"] = int(df[col].nunique())
        report["columns"][col] = info
        if null_pct > 50:
            report["warnings"].append(f"{col}: {null_pct}% valeurs nulles")
    return report


# ══════════════════════════════════════════════════════════════════════════════
# 3.2 — NETTOYAGE
# ══════════════════════════════════════════════════════════════════════════════

KEEP_COLS = {
    "record_id","source_file","source_type","timestamp","log_level","http_status",
    "latency_ms","numeric_val1","numeric_val2","numeric_val3","category","status",
    "entity_type","hour","day_of_week","is_weekend","file_size_kb","entity_id",
}

def clean(df: pd.DataFrame, remove_duplicates: bool = True,
          fix_outliers: bool = True) -> pd.DataFrame:
    if df.empty: return df
    n0 = len(df)

    # Colonnes quasi-vides
    null_r = df.isnull().mean()
    drop   = [c for c in null_r[null_r > NULL_THR].index if c not in KEEP_COLS]
    if drop: df = df.drop(columns=drop)

    # Doublons
    n_dup = 0
    if remove_duplicates:
        keys = [c for c in DEDUP_KEY if c in df.columns]
        if keys:
            before = len(df); df = df.drop_duplicates(subset=keys)
            n_dup = before - len(df)

    # Outliers / corrections métier
    if fix_outliers:
        if "latency_ms"   in df.columns: df["latency_ms"]   = df["latency_ms"].clip(0, 120_000)
        if "http_status"  in df.columns: df["http_status"]   = df["http_status"].where(df["http_status"].between(100, 599), np.nan)
        if "numeric_val1" in df.columns: df["numeric_val1"]  = df["numeric_val1"].where(df["numeric_val1"].abs() < 1e9, np.nan)
        if "numeric_val2" in df.columns: df["numeric_val2"]  = df["numeric_val2"].where(df["numeric_val2"].abs() < 1e9, np.nan)
        if "numeric_val3" in df.columns: df["numeric_val3"]  = df["numeric_val3"].where(df["numeric_val3"].abs() < 1e9, np.nan)

    # Imputation
    num_cols = df.select_dtypes(include=[np.number]).columns
    df[num_cols] = df[num_cols].fillna(df[num_cols].median())
    for col in ["log_level","module","category","status","http_method","entity_type","source_type"]:
        if col in df.columns: df[col] = df[col].fillna("UNKNOWN")

    log.info(f"[L3.Clean] {n0} → {len(df)} | dupes={n_dup} | dropped_cols={drop}")
    return df.reset_index(drop=True)


# ══════════════════════════════════════════════════════════════════════════════
# 3.3 — ENCODAGE
# ══════════════════════════════════════════════════════════════════════════════

LOG_LEVELS_ORD = {"DEBUG": 0, "INFO": 1, "WARNING": 2, "ERROR": 3, "CRITICAL": 4, "UNKNOWN": -1}
HTTP_METHODS_ORD = {"GET": 0, "POST": 1, "PUT": 2, "DELETE": 3, "PATCH": 4, "UNKNOWN": -1}
CAT_COLS = ["log_level","module","http_method","http_route","category","status","source_type","entity_type"]


def _le(df, col):
    if col not in df.columns: return df
    filled = df[col].fillna("UNKNOWN").astype(str)
    if col not in _ENCODERS:
        le = LabelEncoder(); le.fit(filled); _ENCODERS[col] = le
    else:
        le = _ENCODERS[col]
        new = set(filled.unique()) - set(le.classes_)
        if new: le.classes_ = np.append(le.classes_, list(new))
    df[f"{col}_enc"] = _ENCODERS[col].transform(filled)
    return df


def encode(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty: return df
    if "log_level"   in df.columns: df["log_level_num"]   = df["log_level"].map(LOG_LEVELS_ORD).fillna(-1).astype(int)
    if "http_method" in df.columns: df["http_method_num"] = df["http_method"].map(HTTP_METHODS_ORD).fillna(-1).astype(int)
    if "http_status" in df.columns:
        df["status_class"]    = (df["http_status"].fillna(0) // 100).astype(int)
        df["is_error_status"] = df["http_status"].between(400, 599).astype(int)
    for col in CAT_COLS:
        if col not in ["log_level", "http_method"]:
            df = _le(df, col)
    return df


# ══════════════════════════════════════════════════════════════════════════════
# 3.4 — NORMALISATION
# ══════════════════════════════════════════════════════════════════════════════

SCALE_COLS = ["latency_ms","http_status","numeric_val1","numeric_val2","numeric_val3","file_size_kb","hour"]


def normalize(df: pd.DataFrame, method: str = "standard") -> pd.DataFrame:
    if df.empty: return df
    Scaler = StandardScaler if method == "standard" else MinMaxScaler
    for col in SCALE_COLS:
        if col not in df.columns: continue
        vals = df[[col]].fillna(0).values
        if col not in _SCALERS:
            s = Scaler(); s.fit(vals); _SCALERS[col] = s
        df[f"{col}_scaled"] = _SCALERS[col].transform(vals).flatten()
    return df


# ══════════════════════════════════════════════════════════════════════════════
# 3.5 — FEATURE ENGINEERING
# ══════════════════════════════════════════════════════════════════════════════

def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty: return df

    # Logs
    if "latency_ms" in df.columns:
        df["is_slow"]      = (df["latency_ms"] > 3000).astype(int)
        df["is_very_slow"] = (df["latency_ms"] > 8000).astype(int)
        df["latency_log"]  = np.log1p(df["latency_ms"].clip(0))
    if "log_level_num" in df.columns:
        df["is_critical"]  = (df["log_level_num"] >= 3).astype(int)
    if "is_error_status" in df.columns and "is_slow" in df.columns:
        df["log_risk"]     = df["is_error_status"] + df.get("is_slow", 0) + df.get("is_critical", 0)

    # Clients
    if "numeric_val1" in df.columns:
        df["is_neg_val1"]  = (df["numeric_val1"] < 0).astype(int)
        df["is_extreme_age"] = ((df["numeric_val1"] < 15) | (df["numeric_val1"] > 100)).astype(int)
    if "numeric_val2" in df.columns:
        df["is_neg_val2"]  = (df["numeric_val2"] < 0).astype(int)
    if "numeric_val3" in df.columns:
        df["is_high_txn"]  = (df["numeric_val3"] > 5000).astype(int)

    # Produits
    if "numeric_val2" in df.columns and "numeric_val3" in df.columns:
        stock = df["numeric_val2"].clip(0)
        sold  = df["numeric_val3"].clip(0)
        df["sell_ratio"] = sold / (stock + 1)
        df["oversold"]   = (sold > stock + 1).astype(int)

    # Temporel
    if "hour" in df.columns:
        df["is_night"]   = df["hour"].between(0, 5).astype(int)
        df["is_peak"]    = df["hour"].between(8, 18).astype(int)
        df["hour_sin"]   = np.sin(2 * np.pi * df["hour"] / 24)
        df["hour_cos"]   = np.cos(2 * np.pi * df["hour"] / 24)
    if "day_of_week" in df.columns:
        df["is_weekend_int"] = df.get("is_weekend", df["day_of_week"] >= 5).astype(int)

    # Score heuristique pré-ML
    risk_cols = [c for c in ["is_slow","is_very_slow","is_critical","is_error_status",
                              "is_neg_val1","is_neg_val2","is_high_txn","oversold","is_extreme_age"]
                 if c in df.columns]
    if risk_cols:
        df["pre_risk_score"] = df[risk_cols].sum(axis=1)

    log.info(f"[L3.FeatEng] {len(df.columns)} features totales")
    return df


# ══════════════════════════════════════════════════════════════════════════════
# 3.6 — EXPORT DATA LAKE (Parquet, CSV, JSON)
# ══════════════════════════════════════════════════════════════════════════════

def save_to_lake(df: pd.DataFrame, name: str, fmt: str = "parquet") -> str:
    """Sauvegarde dans le Data Lake au format choisi."""
    os.makedirs(LAKE_DIR, exist_ok=True)
    ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    if fmt == "parquet":
        path = os.path.join(LAKE_DIR, f"{name}_{ts}.parquet")
        df.to_parquet(path, index=False)
    elif fmt == "csv":
        path = os.path.join(LAKE_DIR, f"{name}_{ts}.csv")
        df.to_csv(path, index=False)
    elif fmt == "json":
        path = os.path.join(LAKE_DIR, f"{name}_{ts}.json")
        df.to_json(path, orient="records", indent=2, force_ascii=False)
    else:
        raise ValueError(f"Format non supporté : {fmt}")
    log.info(f"[L3.Lake] {len(df)} enreg. → {path} ({os.path.getsize(path)//1024} KB)")
    return path


def list_lake_files() -> list:
    os.makedirs(LAKE_DIR, exist_ok=True)
    result = []
    for fname in sorted(os.listdir(LAKE_DIR)):
        path = os.path.join(LAKE_DIR, fname)
        if os.path.isfile(path):
            result.append({
                "filename": fname, "path": path,
                "size_kb": round(os.path.getsize(path) / 1024, 1),
                "modified": datetime.datetime.fromtimestamp(os.path.getmtime(path)).strftime("%Y-%m-%d %H:%M"),
            })
    return result


# ══════════════════════════════════════════════════════════════════════════════
# 3.7 — INTERFACE PUBLIQUE
# ══════════════════════════════════════════════════════════════════════════════

def get_ml_features(df: pd.DataFrame) -> list:
    excl = {"record_id","source_file","raw_text","ingested_at","parse_warnings",
            "ip_address","user_id","http_route","module","log_level","http_method",
            "category","status","entity_type","source_type","timestamp","entity_id"}
    return [c for c in df.columns if c not in excl and pd.api.types.is_numeric_dtype(df[c])]


def preprocess(df: pd.DataFrame, normalize_method: str = "standard",
               save_lake: bool = False, lake_format: str = "parquet") -> pd.DataFrame:
    """Pipeline complet : clean → encode → normalize → features."""
    if df.empty:
        log.warning("[L3] DataFrame vide"); return df
    log.info(f"[L3] Démarrage : {len(df)} × {len(df.columns)}")
    df = clean(df)
    df = encode(df)
    df = normalize(df, normalize_method)
    df = engineer_features(df)
    if save_lake:
        save_to_lake(df, "preprocessed", lake_format)
    log.info(f"[L3] Terminé : {len(df)} × {len(df.columns)} | {len(get_ml_features(df))} features ML")
    return df


def transform_file(df: pd.DataFrame, options: dict) -> pd.DataFrame:
    """
    Transformations à la demande depuis le dashboard :
    options: {remove_duplicates, fix_outliers, normalize_method, save_lake, lake_format}
    """
    df = clean(df,
               remove_duplicates=options.get("remove_duplicates", True),
               fix_outliers=options.get("fix_outliers", True))
    df = encode(df)
    df = normalize(df, options.get("normalize_method", "standard"))
    df = engineer_features(df)
    if options.get("save_lake"):
        save_to_lake(df, options.get("name", "transformed"), options.get("lake_format", "parquet"))
    return df
