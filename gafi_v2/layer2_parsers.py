"""
╔══════════════════════════════════════════════════════════════════════════════╗
║  LAYER 2 — PARSEURS MULTI-FORMAT                                            ║
║  .log .csv .json .txt .xlsx .parquet .tsv → DataFrame unifié               ║
╚══════════════════════════════════════════════════════════════════════════════╝
"""

import re, os, json, logging
from datetime import datetime
from typing import Optional, List
import pandas as pd
import numpy as np
from layer1_sources import FileEvent

log = logging.getLogger("GAFI.L2")

# ── Schéma unifié ─────────────────────────────────────────────────────────────
SCHEMA = [
    "record_id","source_file","source_type","ingested_at","timestamp",
    "hour","day_of_week","is_weekend",
    "log_level","module","ip_address","user_id","http_method","http_route","http_status","latency_ms",
    "entity_id","entity_type","numeric_val1","numeric_val2","numeric_val3",
    "category","status","raw_text","file_size_kb","parse_warnings",
]

_COUNTER = 0
def _gen_id(p="REC"):
    global _COUNTER; _COUNTER += 1
    return f"{p}-{datetime.now():%Y%m%d%H%M%S%f}-{_COUNTER:06d}"

def _empty(src: str, stype: str, size_kb: float) -> dict:
    now = datetime.now()
    return {
        "record_id": _gen_id(), "source_file": src, "source_type": stype,
        "ingested_at": now.isoformat(), "timestamp": now,
        "hour": now.hour, "day_of_week": now.weekday(), "is_weekend": now.weekday() >= 5,
        "log_level": None, "module": None, "ip_address": None, "user_id": None,
        "http_method": None, "http_route": None, "http_status": np.nan, "latency_ms": np.nan,
        "entity_id": None, "entity_type": None,
        "numeric_val1": np.nan, "numeric_val2": np.nan, "numeric_val3": np.nan,
        "category": None, "status": None, "raw_text": None,
        "file_size_kb": size_kb, "parse_warnings": None,
    }

_TS_FMTS = ["%Y-%m-%d %H:%M:%S","%Y-%m-%dT%H:%M:%S","%Y-%m-%dT%H:%M:%S.%f",
             "%d/%b/%Y:%H:%M:%S","%Y/%m/%d %H:%M:%S"]
def _parse_ts(s):
    for fmt in _TS_FMTS:
        try: return datetime.strptime(str(s).strip(), fmt)
        except: pass
    return None

def _enrich_ts(row: dict, dt: Optional[datetime]):
    if dt:
        row["timestamp"]   = dt
        row["hour"]        = dt.hour
        row["day_of_week"] = dt.weekday()
        row["is_weekend"]  = dt.weekday() >= 5

# ── LOG parser ────────────────────────────────────────────────────────────────
_LOG_RE = re.compile(
    r"\[(?P<ts>[^\]]+)\]\s+\[(?P<level>[A-Z]+)\]\s+(?P<module>\S+)\s+\|\s+"
    r"(?P<ip>[\d.]+)\s+\|\s+(?P<uid>\S+)\s+\|\s+(?P<method>[A-Z]+)\s+(?P<route>\S+)\s+\|\s+"
    r"HTTP\s+(?P<status>\d+)\s+\|\s+(?P<lat>\d+)ms"
)
_LOG_GEN = re.compile(r"(?P<ts>\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}).*?\b(?P<level>DEBUG|INFO|WARNING|ERROR|CRITICAL)\b")

def _parse_log(ev: FileEvent) -> pd.DataFrame:
    size_kb = ev.size_bytes / 1024
    rows, warns = [], []
    with open(ev.path, encoding="utf-8", errors="replace") as f:
        lines = f.readlines()
    for i, line in enumerate(lines, 1):
        line = line.strip()
        if not line: continue
        row = _empty(ev.filename, "log", size_kb)
        row["raw_text"] = line[:500]
        m = _LOG_RE.match(line)
        if m:
            _enrich_ts(row, _parse_ts(m.group("ts")))
            row.update({"log_level": m.group("level"), "module": m.group("module"),
                        "ip_address": m.group("ip"), "user_id": m.group("uid"),
                        "http_method": m.group("method"), "http_route": m.group("route"),
                        "http_status": float(m.group("status")), "latency_ms": float(m.group("lat"))})
        else:
            gm = _LOG_GEN.search(line)
            if gm:
                _enrich_ts(row, _parse_ts(gm.group("ts")))
                row["log_level"] = gm.group("level")
                warns.append(f"L{i}: format générique")
            else:
                row["parse_warnings"] = "no_pattern"
        rows.append(row)
    if warns: log.debug(f"[L2.LOG] {ev.filename}: {len(warns)} warnings")
    log.info(f"[L2.LOG] {ev.filename} → {len(rows)} lignes")
    return _to_df(rows)

# ── CSV / TSV parser ──────────────────────────────────────────────────────────
_CSV_MAP = {
    "client_id":"entity_id","product_id":"entity_id","user_id":"entity_id","id":"entity_id",
    "age":"numeric_val1","price":"numeric_val1","price_fcfa":"numeric_val1","amount":"numeric_val1",
    "balance":"numeric_val2","balance_fcfa":"numeric_val2","stock_qty":"numeric_val2","stock":"numeric_val2",
    "transaction_cnt":"numeric_val3","transactions":"numeric_val3","sold_qty":"numeric_val3","count":"numeric_val3",
    "country":"category","category":"category","type":"category","region":"category",
    "status":"status","state":"status",
    "created_at":"timestamp","date":"timestamp","timestamp":"timestamp","datetime":"timestamp","last_login":"timestamp",
}

def _detect_entity(cols):
    c = [x.lower() for x in cols]
    if any("client" in x or "balance" in x or "user" in x for x in c): return "client"
    if any("product" in x or "stock" in x or "price" in x for x in c): return "product"
    if any("transaction" in x or "payment" in x or "fraud" in x for x in c): return "transaction"
    return "generic"

def _parse_csv(ev: FileEvent) -> pd.DataFrame:
    size_kb = ev.size_bytes / 1024
    sep = "\t" if ev.ext == ".tsv" else ","
    try:
        raw = pd.read_csv(ev.path, sep=sep, encoding="utf-8", low_memory=False)
    except UnicodeDecodeError:
        raw = pd.read_csv(ev.path, sep=sep, encoding="latin1", low_memory=False)
    entity = _detect_entity(raw.columns.tolist())
    rows = []
    for _, src in raw.iterrows():
        row = _empty(ev.filename, "csv", size_kb)
        row["entity_type"] = entity
        row["raw_text"] = str(dict(src))[:500]
        ts_set = False
        for sc, tc in _CSV_MAP.items():
            if sc in raw.columns:
                val = src.get(sc)
                if tc == "timestamp" and not ts_set:
                    dt = _parse_ts(val) if pd.notna(val) else None
                    if dt: _enrich_ts(row, dt); ts_set = True
                else:
                    row[tc] = val
        unmapped = [c for c in raw.columns if c not in _CSV_MAP]
        if unmapped: row["parse_warnings"] = f"unmapped:{unmapped[:3]}"
        rows.append(row)
    log.info(f"[L2.CSV] {ev.filename} → {len(rows)} enreg., type={entity}")
    return _to_df(rows)

# ── JSON parser ───────────────────────────────────────────────────────────────
_JSON_MAP = {
    "product_id":"entity_id","client_id":"entity_id","id":"entity_id","_id":"entity_id",
    "name":"module","category":"category","type":"category",
    "price_fcfa":"numeric_val1","price":"numeric_val1","amount":"numeric_val1","value":"numeric_val1",
    "stock_qty":"numeric_val2","stock":"numeric_val2","balance":"numeric_val2",
    "sold_qty":"numeric_val3","count":"numeric_val3","quantity":"numeric_val3",
    "status":"status","state":"status",
    "last_restock":"timestamp","created_at":"timestamp","date":"timestamp","timestamp":"timestamp",
}

def _flatten(d: dict, prefix="", sep=".") -> dict:
    out = {}
    for k, v in d.items():
        nk = f"{prefix}{sep}{k}" if prefix else k
        if isinstance(v, dict): out.update(_flatten(v, nk, sep))
        else: out[nk] = v
    return out

def _parse_json(ev: FileEvent) -> pd.DataFrame:
    size_kb = ev.size_bytes / 1024
    with open(ev.path, encoding="utf-8") as f:
        raw = json.load(f)
    if isinstance(raw, dict):
        records = next((v for v in raw.values() if isinstance(v, list)), [raw])
    elif isinstance(raw, list):
        records = raw
    else:
        records = [{"value": raw}]
    rows = []
    for obj in records:
        flat = _flatten(obj) if isinstance(obj, dict) else {"value": obj}
        row  = _empty(ev.filename, "json", size_kb)
        row["entity_type"] = "product"
        row["raw_text"]    = json.dumps(obj)[:500]
        for sk, tk in _JSON_MAP.items():
            if sk in flat:
                val = flat[sk]
                if tk == "timestamp":
                    dt = _parse_ts(val) if val else None
                    if dt: _enrich_ts(row, dt)
                else:
                    row[tk] = val
        rows.append(row)
    log.info(f"[L2.JSON] {ev.filename} → {len(rows)} objets")
    return _to_df(rows)

# ── TXT parser ────────────────────────────────────────────────────────────────
def _parse_txt(ev: FileEvent) -> pd.DataFrame:
    """Traite les fichiers texte bruts ligne par ligne comme des logs génériques."""
    size_kb = ev.size_bytes / 1024
    rows = []
    _LOG_GEN2 = re.compile(r"(?P<ts>\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2})")
    _LVL = re.compile(r"\b(DEBUG|INFO|WARNING|WARN|ERROR|CRITICAL|FATAL)\b", re.IGNORECASE)
    with open(ev.path, encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line: continue
            row = _empty(ev.filename, "txt", size_kb)
            row["raw_text"] = line[:500]
            ts_m = _LOG_GEN2.search(line)
            if ts_m: _enrich_ts(row, _parse_ts(ts_m.group("ts")))
            lv_m = _LVL.search(line)
            if lv_m: row["log_level"] = lv_m.group(0).upper()
            rows.append(row)
    log.info(f"[L2.TXT] {ev.filename} → {len(rows)} lignes")
    return _to_df(rows)

# ── XLSX parser ───────────────────────────────────────────────────────────────
def _parse_xlsx(ev: FileEvent) -> pd.DataFrame:
    try:
        import openpyxl
        raw = pd.read_excel(ev.path, engine="openpyxl")
    except ImportError:
        raw = pd.read_excel(ev.path)
    # Traite comme CSV après lecture
    import tempfile, os as _os
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False, mode="w") as tmp:
        raw.to_csv(tmp.name, index=False)
        tmp_path = tmp.name
    from layer1_sources import build_event as _be
    tmp_ev = _be(tmp_path, ev.event_type, ev.filename)
    if tmp_ev:
        df = _parse_csv(tmp_ev)
        df["source_file"] = ev.filename
        df["source_type"] = "xlsx"
    else:
        df = pd.DataFrame(columns=SCHEMA)
    _os.unlink(tmp_path)
    log.info(f"[L2.XLSX] {ev.filename} → {len(df)} lignes")
    return df

# ── Parquet parser ────────────────────────────────────────────────────────────
def _parse_parquet(ev: FileEvent) -> pd.DataFrame:
    raw = pd.read_parquet(ev.path)
    size_kb = ev.size_bytes / 1024
    # Si le parquet est déjà au format unifié → retourner directement
    if "record_id" in raw.columns and "composite_score" not in raw.columns:
        log.info(f"[L2.PARQUET] {ev.filename} → {len(raw)} enreg. (schema unifié)")
        for col in SCHEMA:
            if col not in raw.columns: raw[col] = None
        return raw[SCHEMA]
    # Sinon, traiter comme des données génériques
    rows = []
    for _, src in raw.iterrows():
        row = _empty(ev.filename, "parquet", size_kb)
        row["entity_type"] = "generic"
        row["raw_text"] = str(dict(src))[:300]
        num_cols = raw.select_dtypes(include=[float, int]).columns.tolist()
        if len(num_cols) >= 1: row["numeric_val1"] = float(src.get(num_cols[0], np.nan))
        if len(num_cols) >= 2: row["numeric_val2"] = float(src.get(num_cols[1], np.nan))
        if len(num_cols) >= 3: row["numeric_val3"] = float(src.get(num_cols[2], np.nan))
        rows.append(row)
    log.info(f"[L2.PARQUET] {ev.filename} → {len(rows)} enreg.")
    return _to_df(rows)

# ── Helpers ───────────────────────────────────────────────────────────────────
def _cast(df: pd.DataFrame):
    if df.empty: return
    for c in ["http_status","latency_ms","numeric_val1","numeric_val2","numeric_val3","file_size_kb","hour","day_of_week"]:
        if c in df.columns: df[c] = pd.to_numeric(df[c], errors="coerce")
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    if "is_weekend" in df.columns:
        df["is_weekend"] = df["is_weekend"].astype(bool, errors="ignore")

def _to_df(rows: list) -> pd.DataFrame:
    if not rows: return pd.DataFrame(columns=SCHEMA)
    df = pd.DataFrame(rows)
    _cast(df)
    for c in SCHEMA:
        if c not in df.columns: df[c] = None
    return df[SCHEMA]

# ── Router ────────────────────────────────────────────────────────────────────
_PARSERS = {
    ".log": _parse_log, ".csv": _parse_csv, ".tsv": _parse_csv,
    ".json": _parse_json, ".txt": _parse_txt,
    ".xlsx": _parse_xlsx, ".parquet": _parse_parquet,
}

def parse_file(ev: FileEvent) -> pd.DataFrame:
    parser = _PARSERS.get(ev.ext)
    if not parser:
        log.warning(f"[L2] Extension inconnue : {ev.ext}"); return pd.DataFrame(columns=SCHEMA)
    try:
        df = parser(ev)
    except Exception as e:
        log.error(f"[L2] Erreur parsing {ev.filename}: {e}")
        return pd.DataFrame(columns=SCHEMA)
    for c in SCHEMA:
        if c not in df.columns: df[c] = None
    return df[SCHEMA]

def parse_batch(events: List[FileEvent]) -> pd.DataFrame:
    frames = [parse_file(ev) for ev in events]
    frames = [f for f in frames if not f.empty]
    if not frames: return pd.DataFrame(columns=SCHEMA)
    result = pd.concat(frames, ignore_index=True)
    log.info(f"[L2] Batch : {len(result)} enreg. depuis {len(events)} fichier(s)")
    return result

def get_schema() -> list:
    return SCHEMA.copy()
