"""
╔══════════════════════════════════════════════════════════════════════════════╗
║  LAYER 6 — ALERTES & PERSISTANCE                                           ║
║  SQLite · Email SMTP · Webhook (Slack/Teams/Discord) · Export CSV/JSON     ║
╚══════════════════════════════════════════════════════════════════════════════╝
"""

import os, csv, io, json, sqlite3, logging, smtplib, datetime, threading, urllib.request
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from contextlib import contextmanager
from typing import Optional
import pandas as pd

log = logging.getLogger("GAFI.L6")

BASE_DIR   = os.path.dirname(__file__)
DB_PATH    = os.path.join(BASE_DIR, "data", "db", "gafi.sqlite")
EXPORT_DIR = os.path.join(BASE_DIR, "data", "exports")
os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
os.makedirs(EXPORT_DIR, exist_ok=True)

_db_lock = threading.Lock()

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS anomalies (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    record_id       TEXT, source_file TEXT, source_type TEXT,
    detected_at     TEXT, criticality TEXT,
    composite_score REAL, if_flag INTEGER, rf_flag INTEGER,
    xgb_flag INTEGER, consensus_flag INTEGER,
    log_level TEXT, http_status REAL, latency_ms REAL,
    entity_id TEXT, entity_type TEXT,
    numeric_val1 REAL, numeric_val2 REAL, numeric_val3 REAL,
    category TEXT, status_field TEXT, raw_text TEXT,
    validated INTEGER DEFAULT 0, operator_note TEXT
);
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT, run_at TEXT,
    source_files TEXT, total_rows INTEGER,
    high_count INTEGER, medium_count INTEGER, low_count INTEGER,
    duration_sec REAL, status TEXT
);
CREATE TABLE IF NOT EXISTS alert_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT, sent_at TEXT,
    channel TEXT, criticality TEXT, record_count INTEGER,
    success INTEGER, error_msg TEXT
);
CREATE INDEX IF NOT EXISTS idx_crit ON anomalies(criticality);
CREATE INDEX IF NOT EXISTS idx_det  ON anomalies(detected_at);
CREATE INDEX IF NOT EXISTS idx_src  ON anomalies(source_file);
"""


@contextmanager
def _conn():
    with _db_lock:
        c = sqlite3.connect(DB_PATH, timeout=10)
        c.row_factory = sqlite3.Row
        try: yield c; c.commit()
        except: c.rollback(); raise
        finally: c.close()


def init_db():
    with _conn() as c: c.executescript(SCHEMA_SQL)
    log.info(f"[L6] DB initialisée : {DB_PATH}")


def persist_anomalies(df: pd.DataFrame) -> int:
    df_h = df[df["criticality"].isin(["HIGH", "MEDIUM"])].copy()
    if df_h.empty: return 0
    now  = datetime.datetime.now().isoformat()
    rows = []
    for _, r in df_h.iterrows():
        rows.append((
            str(r.get("record_id","")),  str(r.get("source_file","")),
            str(r.get("source_type","")), now,
            str(r.get("criticality","MEDIUM")),
            float(r.get("composite_score",0) or 0),
            int(r.get("if_flag",0) or 0),  int(r.get("rf_flag",0) or 0),
            int(r.get("xgb_flag",0) or 0), int(r.get("consensus_flag",0) or 0),
            str(r.get("log_level","") or ""),  float(r.get("http_status",0) or 0),
            float(r.get("latency_ms",0) or 0), str(r.get("entity_id","") or ""),
            str(r.get("entity_type","") or ""),
            float(r.get("numeric_val1",0) or 0), float(r.get("numeric_val2",0) or 0),
            float(r.get("numeric_val3",0) or 0),
            str(r.get("category","") or ""),  str(r.get("status","") or ""),
            str(r.get("raw_text","") or "")[:500],
        ))
    sql = """INSERT INTO anomalies
             (record_id,source_file,source_type,detected_at,criticality,
              composite_score,if_flag,rf_flag,xgb_flag,consensus_flag,
              log_level,http_status,latency_ms,entity_id,entity_type,
              numeric_val1,numeric_val2,numeric_val3,category,status_field,raw_text)
             VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"""
    with _conn() as c: c.executemany(sql, rows)
    log.info(f"[L6] {len(rows)} anomalies persistées")
    return len(rows)


def log_pipeline_run(source_files, total, high, medium, low, duration, status="OK"):
    with _conn() as c:
        c.execute("""INSERT INTO pipeline_runs
                     (run_at,source_files,total_rows,high_count,medium_count,low_count,duration_sec,status)
                     VALUES (?,?,?,?,?,?,?,?)""",
                  (datetime.datetime.now().isoformat(), json.dumps(source_files),
                   total, high, medium, low, duration, status))


def validate_anomaly(anomaly_id: int, validated: int, note: str = ""):
    with _conn() as c:
        c.execute("UPDATE anomalies SET validated=?,operator_note=? WHERE id=?",
                  (validated, note, anomaly_id))


def get_validated_for_retrain() -> pd.DataFrame:
    with _conn() as c:
        rows = c.execute("SELECT * FROM anomalies WHERE validated IN (1,-1)").fetchall()
    if not rows: return pd.DataFrame()
    df = pd.DataFrame([dict(r) for r in rows])
    df["label"] = (df["validated"] == 1).astype(int)
    return df


def query_anomalies(criticality=None, limit=200) -> pd.DataFrame:
    sql, args = "SELECT * FROM anomalies", []
    if criticality:
        sql += " WHERE criticality=?"; args.append(criticality)
    sql += " ORDER BY detected_at DESC LIMIT ?"
    args.append(limit)
    with _conn() as c:
        rows = c.execute(sql, args).fetchall()
    return pd.DataFrame([dict(r) for r in rows]) if rows else pd.DataFrame()


def db_stats() -> dict:
    with _conn() as c:
        tot  = c.execute("SELECT COUNT(*) FROM anomalies").fetchone()[0]
        high = c.execute("SELECT COUNT(*) FROM anomalies WHERE criticality='HIGH'").fetchone()[0]
        med  = c.execute("SELECT COUNT(*) FROM anomalies WHERE criticality='MEDIUM'").fetchone()[0]
        runs = c.execute("SELECT COUNT(*) FROM pipeline_runs").fetchone()[0]
        last = c.execute("SELECT run_at FROM pipeline_runs ORDER BY id DESC LIMIT 1").fetchone()
    return {
        "total_anomalies": tot, "HIGH": high, "MEDIUM": med,
        "LOW": tot - high - med, "pipeline_runs": runs,
        "last_run": last[0] if last else None,
        "db_path": DB_PATH,
        "db_size_kb": round(os.path.getsize(DB_PATH)/1024, 1) if os.path.exists(DB_PATH) else 0,
    }


# ── Alertes ───────────────────────────────────────────────────────────────────

class AlertConfig:
    def __init__(self, email_enabled=False, smtp_host="smtp.gmail.com", smtp_port=587,
                 smtp_user="", smtp_password="", email_recipients=None,
                 webhook_enabled=False, webhook_url="", webhook_type="slack",
                 min_criticality="HIGH"):
        self.email_enabled    = email_enabled
        self.smtp_host        = smtp_host; self.smtp_port  = smtp_port
        self.smtp_user        = smtp_user; self.smtp_password = smtp_password
        self.email_recipients = email_recipients or []
        self.webhook_enabled  = webhook_enabled
        self.webhook_url      = webhook_url; self.webhook_type = webhook_type
        self.min_criticality  = min_criticality


def _alert_body(df_h, total):
    n = len(df_h)
    lines = [f"GAFI — {n} anomalie(s) détectée(s)",
             f"Horodatage : {datetime.datetime.now():%Y-%m-%d %H:%M:%S}",
             f"Total analysés : {total}", ""]
    cols = ["source_file","criticality","composite_score","log_level","entity_id"]
    cols = [c for c in cols if c in df_h.columns]
    for i, (_, row) in enumerate(df_h.head(5).iterrows()):
        lines.append(f"  [{i+1}] " + " | ".join(f"{c}={row[c]}" for c in cols if pd.notna(row.get(c))))
    return "\n".join(lines)


def send_email(body, cfg: AlertConfig) -> bool:
    try:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = "[GAFI] Anomalies HIGH détectées"
        msg["From"] = cfg.smtp_user; msg["To"] = ",".join(cfg.email_recipients)
        msg.attach(MIMEText(body, "plain", "utf-8"))
        with smtplib.SMTP(cfg.smtp_host, cfg.smtp_port, timeout=10) as s:
            s.starttls(); s.login(cfg.smtp_user, cfg.smtp_password)
            s.sendmail(cfg.smtp_user, cfg.email_recipients, msg.as_string())
        log.info(f"[L6] Email envoyé → {cfg.email_recipients}")
        return True
    except Exception as e:
        log.error(f"[L6] Email error: {e}"); return False


def send_webhook(body, cfg: AlertConfig) -> bool:
    try:
        payloads = {
            "slack":   {"text": f"```{body}```"},
            "teams":   {"@type": "MessageCard", "summary": "GAFI Alert", "text": body.replace("\n","<br>")},
            "discord": {"content": f"**GAFI**\n```{body}```"},
        }
        data = json.dumps(payloads.get(cfg.webhook_type, {"text": body})).encode()
        req  = urllib.request.Request(cfg.webhook_url, data=data,
                                      headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=10) as r:
            log.info(f"[L6] Webhook HTTP {r.status}"); return r.status < 400
    except Exception as e:
        log.error(f"[L6] Webhook error: {e}"); return False


class AlertManager:
    def __init__(self, cfg: AlertConfig = None):
        self.cfg = cfg or AlertConfig()

    def send_alerts(self, df, total):
        lvl = {"LOW": 0, "MEDIUM": 1, "HIGH": 2}
        min_l = lvl.get(self.cfg.min_criticality, 2)
        df_h = df[df["criticality"].map(lvl).fillna(-1) >= min_l]
        if df_h.empty: return
        body = _alert_body(df_h, total)
        log.warning(f"\n{'='*55}\n{body}\n{'='*55}")
        if self.cfg.email_enabled and self.cfg.email_recipients:
            ok = send_email(body, self.cfg)
            _log_alert("email", self.cfg.min_criticality, len(df_h), ok)
        if self.cfg.webhook_enabled and self.cfg.webhook_url:
            ok = send_webhook(body, self.cfg)
            _log_alert("webhook", self.cfg.min_criticality, len(df_h), ok)
        _log_alert("log", self.cfg.min_criticality, len(df_h), True)


def _log_alert(channel, crit, count, ok, err=""):
    with _conn() as c:
        c.execute("INSERT INTO alert_log (sent_at,channel,criticality,record_count,success,error_msg) VALUES (?,?,?,?,?,?)",
                  (datetime.datetime.now().isoformat(), channel, crit, count, int(ok), err[:500]))


# ── Exports ───────────────────────────────────────────────────────────────────

def export_to_csv(df, prefix="anomalies") -> str:
    ts   = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    path = os.path.join(EXPORT_DIR, f"{prefix}_{ts}.csv")
    df.to_csv(path, index=False, encoding="utf-8-sig")
    log.info(f"[L6] CSV → {path}")
    return path


def export_report_json(report, prefix="pipeline_report") -> str:
    ts   = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    path = os.path.join(EXPORT_DIR, f"{prefix}_{ts}.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2, default=str)
    return path


# ── Interface publique ────────────────────────────────────────────────────────

def run_persistence_and_alerts(df, report, alert_config=None, export_csv=True) -> dict:
    init_db()
    n = persist_anomalies(df)
    AlertManager(alert_config or AlertConfig()).send_alerts(df, len(df))
    csv_path  = export_to_csv(df[df["criticality"].isin(["HIGH","MEDIUM"])], "anomalies") if export_csv else None
    json_path = export_report_json(report)
    stats     = db_stats()
    return {"persisted": n, "csv_export": csv_path, "json_export": json_path, "db_stats": stats}
