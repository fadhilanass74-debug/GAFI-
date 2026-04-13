"""
╔══════════════════════════════════════════════════════════════════════════════╗
║  LAYER 7 — DASHBOARD WEB COMPLET (8 onglets)                               ║
║  / Tableau de bord  / Pipeline ML  / Import fichiers  / Nettoyage          ║
║  / Anomalies  / Alertes  / Réentraînement  / Export                        ║
╚══════════════════════════════════════════════════════════════════════════════╝
"""

import os, io, json, time, sqlite3, logging, datetime, threading, queue, tempfile, shutil
from flask import Flask, jsonify, request, render_template_string, Response, stream_with_context, send_file
from layer6_alerts import (db_stats, query_anomalies, validate_anomaly,
                            get_validated_for_retrain, init_db, DB_PATH, _db_lock, AlertConfig)

log = logging.getLogger("GAFI.L7")
app = Flask(__name__, static_folder="static")

_CFG = {
    "contamination": 8, "threshold_method": "iqr",
    "weight_if": 35, "weight_rf": 40, "weight_xgb": 25,
    "watch_dir": os.path.join(os.path.dirname(__file__), "data", "raw"),
    "watch_mode": "polling", "formats": ["log","csv","json"],
    "db_type": "sqlite", "lake_format": "parquet",
}
_ALERT_CFG = {
    "email_enabled": False, "email_recipients": "", "email_threshold": "HIGH",
    "smtp_host": "smtp.gmail.com", "smtp_port": 587, "smtp_user": "", "smtp_pass": "",
    "webhook_enabled": False, "webhook_url": "", "webhook_type": "slack",
}
_cfg_lock = threading.Lock()
_log_q: queue.Queue = queue.Queue(maxsize=1000)
_running = False


def _dbq(sql, args=()):
    with _db_lock:
        c = sqlite3.connect(DB_PATH, timeout=10); c.row_factory = sqlite3.Row
        try: return [dict(r) for r in c.execute(sql, args).fetchall()]
        finally: c.close()

def _dbe(sql, args=()):
    with _db_lock:
        c = sqlite3.connect(DB_PATH, timeout=10)
        try: c.execute(sql, args); c.commit()
        finally: c.close()

def _push_log(msg, level="INFO"):
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    _log_q.put(json.dumps({"ts": ts, "msg": msg, "level": level}))


# ══════════════════════════════════════════════════════════════════════════════
# API ROUTES
# ══════════════════════════════════════════════════════════════════════════════

@app.route("/api/health")
def api_health():
    return jsonify({"status": "ok", "ts": datetime.datetime.now().isoformat()})

@app.route("/api/stats")
def api_stats():
    try: return jsonify(db_stats())
    except Exception as e: return jsonify({"error": str(e)}), 500

@app.route("/api/anomalies")
def api_anomalies():
    try:
        crit  = request.args.get("criticality"); st = request.args.get("source_type")
        srch  = request.args.get("search","").strip()
        srt   = request.args.get("sort","detected_at")
        ordr  = request.args.get("order","desc").upper()
        lim   = min(int(request.args.get("limit",200)),1000)
        off   = int(request.args.get("offset",0))
        if srt not in {"detected_at","composite_score","criticality","source_file"}: srt="detected_at"
        ordr  = "DESC" if ordr=="DESC" else "ASC"
        conds, params = ["1=1"], []
        if crit and crit!="ALL":
            if "," in crit:
                parts=[c.strip() for c in crit.split(",")]
                conds.append(f"criticality IN ({','.join('?'*len(parts))})"); params.extend(parts)
            else:
                conds.append("criticality=?"); params.append(crit)
        if st: conds.append("source_type=?"); params.append(st)
        if srch:
            like=f"%{srch}%"
            conds.append("(source_file LIKE ? OR entity_id LIKE ? OR log_level LIKE ? OR category LIKE ?)")
            params.extend([like,like,like,like])
        where=" AND ".join(conds)
        total=_dbq(f"SELECT COUNT(*) c FROM anomalies WHERE {where}",tuple(params))[0]["c"]
        rows =_dbq(f"SELECT * FROM anomalies WHERE {where} ORDER BY {srt} {ordr} LIMIT ? OFFSET ?",tuple(params)+(lim,off))
        return jsonify({"rows":rows,"total":total,"limit":lim,"offset":off})
    except Exception as e: log.exception("api_anomalies"); return jsonify({"error":str(e)}),500

@app.route("/api/anomaly/<int:aid>")
def api_anomaly_detail(aid):
    rows=_dbq("SELECT * FROM anomalies WHERE id=?",(aid,))
    return jsonify(rows[0]) if rows else (jsonify({"error":"Introuvable"}),404)

@app.route("/api/timeline")
def api_timeline():
    try:
        runs=_dbq("SELECT run_at,high_count,medium_count,low_count,total_rows,duration_sec FROM pipeline_runs ORDER BY id DESC LIMIT 20")[::-1]
        dist={r["criticality"]:r["cnt"] for r in _dbq("SELECT criticality,COUNT(*) cnt FROM anomalies GROUP BY criticality")}
        src =_dbq("SELECT source_file,COUNT(*) cnt FROM anomalies WHERE criticality IN ('HIGH','MEDIUM') GROUP BY source_file ORDER BY cnt DESC LIMIT 10")
        return jsonify({"runs":runs,"criticality_dist":dist,"by_source":src})
    except Exception as e: return jsonify({"runs":[],"criticality_dist":{},"by_source":[],"error":str(e)})

@app.route("/api/score_histogram")
def api_score_histogram():
    rows=_dbq("SELECT composite_score FROM anomalies WHERE composite_score IS NOT NULL")
    scores=[r["composite_score"] for r in rows]
    bins=[round(i*.1,1) for i in range(10)]
    counts=[sum(1 for s in scores if s>=b and s<b+.1) for b in bins]
    return jsonify({"bins":bins,"counts":counts,"total":len(scores)})

@app.route("/api/validate/<int:aid>",methods=["POST"])
def api_validate(aid):
    try:
        b=request.get_json(force=True) or {}
        validate_anomaly(aid,int(b.get("validated",0)),str(b.get("note","")))
        return jsonify({"ok":True})
    except Exception as e: return jsonify({"error":str(e)}),500

@app.route("/api/ignore/<int:aid>",methods=["POST"])
def api_ignore(aid):
    try: _dbe("DELETE FROM anomalies WHERE id=?",(aid,)); return jsonify({"ok":True})
    except Exception as e: return jsonify({"error":str(e)}),500

@app.route("/api/ignore_bulk",methods=["POST"])
def api_ignore_bulk():
    try:
        ids=[int(i) for i in (request.get_json(force=True) or {}).get("ids",[])]
        if ids: _dbe(f"DELETE FROM anomalies WHERE id IN ({','.join('?'*len(ids))})",tuple(ids))
        return jsonify({"ok":True,"deleted":len(ids)})
    except Exception as e: return jsonify({"error":str(e)}),500

@app.route("/api/retrain_status")
def api_retrain_status():
    conf =_dbq("SELECT COUNT(*) c FROM anomalies WHERE validated=1")[0]["c"]
    fp   =_dbq("SELECT COUNT(*) c FROM anomalies WHERE validated=-1")[0]["c"]
    unval=_dbq("SELECT COUNT(*) c FROM anomalies WHERE validated=0")[0]["c"]
    tot  = conf+fp
    last =_dbq("SELECT * FROM pipeline_runs ORDER BY id DESC LIMIT 1")
    return jsonify({"confirmed":conf,"false_positive":fp,"unvalidated":unval,
                    "total_labeled":tot,"ready":tot>=50,
                    "progress_pct":min(round(tot/50*100),100),"last_run":last[0] if last else None})

@app.route("/api/retrain",methods=["POST"])
def api_retrain():
    global _running
    if _running: return jsonify({"error":"Pipeline en cours"}),409
    def _run():
        global _running; _running=True
        try:
            from layer3_preprocessing import preprocess
            from layer4_models import MLDetectionLayer
            df=get_validated_for_retrain()
            _push_log(f"Labels : {len(df)} exemples")
            if len(df)<10: _push_log("⚠ Pas assez de labels (min 50)","WARN"); return
            df_p=preprocess(df)
            ml=MLDetectionLayer()
            _push_log("Réentraînement RF…"); ml.rf_det.fit(df_p,"label")
            _push_log("Réentraînement XGB…"); ml.xgb_det.fit(df_p,"label")
            _push_log("✓ Terminé","OK")
        except Exception as e: _push_log(str(e),"ERROR")
        finally: _running=False; _log_q.put(json.dumps({"ts":"","msg":"__END__","level":"END"}))
    threading.Thread(target=_run,daemon=True).start()
    return jsonify({"ok":True})

@app.route("/api/pipeline_run",methods=["POST"])
def api_pipeline_run():
    global _running
    if _running: return jsonify({"error":"Pipeline en cours"}),409
    body=request.get_json(force=True) or {}
    def _run():
        global _running; _running=True; t0=time.time()
        try:
            import sys; sys.path.insert(0,os.path.dirname(__file__))
            from layer1_sources import FileSourceManager, build_event, UPLOAD_DIR
            from layer2_parsers import parse_batch
            from layer3_preprocessing import preprocess
            from layer4_models import MLDetectionLayer
            from layer5_scoring import run_scoring
            from layer6_alerts import AlertConfig, run_persistence_and_alerts, log_pipeline_run

            # Sources = watch_dir + uploads si demandé
            dirs_to_scan = [_CFG["watch_dir"]]
            if body.get("include_uploads"): dirs_to_scan.append(UPLOAD_DIR)

            events=[]
            for d in dirs_to_scan:
                if not os.path.isdir(d): continue
                for fname in sorted(os.listdir(d)):
                    ev=build_event(os.path.join(d,fname),"batch")
                    if ev: events.append(ev); _push_log(f"L1 · {ev.filename} ({ev.size_bytes}B)")

            if not events: _push_log("⚠ Aucun fichier trouvé","WARN"); return

            _push_log(f"L2 · Parsing {len(events)} fichier(s)…")
            df_raw=parse_batch(events)
            _push_log(f"L2 · {len(df_raw)} enreg. × {len(df_raw.columns)} cols","OK")

            _push_log("L3 · Prétraitement (clean+encode+normalize+features)…")
            df_prep=preprocess(df_raw,
                               save_lake=body.get("save_lake",False),
                               lake_format=_CFG.get("lake_format","parquet"))
            _push_log(f"L3 · {len(df_prep.columns)} features","OK")

            _push_log("L4 · IF + RF + XGB (parallèle)…")
            ml=MLDetectionLayer(contamination=_CFG.get("contamination",8)/100)
            ml.fit_all(df_prep); df_pred=ml.predict_all(df_prep)
            _push_log(f"L4 · IF:{int(df_pred.get('if_flag',0*len(df_pred)).sum() if 'if_flag' in df_pred.columns else 0)}","OK")

            method=_CFG.get("threshold_method","iqr")
            weights={"if":_CFG.get("weight_if",35),"rf":_CFG.get("weight_rf",40),"xgb":_CFG.get("weight_xgb",25)}
            _push_log(f"L5 · Scoring {method.upper()} + seuillage…")
            df_sc,rep=run_scoring(df_pred,method,weights)
            _push_log(f"L5 · HIGH:{rep['HIGH']} MEDIUM:{rep['MEDIUM']} LOW:{rep['LOW']}","OK")

            _push_log("L6 · Persistance SQLite + alertes…")
            acfg=AlertConfig(
                email_enabled=_ALERT_CFG.get("email_enabled",False),
                webhook_enabled=_ALERT_CFG.get("webhook_enabled",False),
                webhook_url=_ALERT_CFG.get("webhook_url",""),
                min_criticality=_ALERT_CFG.get("email_threshold","HIGH"),
            )
            run_persistence_and_alerts(df_sc,rep,acfg,export_csv=True)
            dur=round(time.time()-t0,2)
            log_pipeline_run([e.filename for e in events],rep["total"],rep["HIGH"],rep["MEDIUM"],rep["LOW"],dur)
            _push_log(f"✓ Pipeline terminé en {dur}s","OK")
        except Exception as e: _push_log(f"✗ Erreur : {e}","ERROR"); log.exception("pipeline_run")
        finally: _running=False; _log_q.put(json.dumps({"ts":"","msg":"__END__","level":"END"}))
    threading.Thread(target=_run,daemon=True,name="PipelineRun").start()
    return jsonify({"ok":True})

@app.route("/api/pipeline_run/stream")
def api_stream():
    def _gen():
        yield "data:"+json.dumps({"ts":"","msg":"SSE connecté","level":"INFO"})+"\n\n"
        timeout,waited=120,0
        while waited<timeout:
            try:
                raw=_log_q.get(timeout=1)
                yield f"data:{raw}\n\n"
                waited=0
                if json.loads(raw).get("level")=="END": break
            except queue.Empty:
                waited+=1
                if not _running and waited>3:
                    yield "data:"+json.dumps({"ts":"","msg":"__END__","level":"END"})+"\n\n"; break
                yield ": hb\n\n"
    return Response(stream_with_context(_gen()),mimetype="text/event-stream",
                    headers={"Cache-Control":"no-cache","X-Accel-Buffering":"no"})

@app.route("/api/pipeline_config",methods=["GET","POST"])
def api_pipeline_config():
    global _CFG
    if request.method=="GET": return jsonify(_CFG)
    try:
        b=request.get_json(force=True) or {}
        with _cfg_lock: _CFG.update({k:v for k,v in b.items() if k in _CFG})
        return jsonify({"ok":True,"config":_CFG})
    except Exception as e: return jsonify({"error":str(e)}),500

@app.route("/api/alert_config",methods=["GET","POST"])
def api_alert_config():
    global _ALERT_CFG
    if request.method=="GET": return jsonify({k:v for k,v in _ALERT_CFG.items() if "pass" not in k})
    try:
        b=request.get_json(force=True) or {}
        with _cfg_lock: _ALERT_CFG.update({k:v for k,v in b.items() if k in _ALERT_CFG})
        return jsonify({"ok":True})
    except Exception as e: return jsonify({"error":str(e)}),500

@app.route("/api/alert_test",methods=["POST"])
def api_alert_test():
    b=request.get_json(force=True) or {}; ch=b.get("channel","email")
    try:
        if ch=="webhook" and _ALERT_CFG.get("webhook_url"):
            import urllib.request as ur
            data=json.dumps({"text":"GAFI test webhook OK"}).encode()
            req=ur.Request(_ALERT_CFG["webhook_url"],data=data,headers={"Content-Type":"application/json"},method="POST")
            with ur.urlopen(req,timeout=8) as r: return jsonify({"ok":True,"http":r.status})
        return jsonify({"ok":True,"message":"Test email (config SMTP requise en prod)"})
    except Exception as e: return jsonify({"error":str(e)}),500

# ── Import / Upload routes ─────────────────────────────────────────────────────

@app.route("/api/upload",methods=["POST"])
def api_upload():
    """Upload multi-fichiers depuis le navigateur."""
    from layer1_sources import FileImporter, UPLOAD_DIR
    importer=FileImporter()
    results=[]
    files=request.files.getlist("files")
    if not files: return jsonify({"error":"Aucun fichier"}),400
    for f in files:
        if not f.filename: continue
        data=f.read()
        ev=importer.import_bytes(data,f.filename)
        results.append({"filename":f.filename,"ok":ev is not None,
                        "size_kb":round(len(data)/1024,1) if ev else 0})
    return jsonify({"uploaded":results,"count":len([r for r in results if r["ok"]])})

@app.route("/api/uploads")
def api_list_uploads():
    from layer1_sources import FileImporter
    return jsonify(FileImporter().list_uploads())

@app.route("/api/uploads/<filename>",methods=["DELETE"])
def api_delete_upload(filename):
    from layer1_sources import FileImporter
    ok=FileImporter().delete_upload(filename)
    return jsonify({"ok":ok})

@app.route("/api/uploads/<filename>/preview")
def api_preview_upload(filename):
    """Retourne les 50 premières lignes d'un fichier importé."""
    from layer1_sources import FileImporter, UPLOAD_DIR, build_event
    from layer2_parsers import parse_file
    path=os.path.join(UPLOAD_DIR,os.path.basename(filename))
    if not os.path.exists(path): return jsonify({"error":"Fichier introuvable"}),404
    ev=build_event(path,"preview")
    if not ev: return jsonify({"error":"Format non supporté"}),400
    try:
        df=parse_file(ev)
        preview=df.head(50).fillna("").astype(str).to_dict("records")
        return jsonify({"filename":filename,"rows":preview,"total_rows":len(df),"columns":list(df.columns)})
    except Exception as e: return jsonify({"error":str(e)}),500

@app.route("/api/uploads/<filename>/analyze",methods=["POST"])
def api_analyze_file(filename):
    """Analyse complète d'un fichier ligne par ligne + détection anomalies."""
    from layer1_sources import UPLOAD_DIR, build_event
    from layer2_parsers import parse_file
    from layer3_preprocessing import preprocess, data_quality_report
    from layer4_models import MLDetectionLayer
    from layer5_scoring import run_scoring
    from layer6_alerts import persist_anomalies, log_pipeline_run
    import time as _time

    body=request.get_json(force=True) or {}
    path=os.path.join(UPLOAD_DIR,os.path.basename(filename))
    if not os.path.exists(path): return jsonify({"error":"Fichier introuvable"}),404

    global _running
    if _running: return jsonify({"error":"Pipeline en cours"}),409

    def _run():
        global _running; _running=True; t0=_time.time()
        try:
            ev=build_event(path,"upload",filename)
            if not ev: _push_log("Format non supporté","ERROR"); return
            _push_log(f"Lecture de {filename}…")
            df_raw=parse_file(ev)
            _push_log(f"Parsé : {len(df_raw)} enreg. × {len(df_raw.columns)} cols","OK")

            # Rapport qualité
            qr=data_quality_report(df_raw)
            _push_log(f"Qualité : {qr.get('duplicate_rows',0)} doublons | {len(qr.get('warnings',[]))} avertissements")

            _push_log("Prétraitement…")
            opts={**body,"save_lake":body.get("save_lake",False),"name":os.path.splitext(filename)[0],"lake_format":body.get("lake_format","parquet")}
            df_prep=preprocess(df_raw)
            _push_log(f"Features : {len(df_prep.columns)}","OK")

            _push_log("Détection ML ligne par ligne…")
            ml=MLDetectionLayer()
            ml.fit_all(df_prep); df_pred=ml.predict_all(df_prep)
            _push_log(f"IF:{int(df_pred.get('if_flag',0*len(df_pred)).sum() if 'if_flag' in df_pred.columns else 0)} anomalies (IF)","OK")

            method=body.get("threshold_method",_CFG.get("threshold_method","iqr"))
            df_sc,rep=run_scoring(df_pred,method)
            _push_log(f"HIGH:{rep['HIGH']} MEDIUM:{rep['MEDIUM']} LOW:{rep['LOW']}","OK")

            n=persist_anomalies(df_sc)
            dur=round(_time.time()-t0,2)
            log_pipeline_run([filename],rep["total"],rep["HIGH"],rep["MEDIUM"],rep["LOW"],dur)
            _push_log(f"✓ Analyse terminée en {dur}s — {n} anomalies persistées","OK")
        except Exception as e: _push_log(str(e),"ERROR"); log.exception("analyze_file")
        finally: _running=False; _log_q.put(json.dumps({"ts":"","msg":"__END__","level":"END"}))

    threading.Thread(target=_run,daemon=True,name="AnalyzeFile").start()
    return jsonify({"ok":True})

@app.route("/api/transform",methods=["POST"])
def api_transform():
    """Nettoie et transforme un fichier, sauvegarde dans le Data Lake."""
    from layer1_sources import UPLOAD_DIR, build_event
    from layer2_parsers import parse_file
    from layer3_preprocessing import transform_file, data_quality_report
    body=request.get_json(force=True) or {}
    filename=body.get("filename","")
    if not filename: return jsonify({"error":"Paramètre 'filename' requis"}),400
    path=os.path.join(UPLOAD_DIR,os.path.basename(filename))
    if not os.path.exists(path): return jsonify({"error":"Fichier introuvable"}),404
    try:
        ev=build_event(path,"transform",filename)
        df_raw=parse_file(ev)
        qr_before=data_quality_report(df_raw)
        opts={"remove_duplicates":body.get("remove_duplicates",True),
              "fix_outliers":body.get("fix_outliers",True),
              "normalize_method":body.get("normalize_method","standard"),
              "save_lake":body.get("save_lake",True),
              "lake_format":body.get("lake_format","parquet"),
              "name":os.path.splitext(filename)[0]}
        df_clean=transform_file(df_raw,opts)
        qr_after=data_quality_report(df_clean)
        return jsonify({
            "ok":True,"rows_before":len(df_raw),"rows_after":len(df_clean),
            "cols_before":len(df_raw.columns),"cols_after":len(df_clean.columns),
            "quality_before":{"duplicates":qr_before.get("duplicate_rows",0),
                              "warnings":qr_before.get("warnings",[])},
            "quality_after":{"duplicates":qr_after.get("duplicate_rows",0),
                             "warnings":qr_after.get("warnings",[])},
            "saved":opts.get("save_lake"),
            "lake_format":opts.get("lake_format"),
        })
    except Exception as e: log.exception("transform"); return jsonify({"error":str(e)}),500

@app.route("/api/data_quality",methods=["POST"])
def api_data_quality():
    """Rapport qualité d'un fichier uploadé."""
    from layer1_sources import UPLOAD_DIR, build_event
    from layer2_parsers import parse_file
    from layer3_preprocessing import data_quality_report
    body=request.get_json(force=True) or {}
    filename=body.get("filename","")
    path=os.path.join(UPLOAD_DIR,os.path.basename(filename))
    if not os.path.exists(path): return jsonify({"error":"Fichier introuvable"}),404
    try:
        ev=build_event(path,"quality")
        df=parse_file(ev)
        return jsonify(data_quality_report(df))
    except Exception as e: return jsonify({"error":str(e)}),500

@app.route("/api/lake_files")
def api_lake_files():
    from layer3_preprocessing import list_lake_files
    return jsonify(list_lake_files())

@app.route("/api/export")
def api_export():
    fmt=request.args.get("format","csv"); crit=request.args.get("criticality","all")
    inc_raw=request.args.get("include_raw","true")=="true"
    inc_sc =request.args.get("include_scores","false")=="true"
    c=None if crit=="all" else crit
    df=query_anomalies(c,limit=10000)
    if df.empty: return jsonify({"error":"Aucune donnée"}),404
    excl=[]
    if not inc_raw: excl+=["raw_text","parse_warnings"]
    if not inc_sc:  excl+=["if_score","rf_proba","xgb_risk_score","anomaly_score","consensus_flag"]
    df=df[[c for c in df.columns if c not in excl]]
    ts=datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    if fmt=="json":
        out=io.BytesIO(df.to_json(orient="records",force_ascii=False,indent=2).encode())
        return send_file(out,mimetype="application/json",as_attachment=True,download_name=f"gafi_{ts}.json")
    buf=io.StringIO(); df.to_csv(buf,index=False)
    out=io.BytesIO(buf.getvalue().encode("utf-8-sig"))
    return send_file(out,mimetype="text/csv",as_attachment=True,download_name=f"gafi_{ts}.csv")

@app.route("/api/report")
def api_report():
    rows=_dbq("SELECT * FROM pipeline_runs ORDER BY id DESC LIMIT 1")
    if not rows: return jsonify({"error":"Aucun run"}),404
    r=rows[0]
    try: r["source_files"]=json.loads(r.get("source_files","[]"))
    except: pass
    return jsonify(r)

# ══════════════════════════════════════════════════════════════════════════════
# HTML DASHBOARD — 8 onglets
# ══════════════════════════════════════════════════════════════════════════════

@app.route("/")
def index():
    return render_template_string(DASHBOARD_HTML)

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="fr"><head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>GAFI — Dashboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<style>
*{box-sizing:border-box;margin:0;padding:0}
:root{--bg:#0D1117;--sf:#161B22;--cd:#1C2333;--bd:#30363D;--ac:#00D4FF;--gn:#7EE787;--rd:#FF4747;--wn:#F0A500;--tx:#E6EDF3;--mt:#8B949E;--pu:#a78bfa}
body{background:var(--bg);color:var(--tx);font-family:'Courier New',monospace;font-size:13px}
.nav{background:var(--sf);border-bottom:1px solid var(--bd);display:flex;align-items:center;padding:0 14px;height:50px;gap:5px;position:sticky;top:0;z-index:200}
.logo{font-size:1.15rem;font-weight:700;color:var(--ac);letter-spacing:2px;margin-right:6px;white-space:nowrap}
.tabs{display:flex;gap:2px;flex:1;overflow-x:auto;-webkit-overflow-scrolling:touch}
.tab{padding:5px 11px;border:none;background:none;cursor:pointer;font-size:11px;font-family:inherit;color:var(--mt);border-radius:4px;white-space:nowrap;transition:all .15s}
.tab.on{background:var(--cd);color:var(--ac);border:1px solid var(--ac)}
.tab:hover:not(.on){background:#21262d}
.nav-r{display:flex;align-items:center;gap:6px;flex-shrink:0}
.bhigh{display:none;background:var(--rd);color:#fff;border-radius:3px;padding:2px 7px;font-size:10px;font-weight:700}
.btnref{background:var(--ac);color:#0a0a0a;border:none;padding:5px 13px;border-radius:4px;cursor:pointer;font-family:inherit;font-size:11px;font-weight:700}
.dot{width:7px;height:7px;border-radius:50%;background:var(--gn);flex-shrink:0}
.sec{display:none;padding:13px 15px 60px;animation:fi .18s ease}
.sec.on{display:block}
@keyframes fi{from{opacity:0;transform:translateY(3px)}to{opacity:1;transform:translateY(0)}}
.krow{display:grid;grid-template-columns:repeat(4,1fr);gap:8px;margin-bottom:11px}
.kpi{background:var(--cd);border:1px solid var(--bd);border-radius:8px;padding:11px 13px;border-left:3px solid var(--kc,var(--ac))}
.klbl{font-size:9px;color:var(--mt);text-transform:uppercase;letter-spacing:1px}
.kval{font-size:1.5rem;font-weight:700;color:var(--kc,var(--ac));line-height:1.1;margin:3px 0}
.ksub{font-size:10px;color:var(--mt)}
.card{background:var(--cd);border:1px solid var(--bd);border-radius:8px;padding:11px 13px;margin-bottom:9px}
.chd{font-size:10px;font-weight:700;color:var(--ac);text-transform:uppercase;letter-spacing:.8px;margin-bottom:9px;display:flex;align-items:center;gap:6px}
.chd span{margin-left:auto;display:flex;gap:5px;align-items:center}
.g2{display:grid;grid-template-columns:1fr 1fr;gap:9px;margin-bottom:9px}
.g3{display:grid;grid-template-columns:1fr 1fr 1fr;gap:9px;margin-bottom:9px}
canvas{width:100%!important}
.tw{overflow-x:auto;border-radius:6px;border:1px solid var(--bd);max-height:360px;overflow-y:auto}
table{width:100%;border-collapse:collapse;font-size:11px}
th{background:var(--sf);color:var(--mt);padding:6px 9px;text-align:left;font-weight:700;font-size:10px;text-transform:uppercase;letter-spacing:.4px;border-bottom:1px solid var(--bd);position:sticky;top:0;z-index:5}
td{padding:5px 9px;border-bottom:1px solid var(--bd)}
tr:last-child td{border-bottom:none}
tr:hover td{background:#1f2937}
.b{display:inline-block;padding:2px 6px;border-radius:3px;font-size:10px;font-weight:700}
.bH{background:#ff474720;color:var(--rd);border:1px solid var(--rd)}
.bM{background:#f0a50020;color:var(--wn);border:1px solid var(--wn)}
.bL{background:#7ee78720;color:var(--gn);border:1px solid var(--gn)}
.blog{background:#00d4ff15;color:var(--ac);border:1px solid var(--ac)}
.bcsv{background:#a78bfa15;color:var(--pu);border:1px solid var(--pu)}
.bjson{background:#fbbf2415;color:#fbbf24;border:1px solid #fbbf24}
.btxt{background:#9ca3af15;color:#9ca3af;border:1px solid #9ca3af}
.bxlsx{background:#34d39915;color:#34d399;border:1px solid #34d399}
.bcf{background:#7ee78715;color:var(--gn);border:1px solid var(--gn)}
.bfp{background:#ff474715;color:var(--rd);border:1px solid var(--rd)}
.bun{color:var(--mt);border:1px solid var(--bd)}
.btn{border:1px solid var(--bd);background:var(--cd);color:var(--tx);padding:5px 11px;border-radius:5px;cursor:pointer;font-size:11px;font-family:inherit;transition:all .15s;display:inline-flex;align-items:center;gap:4px}
.btn:hover{background:#21262d;border-color:#555}
.btn:disabled{opacity:.4;cursor:default}
.btn-p{background:var(--ac);color:#0a0a0a;border-color:var(--ac)}
.btn-p:hover{opacity:.85}
.btn-g{background:#7ee78715;color:var(--gn);border-color:var(--gn)}
.btn-r{background:#ff474715;color:var(--rd);border-color:var(--rd)}
.btn-w{background:#f0a50015;color:var(--wn);border-color:var(--wn)}
.sm{padding:3px 8px;font-size:10px}
.frow{display:flex;gap:7px;align-items:center;flex-wrap:wrap;margin-bottom:7px}
.flbl{font-size:11px;color:var(--mt);min-width:115px;flex-shrink:0}
input[type=range]{flex:1;accent-color:var(--ac)}
input[type=text],input[type=number],input[type=email],input[type=password],select,textarea{background:#060a0f;border:1px solid var(--bd);color:var(--tx);padding:4px 9px;border-radius:4px;font-size:11px;font-family:inherit;outline:none}
input:focus,select:focus,textarea:focus{border-color:var(--ac)}
select option{background:#1C2333}
.fv{font-size:11px;min-width:36px;color:var(--ac);font-weight:700}
.chk{display:flex;align-items:center;gap:6px;font-size:11px;margin:3px 0;cursor:pointer}
.chk input{accent-color:var(--ac);width:13px;height:13px;cursor:pointer}
.cons{background:#040810;border:1px solid #1a2535;border-radius:5px;padding:7px 9px;height:130px;overflow-y:auto;font-size:10px;font-family:'Courier New',monospace;line-height:1.5}
.li{color:#7ee787}.lw{color:#f0a500}.le{color:#ff4747}.lo{color:#00d4ff}.lx{color:#8b949e}
.pw{background:#161B22;border-radius:3px;height:5px;overflow:hidden;margin:5px 0}
.pb{height:100%;border-radius:3px;background:var(--ac);transition:width .4s ease}
.dp{background:#040810;border:1px solid var(--bd);border-radius:5px;padding:9px;font-size:11px;line-height:1.6;margin-top:7px}
.dr{display:flex;gap:7px;border-bottom:1px solid var(--bd);padding:3px 0}
.dr:last-child{border-bottom:none}
.dk{color:var(--mt);min-width:145px;flex-shrink:0}
.dv{color:var(--tx);word-break:break-all}
.tgl{position:relative;display:inline-block;width:30px;height:17px;flex-shrink:0}
.tgl input{opacity:0;width:0;height:0}
.tsl{position:absolute;inset:0;background:var(--bd);border-radius:9px;cursor:pointer;transition:.2s}
.tsl:before{content:'';position:absolute;height:13px;width:13px;left:2px;bottom:2px;background:#fff;border-radius:50%;transition:.2s}
.tgl input:checked+.tsl{background:var(--ac)}
.tgl input:checked+.tsl:before{transform:translateX(13px)}
.fbar{display:flex;gap:4px;flex-wrap:wrap;margin-bottom:9px;align-items:center}
.flt{padding:3px 9px;border:1px solid var(--bd);border-radius:10px;font-size:10px;cursor:pointer;background:var(--cd);color:var(--mt);font-family:inherit;transition:all .15s}
.flt.on{background:#1C2333;color:var(--ac);border-color:var(--ac)}
.steps{display:flex;gap:5px;margin:7px 0;flex-wrap:wrap}
.step{padding:3px 9px;border-radius:10px;font-size:10px;border:1px solid var(--bd);color:var(--mt)}
.step.done{background:#7ee78715;color:var(--gn);border-color:var(--gn)}
.step.active{background:#00d4ff15;color:var(--ac);border-color:var(--ac)}
.ntf{position:fixed;bottom:16px;right:13px;padding:7px 13px;border-radius:5px;font-size:11px;z-index:999;opacity:0;transform:translateY(7px);transition:all .2s;pointer-events:none;max-width:320px}
.ntf.show{opacity:1;transform:translateY(0)}
.nok{background:var(--gn);color:#0a0a0a}
.ner{background:var(--rd);color:#fff}
.nif{background:var(--ac);color:#0a0a0a}
.sbar{position:fixed;bottom:0;left:0;right:0;background:var(--sf);border-top:1px solid var(--bd);padding:4px 15px;display:flex;gap:18px;font-size:10px;color:var(--mt);z-index:100}
/* Upload drag zone */
.dropzone{border:2px dashed var(--bd);border-radius:8px;padding:24px;text-align:center;color:var(--mt);font-size:12px;cursor:pointer;transition:all .2s;background:var(--bg)}
.dropzone.hover{border-color:var(--ac);color:var(--ac);background:#00d4ff08}
.dropzone input[type=file]{display:none}
/* File list */
.file-item{display:flex;align-items:center;gap:8px;padding:7px 10px;border-bottom:1px solid var(--bd);font-size:11px}
.file-item:last-child{border-bottom:none}
.file-item .fname{flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:var(--tx)}
.file-item .fsize{color:var(--mt);min-width:55px;text-align:right}
/* Quality meter */
.q-bar{height:8px;border-radius:4px;background:var(--bd);overflow:hidden;margin:3px 0}
.q-fill{height:100%;border-radius:4px;background:var(--gn);transition:width .4s}
/* Modal */
.modal-bg{display:none;position:fixed;inset:0;background:#00000088;z-index:500;justify-content:center;align-items:center}
.modal-bg.show{display:flex}
.modal{background:var(--cd);border:1px solid var(--bd);border-radius:10px;padding:20px;max-width:600px;width:90%;max-height:80vh;overflow-y:auto}
.modal-hd{font-size:12px;font-weight:700;color:var(--ac);text-transform:uppercase;letter-spacing:.8px;margin-bottom:12px;display:flex;align-items:center;gap:6px}
</style></head><body>

<div class="ntf" id="ntf"></div>

<div class="nav">
  <span class="logo">◈ GAFI</span>
  <div class="tabs">
    <button class="tab on"  onclick="go('ov')">Tableau de bord</button>
    <button class="tab"     onclick="go('pl')">Pipeline ML</button>
    <button class="tab"     onclick="go('im')">Import fichiers</button>
    <button class="tab"     onclick="go('tr')">Nettoyage</button>
    <button class="tab"     onclick="go('an')">Anomalies</button>
    <button class="tab"     onclick="go('al')">Alertes</button>
    <button class="tab"     onclick="go('rt')">Réentraînement</button>
    <button class="tab"     onclick="go('ex')">Export</button>
  </div>
  <div class="nav-r">
    <span class="bhigh" id="bhigh">0 HIGH</span>
    <span class="dot"></span>
    <button class="btnref" onclick="rfr()">⟳</button>
  </div>
</div>

<!-- ══ 1. TABLEAU DE BORD ══ -->
<div class="sec on" id="sec-ov">
  <div class="krow" id="kpiRow"><div style="color:var(--mt);padding:16px">Chargement…</div></div>
  <div class="g2">
    <div class="card"><div class="chd">Distribution criticité</div><canvas id="cPie" height="175"></canvas></div>
    <div class="card"><div class="chd">Timeline par run</div><canvas id="cTl" height="175"></canvas></div>
  </div>
  <div class="g2">
    <div class="card"><div class="chd">Histogramme score</div><canvas id="cHist" height="155"></canvas></div>
    <div class="card"><div class="chd">Anomalies par source</div><canvas id="cSrc" height="155"></canvas></div>
  </div>
  <div class="card">
    <div class="chd">Activité récente<span><button class="btn sm" onclick="go('an')">Voir tout →</button></span></div>
    <div class="tw"><table><thead><tr><th>#</th><th>Source</th><th>Type</th><th>Criticité</th><th>Score</th><th>Heure</th><th>Action</th></tr></thead>
    <tbody id="recTb"></tbody></table></div>
  </div>
</div>

<!-- ══ 2. PIPELINE ML ══ -->
<div class="sec" id="sec-pl">
  <div class="g3">
    <div class="card"><div class="chd">Isolation Forest</div>
      <div style="font-size:10px;color:var(--mt);margin-bottom:7px">Non supervisé · 200 arbres</div>
      <div class="dr"><span class="dk">Contamination</span><span class="dv" id="p-ifc">—</span></div>
      <div class="dr"><span class="dk">Statut</span><span class="dv"><span class="b blog">Actif</span></span></div>
    </div>
    <div class="card"><div class="chd">Random Forest</div>
      <div style="font-size:10px;color:var(--mt);margin-bottom:7px">Supervisé · 150 arbres</div>
      <div class="dr"><span class="dk">AUC-ROC</span><span class="dv" id="p-rfauc">— (labels requis)</span></div>
      <div class="dr"><span class="dk">F1-score</span><span class="dv" id="p-rff1">—</span></div>
    </div>
    <div class="card"><div class="chd">XGBoost</div>
      <div style="font-size:10px;color:var(--mt);margin-bottom:7px">Supervisé · Score gradué</div>
      <div class="dr"><span class="dk">AUC-ROC</span><span class="dv" id="p-xbauc">— (labels requis)</span></div>
      <div class="dr"><span class="dk">F1-score</span><span class="dv" id="p-xbf1">—</span></div>
    </div>
  </div>
  <div class="card">
    <div class="chd">Paramètres</div>
    <div class="frow"><span class="flbl">Contamination IF</span>
      <input type="range" min="1" max="20" value="8" id="sl-c" oninput="document.getElementById('vl-c').textContent=this.value+'%'">
      <span class="fv" id="vl-c">8%</span></div>
    <div class="frow"><span class="flbl">Méthode seuillage</span>
      <select id="sl-m" style="flex:1"><option value="iqr">IQR (robuste)</option><option value="percentile">Percentile 75/92</option></select></div>
    <div class="frow"><span class="flbl">Poids IF/RF/XGB</span>
      <input type="range" min="5" max="70" value="35" id="wif" oninput="updW()"><span class="fv" id="vwif">35%</span>
      <input type="range" min="5" max="70" value="40" id="wrf" oninput="updW()"><span class="fv" id="vwrf">40%</span>
      <input type="range" min="5" max="70" value="25" id="wxgb" oninput="updW()"><span class="fv" id="vwxgb">25%</span></div>
    <div style="font-size:10px;color:var(--mt)" id="wtot">Total : 100% ✓</div>
    <label class="chk" style="margin-top:8px"><input type="checkbox" id="inc-up"> Inclure les fichiers importés (data/uploads)</label>
    <label class="chk"><input type="checkbox" id="save-lake"> Sauvegarder dans le Data Lake (Parquet)</label>
    <div style="margin-top:9px;display:flex;gap:7px">
      <button class="btn btn-p" onclick="saveRun()">▶ Enregistrer &amp; Lancer pipeline</button>
      <button class="btn" onclick="saveCfg()">Enregistrer</button>
    </div>
  </div>
  <div class="card">
    <div class="chd">Journal<span><button class="btn sm" onclick="clearC('rc')">Effacer</button></span></div>
    <div class="pw"><div class="pb" id="rp" style="width:0%"></div></div>
    <div class="cons" id="rc"><span class="lx">Prêt.</span>
</div>
  </div>
</div>

<!-- ══ 3. IMPORT FICHIERS ══ -->
<div class="sec" id="sec-im">
  <div class="g2">
    <div class="card">
      <div class="chd">Importer des fichiers</div>
      <div class="dropzone" id="dz" onclick="document.getElementById('fi').click()"
           ondragover="ev.preventDefault();this.classList.add('hover')"
           ondragleave="this.classList.remove('hover')"
           ondrop="handleDrop(event)">
        <input type="file" id="fi" multiple accept=".csv,.json,.log,.txt,.xlsx,.parquet,.tsv" onchange="uploadFiles(this.files)">
        <div style="font-size:24px;margin-bottom:8px">📂</div>
        <div>Cliquez ou glissez vos fichiers ici</div>
        <div style="font-size:10px;margin-top:4px">CSV · JSON · LOG · TXT · XLSX · Parquet · TSV</div>
      </div>
      <div id="upload-progress" style="display:none;margin-top:8px">
        <div class="pw"><div class="pb" id="up-prog" style="width:0%"></div></div>
        <div style="font-size:10px;color:var(--mt)" id="up-status">Upload en cours…</div>
      </div>
    </div>
    <div class="card">
      <div class="chd">Statistiques</div>
      <div class="dr"><span class="dk">Fichiers importés</span><span class="dv" id="im-count">—</span></div>
      <div class="dr"><span class="dk">Formats supportés</span><span class="dv">CSV · JSON · LOG · TXT · XLSX · Parquet · TSV</span></div>
      <div class="dr"><span class="dk">Dossier upload</span><span class="dv" style="font-size:10px">data/uploads/</span></div>
      <div class="dr"><span class="dk">Data Lake</span><span class="dv" id="im-lake">—</span></div>
    </div>
  </div>
  <div class="card">
    <div class="chd">Fichiers importés<span>
      <button class="btn sm" onclick="loadUploads()">⟳</button>
    </span></div>
    <div id="upload-list"></div>
  </div>

  <!-- Modal aperçu -->
  <div class="modal-bg" id="preview-modal">
    <div class="modal">
      <div class="modal-hd">Aperçu du fichier<span style="margin-left:auto"><button class="btn sm btn-r" onclick="closeModal('preview-modal')">✕</button></span></div>
      <div id="preview-content"></div>
    </div>
  </div>

  <!-- Modal qualité -->
  <div class="modal-bg" id="quality-modal">
    <div class="modal">
      <div class="modal-hd">Rapport qualité<span style="margin-left:auto"><button class="btn sm btn-r" onclick="closeModal('quality-modal')">✕</button></span></div>
      <div id="quality-content"></div>
    </div>
  </div>
</div>

<!-- ══ 4. NETTOYAGE / TRANSFORMATION ══ -->
<div class="sec" id="sec-tr">
  <div class="g2">
    <div class="card">
      <div class="chd">Options de transformation</div>
      <div class="frow"><span class="flbl">Fichier source</span>
        <select id="tr-file" style="flex:1"><option value="">— Choisir un fichier importé —</option></select></div>
      <label class="chk"><input type="checkbox" id="tr-dup" checked> Supprimer les doublons</label>
      <label class="chk"><input type="checkbox" id="tr-out" checked> Corriger les valeurs aberrantes</label>
      <label class="chk"><input type="checkbox" id="tr-norm" checked> Normaliser (Standard Scaler)</label>
      <label class="chk"><input type="checkbox" id="tr-feat" checked> Feature engineering (ratios, indicateurs)</label>
      <div class="frow" style="margin-top:8px"><span class="flbl">Format de sortie</span>
        <select id="tr-fmt" style="flex:1">
          <option value="parquet">Parquet (recommandé)</option>
          <option value="csv">CSV</option>
          <option value="json">JSON</option>
        </select></div>
      <label class="chk"><input type="checkbox" id="tr-save" checked> Sauvegarder dans le Data Lake</label>
      <div style="margin-top:10px;display:flex;gap:7px">
        <button class="btn btn-p" onclick="doTransform()">⚙ Nettoyer &amp; Transformer</button>
        <button class="btn" onclick="doQuality()">📊 Rapport qualité</button>
      </div>
    </div>
    <div class="card" id="tr-result">
      <div class="chd">Résultat</div>
      <div style="color:var(--mt);font-size:11px">Sélectionnez un fichier et lancez la transformation.</div>
    </div>
  </div>
  <div class="card">
    <div class="chd">Fichiers du Data Lake<span>
      <button class="btn sm" onclick="loadLake()">⟳</button>
    </span></div>
    <div id="lake-list"></div>
  </div>
</div>

<!-- ══ 5. ANOMALIES ══ -->
<div class="sec" id="sec-an">
  <div class="fbar">
    <button class="flt on" onclick="sf('ALL',this)">Toutes</button>
    <button class="flt" onclick="sf('HIGH',this)">HIGH</button>
    <button class="flt" onclick="sf('MEDIUM',this)">MEDIUM</button>
    <button class="flt" onclick="sf('LOW',this)">LOW</button>
    <button class="flt" onclick="sf('log',this,'st')">Logs</button>
    <button class="flt" onclick="sf('csv',this,'st')">CSV</button>
    <button class="flt" onclick="sf('json',this,'st')">JSON</button>
    <span style="margin-left:auto;display:flex;gap:5px;align-items:center">
      <input type="text" id="si" placeholder="Rechercher…" style="width:120px" oninput="sdly(this.value)">
      <select id="sor" style="width:130px" onchange="ldA()">
        <option value="detected_at">Date</option>
        <option value="composite_score">Score</option>
        <option value="criticality">Criticité</option>
      </select>
      <select id="ord" style="width:65px" onchange="ldA()">
        <option value="desc">↓ Desc</option><option value="asc">↑ Asc</option>
      </select>
    </span>
  </div>
  <div style="display:flex;gap:6px;margin-bottom:7px;align-items:center">
    <input type="checkbox" id="sa" onchange="selAll(this.checked)">
    <label for="sa" style="font-size:11px;color:var(--mt);cursor:pointer">Tout</label>
    <button class="btn sm btn-r" onclick="igBulk()">⊘ Ignorer sélection</button>
    <span style="margin-left:auto;font-size:10px;color:var(--mt)" id="acnt">—</span>
  </div>
  <div class="tw"><table>
    <thead><tr><th></th><th>#</th><th>Source</th><th>Type</th><th>Criticité</th><th>Score</th><th>IF</th><th>RF</th><th>XGB</th><th>Info</th><th>Validé</th><th>Actions</th></tr></thead>
    <tbody id="anTb"></tbody>
  </table></div>
  <div style="display:flex;gap:6px;margin-top:7px;align-items:center">
    <button class="btn sm" id="bprev" onclick="prevP()" disabled>← Préc.</button>
    <span style="font-size:10px;color:var(--mt)" id="pinf">Page 1</span>
    <button class="btn sm" id="bnext" onclick="nextP()">Suiv. →</button>
  </div>
  <div id="dtw" style="display:none">
    <div class="card" style="margin-top:9px">
      <div class="chd">Détail anomalie<span><button class="btn sm" onclick="cdt()">✕</button></span></div>
      <div class="dp" id="dtc"></div>
    </div>
  </div>
</div>

<!-- ══ 6. ALERTES ══ -->
<div class="sec" id="sec-al">
  <div class="krow">
    <div class="kpi" style="--kc:var(--rd)"><div class="klbl">HIGH actives</div><div class="kval" id="al-h">—</div></div>
    <div class="kpi" style="--kc:var(--wn)"><div class="klbl">MEDIUM</div><div class="kval" id="al-m">—</div></div>
    <div class="kpi" style="--kc:var(--gn)"><div class="klbl">Confirmées</div><div class="kval" id="al-ok">—</div></div>
    <div class="kpi" style="--kc:var(--ac)"><div class="klbl">Total en base</div><div class="kval" id="al-tot">—</div></div>
  </div>
  <div class="card">
    <div class="chd">Anomalies HIGH actives<span>
      <button class="btn sm btn-g" onclick="markAll()">✓ Tout confirmer</button>
      <button class="btn sm btn-r" onclick="ignAll()">⊘ Tout ignorer</button>
    </span></div>
    <div id="alist"></div>
  </div>
  <div class="g2">
    <div class="card"><div class="chd">Email SMTP</div>
      <div class="frow"><span class="flbl">Activé</span><label class="tgl"><input type="checkbox" id="eon"><span class="tsl"></span></label></div>
      <div class="frow"><span class="flbl">Destinataires</span><input type="text" id="edst" placeholder="admin@company.com" style="flex:1"></div>
      <div class="frow"><span class="flbl">SMTP host:port</span><input type="text" id="ehost" placeholder="smtp.gmail.com" style="width:150px"><input type="number" id="eport" placeholder="587" style="width:55px"></div>
      <div class="frow"><span class="flbl">Utilisateur</span><input type="email" id="eusr" style="flex:1"></div>
      <div class="frow"><span class="flbl">Mot de passe</span><input type="password" id="epwd" style="flex:1"></div>
      <div class="frow"><span class="flbl">Seuil</span><select id="ethr" style="width:90px"><option>HIGH</option><option>MEDIUM</option></select></div>
      <div style="display:flex;gap:6px;margin-top:6px">
        <button class="btn btn-p sm" onclick="saveAl()">Enregistrer</button>
        <button class="btn sm" onclick="tstAl('email')">Tester</button>
      </div>
    </div>
    <div class="card"><div class="chd">Webhook Slack / Teams / Discord</div>
      <div class="frow"><span class="flbl">Activé</span><label class="tgl"><input type="checkbox" id="won"><span class="tsl"></span></label></div>
      <div class="frow"><span class="flbl">URL</span><input type="text" id="wurl" placeholder="https://hooks.slack.com/…" style="flex:1"></div>
      <div class="frow"><span class="flbl">Type</span><select id="wtyp" style="width:90px"><option value="slack">Slack</option><option value="teams">Teams</option><option value="discord">Discord</option></select></div>
      <div style="display:flex;gap:6px;margin-top:6px">
        <button class="btn btn-p sm" onclick="saveAl()">Enregistrer</button>
        <button class="btn sm" onclick="tstAl('webhook')">Tester</button>
      </div>
    </div>
  </div>
</div>

<!-- ══ 7. RÉENTRAÎNEMENT ══ -->
<div class="sec" id="sec-rt">
  <div class="card">
    <div class="chd">Boucle de réentraînement RF + XGB
      <span><button class="btn btn-w" id="brt" onclick="doRT()">Réentraîner</button></span>
    </div>
    <div class="steps">
      <span class="step done">1 · Validation opérateur</span>
      <span class="step" id="st2">2 · Préparation dataset</span>
      <span class="step" id="st3">3 · Entraînement RF+XGB</span>
      <span class="step" id="st4">4 · Évaluation AUC/F1</span>
      <span class="step" id="st5">5 · Déploiement</span>
    </div>
  </div>
  <div class="g2">
    <div class="card"><div class="chd">Labels disponibles</div>
      <div class="dr"><span class="dk">Confirmées</span><span class="dv" id="rtc">—</span></div>
      <div class="dr"><span class="dk">Faux positifs</span><span class="dv" id="rtfp">—</span></div>
      <div class="dr"><span class="dk">Non validées</span><span class="dv" id="rtuv">—</span></div>
      <div class="dr"><span class="dk">Seuil requis</span><span class="dv">50 exemples</span></div>
      <div class="pw" style="margin-top:7px"><div class="pb" id="rtp" style="width:0%;background:var(--gn)"></div></div>
      <div style="font-size:10px;color:var(--mt);margin-top:3px" id="rtpct">0/50</div>
    </div>
    <div class="card"><div class="chd">Historique métriques</div><canvas id="cPerf" height="155"></canvas></div>
  </div>
  <div class="card">
    <div class="chd">Anomalies à valider<span>
      <button class="btn sm btn-g" onclick="bkVal(1)">Confirmer HIGH</button>
      <button class="btn sm btn-r" onclick="bkVal(-1)">Rejeter LOW</button>
    </span></div>
    <div class="tw"><table>
      <thead><tr><th>Source</th><th>Criticité</th><th>IF score</th><th>Composé</th><th>Info</th><th>Action</th></tr></thead>
      <tbody id="vtb"></tbody>
    </table></div>
  </div>
  <div class="card">
    <div class="chd">Journal<span><button class="btn sm" onclick="clearC('rtconsole')">Effacer</button></span></div>
    <div class="cons" id="rtconsole"><span class="lx">En attente de labels (50 min).</span>
</div>
  </div>
</div>

<!-- ══ 8. EXPORT ══ -->
<div class="sec" id="sec-ex">
  <div class="g2">
    <div class="card"><div class="chd">Exporter les anomalies</div>
      <div class="frow"><span class="flbl">Format</span>
        <select id="efmt" style="flex:1"><option value="csv">CSV (UTF-8 BOM)</option><option value="json">JSON</option></select></div>
      <div class="frow"><span class="flbl">Filtrer</span>
        <select id="ecrt" style="flex:1">
          <option value="all">Toutes</option>
          <option value="HIGH">HIGH uniquement</option>
          <option value="HIGH,MEDIUM">HIGH + MEDIUM</option>
        </select></div>
      <label class="chk"><input type="checkbox" id="eraw" checked> Inclure raw_text</label>
      <label class="chk"><input type="checkbox" id="esc"> Inclure scores ML</label>
      <div style="display:flex;gap:6px;margin-top:9px">
        <button class="btn btn-p" onclick="dlExp()">⤓ Télécharger</button>
        <button class="btn" onclick="prvExp()">Aperçu 5 lignes</button>
      </div>
      <div id="epv" style="display:none;margin-top:7px"></div>
    </div>
    <div class="card"><div class="chd">Dernier rapport de run</div>
      <div class="dp" id="rptc"><div style="color:var(--mt)">Aucun run effectué.</div></div>
      <div style="display:flex;gap:6px;margin-top:7px">
        <button class="btn sm" onclick="cpyR()">Copier JSON</button>
        <button class="btn sm" onclick="dlR()">Télécharger</button>
      </div>
    </div>
  </div>
  <div class="card"><div class="chd">Historique exports</div>
    <div id="ehist" style="font-size:11px;color:var(--mt)">Aucun export.</div>
  </div>
</div>

<div class="sbar">
  <span><span class="dot"></span> GAFI Pipeline</span>
  <span id="sbt">—</span><span id="sbtot">—</span><span id="sbr">—</span>
</div>

<script>
const C={ac:'#00D4FF',gn:'#7EE787',rd:'#FF4747',wn:'#F0A500',mt:'#8B949E',pu:'#a78bfa'};
Chart.defaults.color=C.mt;Chart.defaults.font={size:10,family:"'Courier New',monospace"};
let charts={},_rd={},_tab='ov',_st=null;
let _an={rows:[],total:0,pg:0,lm:50,f:'ALL',stp:'',sq:'',so:'detected_at',or:'desc'};
const cg={color:'#30363D',lineWidth:.5};
const co={responsive:true,maintainAspectRatio:true,plugins:{legend:{labels:{color:C.mt,boxWidth:9}}},scales:{x:{grid:cg},y:{grid:cg}}};

function go(t){
  document.querySelectorAll('.sec').forEach(s=>s.classList.remove('on'));
  document.querySelectorAll('.tab').forEach(b=>b.classList.remove('on'));
  document.getElementById('sec-'+t).classList.add('on');
  document.querySelectorAll('.tab').forEach(b=>{if(b.getAttribute('onclick').includes("'"+t+"'"))b.classList.add('on');});
  _tab=t;ref(t);
}
function rfr(){ref(_tab);}
async function ref(t){
  document.getElementById('sbt').textContent='Actualisé:'+new Date().toLocaleTimeString('fr-FR');
  if(t==='ov')await ldOv();else if(t==='pl')await ldPl();
  else if(t==='im')await ldIm();else if(t==='tr')await ldTr();
  else if(t==='an')await ldA();else if(t==='al')await ldAl();
  else if(t==='rt')await ldRt();else if(t==='ex')await ldRpt();
}
function ntf(m,k='ok'){const n=document.getElementById('ntf');n.textContent=m;n.className='ntf show n'+k;setTimeout(()=>n.classList.remove('show'),3000);}
function mk(id,cfg){if(charts[id])charts[id].destroy();charts[id]=new Chart(document.getElementById(id),cfg);}
async function api(u,o={}){const r=await fetch(u,o);if(!r.ok)throw new Error('HTTP '+r.status);return r.json();}
function bdg(c){const m={HIGH:'bH',MEDIUM:'bM',LOW:'bL'};return`<span class="b ${m[c]||'bun'}">${c||'—'}</span>`;}
function bdt(t){const m={log:'blog',csv:'bcsv',json:'bjson',txt:'btxt',xlsx:'bxlsx',parquet:'bcsv',tsv:'bcsv'};return`<span class="b ${m[t]||''}">${t||'—'}</span>`;}
function bdv(v){if(v===1)return'<span class="b bcf">Confirmé</span>';if(v===-1)return'<span class="b bfp">Faux pos.</span>';return'<span class="b bun">Non traité</span>';}
function sc(s){return s>=.7?C.rd:s>=.4?C.wn:C.gn;}
function clog(id,m,c='li'){const el=document.getElementById(id);const ts=new Date().toLocaleTimeString('fr-FR');el.innerHTML+=`<span class="${c}">[${ts}] ${m}</span>\n`;el.scrollTop=el.scrollHeight;}
function clearC(id){document.getElementById(id).innerHTML='';}
function closeModal(id){document.getElementById(id).classList.remove('show');}

// ── 1. TABLEAU DE BORD ──
async function ldOv(){
  const[st,tl,hs]=await Promise.all([api('/api/stats'),api('/api/timeline'),api('/api/score_histogram')]);
  const h=st.HIGH||0,m=st.MEDIUM||0,tot=st.total_anomalies||0;
  document.getElementById('kpiRow').innerHTML=`
    <div class="kpi" style="--kc:var(--ac)"><div class="klbl">Total anomalies</div><div class="kval">${tot.toLocaleString()}</div><div class="ksub">DB ${st.db_size_kb||0}KB · ${st.pipeline_runs||0} run(s)</div></div>
    <div class="kpi" style="--kc:var(--rd)"><div class="klbl">HIGH</div><div class="kval">${h}</div><div class="ksub">${tot?Math.round(h/tot*100):0}% du total</div></div>
    <div class="kpi" style="--kc:var(--wn)"><div class="klbl">MEDIUM</div><div class="kval">${m}</div><div class="ksub">${tot?Math.round(m/tot*100):0}% du total</div></div>
    <div class="kpi" style="--kc:var(--gn)"><div class="klbl">Dernier run</div><div class="kval" style="font-size:.95rem">${st.last_run?st.last_run.slice(11,16):'—'}</div><div class="ksub">${st.last_run?st.last_run.slice(0,10):'Jamais'}</div></div>`;
  const bh=document.getElementById('bhigh');bh.style.display=h>0?'block':'none';bh.textContent=h+' HIGH';
  document.getElementById('sbtot').textContent=tot+' anomalies';
  document.getElementById('sbr').textContent=(st.pipeline_runs||0)+' run(s)';
  const cd=tl.criticality_dist||{};
  mk('cPie',{type:'doughnut',data:{labels:['HIGH','MEDIUM','LOW'],datasets:[{data:[cd.HIGH||0,cd.MEDIUM||0,cd.LOW||0],backgroundColor:[C.rd+'99',C.wn+'99',C.gn+'99'],borderColor:[C.rd,C.wn,C.gn],borderWidth:1}]},options:{cutout:'65%',plugins:{legend:{labels:{color:C.mt}}}}});
  const runs=tl.runs||[];
  mk('cTl',{type:'bar',data:{labels:runs.map(r=>r.run_at?r.run_at.slice(5,16):''),datasets:[{label:'HIGH',data:runs.map(r=>r.high_count),backgroundColor:C.rd+'88',stack:'s'},{label:'MEDIUM',data:runs.map(r=>r.medium_count),backgroundColor:C.wn+'88',stack:'s'},{label:'LOW',data:runs.map(r=>r.low_count),backgroundColor:C.gn+'55',stack:'s'}]},options:{...co,scales:{x:{stacked:true,grid:cg},y:{stacked:true,grid:cg}}}});
  mk('cHist',{type:'bar',data:{labels:(hs.bins||[]).map(b=>b.toFixed(1)),datasets:[{data:hs.counts||[],backgroundColor:(hs.bins||[]).map(b=>b>=.7?C.rd+'99':b>=.4?C.wn+'99':C.gn+'99'),borderWidth:0}]},options:{...co,plugins:{legend:{display:false}}}});
  const src=tl.by_source||[];
  mk('cSrc',{type:'bar',data:{labels:src.map(s=>s.source_file.split('/').pop().slice(-14)),datasets:[{label:'Anomalies',data:src.map(s=>s.cnt),backgroundColor:C.ac+'88',borderWidth:0}]},options:{...co,indexAxis:'y',plugins:{legend:{display:false}}}});
  const ra=await api('/api/anomalies?criticality=HIGH&limit=10');
  document.getElementById('recTb').innerHTML=(ra.rows||[]).map(r=>`<tr>
    <td>${r.id}</td><td style="max-width:90px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${(r.source_file||'').split('/').pop().slice(-12)}</td>
    <td>${bdt(r.source_type)}</td><td>${bdg(r.criticality)}</td>
    <td style="color:${sc(r.composite_score)}">${(+r.composite_score).toFixed(3)}</td>
    <td style="color:var(--mt)">${(r.detected_at||'').slice(11,16)}</td>
    <td><button class="btn sm" onclick="opDt(${r.id})">Détail</button></td>
  </tr>`).join('')||'<tr><td colspan="7" style="color:var(--mt);padding:12px;text-align:center">Aucune anomalie HIGH.</td></tr>';
}

// ── 2. PIPELINE ──
async function ldPl(){
  const cfg=await api('/api/pipeline_config');
  document.getElementById('sl-c').value=cfg.contamination||8;
  document.getElementById('vl-c').textContent=(cfg.contamination||8)+'%';
  document.getElementById('sl-m').value=cfg.threshold_method||'iqr';
  document.getElementById('wif').value=cfg.weight_if||35;
  document.getElementById('wrf').value=cfg.weight_rf||40;
  document.getElementById('wxgb').value=cfg.weight_xgb||25;
  document.getElementById('p-ifc').textContent=(cfg.contamination||8)+'%';
  updW();
}
function updW(){
  const i=+document.getElementById('wif').value,r=+document.getElementById('wrf').value,x=+document.getElementById('wxgb').value,t=i+r+x;
  document.getElementById('vwif').textContent=i+'%';document.getElementById('vwrf').textContent=r+'%';document.getElementById('vwxgb').textContent=x+'%';
  document.getElementById('wtot').textContent=`Total:${t}%${t!==100?' ⚠':' ✓'}`;
}
async function saveCfg(){
  const b={contamination:+document.getElementById('sl-c').value,threshold_method:document.getElementById('sl-m').value,weight_if:+document.getElementById('wif').value,weight_rf:+document.getElementById('wrf').value,weight_xgb:+document.getElementById('wxgb').value};
  await api('/api/pipeline_config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)});
  ntf('Configuration enregistrée','ok');
}
async function saveRun(){
  await saveCfg();
  const b={include_uploads:document.getElementById('inc-up').checked,save_lake:document.getElementById('save-lake').checked};
  document.getElementById('rp').style.width='5%';
  clog('rc','Démarrage du pipeline…','li');
  await api('/api/pipeline_run',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)});
  const es=new EventSource('/api/pipeline_run/stream');
  let pct=5;
  es.onmessage=e=>{
    try{const d=JSON.parse(e.data);
      if(d.level==='END'){es.close();document.getElementById('rp').style.width='100%';clog('rc','✓ Terminé','lo');setTimeout(()=>ref('ov'),600);ntf('Pipeline terminé','ok');return;}
      const cl={INFO:'li',WARN:'lw',ERROR:'le',OK:'lo'}[d.level]||'li';
      clog('rc',d.msg,cl);pct=Math.min(pct+6,95);document.getElementById('rp').style.width=pct+'%';
    }catch{}
  };
  es.onerror=()=>{es.close();clog('rc','SSE fermé','lx');};
}

// ── 3. IMPORT FICHIERS ──
async function ldIm(){
  const uploads=await api('/api/uploads');
  document.getElementById('im-count').textContent=uploads.length+' fichier(s)';
  const lake=await api('/api/lake_files');
  document.getElementById('im-lake').textContent=lake.length+' fichier(s) dans le Data Lake';
  renderUploadList(uploads);
  // Populate transform file selector
  const sel=document.getElementById('tr-file');
  const cur=sel.value;
  sel.innerHTML='<option value="">— Choisir —</option>'+uploads.map(f=>`<option value="${f.filename}">${f.filename} (${f.size_kb}KB)</option>`).join('');
  if(cur)sel.value=cur;
}

function renderUploadList(uploads){
  const el=document.getElementById('upload-list');
  if(!uploads.length){el.innerHTML='<div style="padding:12px;color:var(--mt);font-size:11px">Aucun fichier importé.</div>';return;}
  el.innerHTML=uploads.map(f=>`<div class="file-item">
    ${bdt(f.ext.slice(1))}
    <span class="fname">${f.filename}</span>
    <span class="fsize">${f.size_kb}KB</span>
    <span style="color:var(--mt);font-size:10px;min-width:80px">${f.modified}</span>
    <button class="btn sm" onclick="previewFile('${f.filename}')">Aperçu</button>
    <button class="btn sm btn-p" onclick="analyzeFile('${f.filename}')">Analyser</button>
    <button class="btn sm btn-r" onclick="deleteUpload('${f.filename}')">✕</button>
  </div>`).join('');
}

async function uploadFiles(files){
  if(!files.length)return;
  document.getElementById('upload-progress').style.display='block';
  document.getElementById('up-prog').style.width='10%';
  document.getElementById('up-status').textContent=`Upload de ${files.length} fichier(s)…`;
  const fd=new FormData();
  for(const f of files)fd.append('files',f);
  try{
    const r=await fetch('/api/upload',{method:'POST',body:fd});
    const d=await r.json();
    document.getElementById('up-prog').style.width='100%';
    document.getElementById('up-status').textContent=`✓ ${d.count||0} fichier(s) importé(s)`;
    ntf(`${d.count||0} fichier(s) importé(s)`,'ok');
    await ldIm();
  }catch(e){
    document.getElementById('up-status').textContent='Erreur : '+e.message;
    ntf('Erreur upload','er');
  }
}

function handleDrop(e){
  e.preventDefault();document.getElementById('dz').classList.remove('hover');
  uploadFiles(e.dataTransfer.files);
}

async function previewFile(name){
  try{
    const d=await api(`/api/uploads/${encodeURIComponent(name)}/preview`);
    const cols=d.columns||[];
    document.getElementById('preview-content').innerHTML=
      `<div style="font-size:11px;color:var(--mt);margin-bottom:8px">${d.total_rows} enreg. · ${cols.length} colonnes</div>
       <div class="tw" style="max-height:260px"><table>
         <thead><tr>${cols.map(c=>`<th>${c}</th>`).join('')}</tr></thead>
         <tbody>${(d.rows||[]).map(r=>`<tr>${cols.map(c=>`<td style="color:var(--mt);max-width:100px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${r[c]||''}</td>`).join('')}</tr>`).join('')}</tbody>
       </table></div>`;
    document.getElementById('preview-modal').classList.add('show');
  }catch(e){ntf('Erreur aperçu : '+e.message,'er');}
}

async function analyzeFile(name){
  ntf(`Analyse de ${name} démarrée…`,'if');
  const b={threshold_method:'iqr',save_lake:false};
  try{
    await api(`/api/uploads/${encodeURIComponent(name)}/analyze`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)});
    go('pl');
    clearC('rc');
    const es=new EventSource('/api/pipeline_run/stream');
    es.onmessage=e=>{
      try{const d=JSON.parse(e.data);
        if(d.level==='END'){es.close();ntf('Analyse terminée','ok');setTimeout(()=>ref('ov'),500);return;}
        const cl={INFO:'li',WARN:'lw',ERROR:'le',OK:'lo'}[d.level]||'li';
        clog('rc',d.msg,cl);
      }catch{}
    };
    es.onerror=()=>es.close();
  }catch(e){ntf('Erreur : '+e.message,'er');}
}

async function deleteUpload(name){
  if(!confirm(`Supprimer ${name} ?`))return;
  try{
    await api(`/api/uploads/${encodeURIComponent(name)}`,{method:'DELETE'});
    ntf('Fichier supprimé','if');await ldIm();
  }catch(e){ntf('Erreur','er');}
}

async function loadUploads(){await ldIm();}

// ── 4. NETTOYAGE ──
async function ldTr(){
  await ldIm();
  const lake=await api('/api/lake_files');
  renderLakeList(lake);
}

function renderLakeList(files){
  const el=document.getElementById('lake-list');
  if(!files.length){el.innerHTML='<div style="padding:12px;color:var(--mt);font-size:11px">Data Lake vide.</div>';return;}
  el.innerHTML=files.map(f=>`<div class="file-item">
    ${bdt(f.filename.split('.').pop())}
    <span class="fname">${f.filename}</span>
    <span class="fsize">${f.size_kb}KB</span>
    <span style="color:var(--mt);font-size:10px;min-width:80px">${f.modified}</span>
  </div>`).join('');
}

async function loadLake(){
  const lake=await api('/api/lake_files');renderLakeList(lake);
}

async function doTransform(){
  const fname=document.getElementById('tr-file').value;
  if(!fname){ntf('Choisissez un fichier','if');return;}
  const body={
    filename:fname,
    remove_duplicates:document.getElementById('tr-dup').checked,
    fix_outliers:document.getElementById('tr-out').checked,
    save_lake:document.getElementById('tr-save').checked,
    lake_format:document.getElementById('tr-fmt').value,
  };
  try{
    const r=await api('/api/transform',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    const res=document.getElementById('tr-result');
    res.innerHTML=`<div class="chd">Résultat</div>
      <div class="dr"><span class="dk">Lignes avant</span><span class="dv">${r.rows_before}</span></div>
      <div class="dr"><span class="dk">Lignes après</span><span class="dv">${r.rows_after} (${r.rows_before-r.rows_after} doublons supprimés)</span></div>
      <div class="dr"><span class="dk">Features avant</span><span class="dv">${r.cols_before}</span></div>
      <div class="dr"><span class="dk">Features après</span><span class="dv" style="color:var(--ac)">${r.cols_after}</span></div>
      <div class="dr"><span class="dk">Avertissements avant</span><span class="dv" style="color:var(--wn)">${(r.quality_before.warnings||[]).join(', ')||'Aucun'}</span></div>
      <div class="dr"><span class="dk">Sauvegardé</span><span class="dv">${r.saved?'✓ '+r.lake_format.toUpperCase()+' dans le Data Lake':'Non'}</span></div>`;
    ntf('Transformation terminée ✓','ok');
    await loadLake();
  }catch(e){ntf('Erreur : '+e.message,'er');}
}

async function doQuality(){
  const fname=document.getElementById('tr-file').value;
  if(!fname){ntf('Choisissez un fichier','if');return;}
  try{
    const r=await api('/api/data_quality',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({filename:fname})});
    const warns=(r.warnings||[]);
    let html=`<div style="font-size:11px;color:var(--mt);margin-bottom:8px">
      ${r.total_rows} lignes · ${r.total_cols} colonnes · ${r.duplicate_rows} doublons
      ${warns.length?'<br><span style="color:var(--wn)">⚠ '+warns.join(' | ')+'</span>':''}
    </div><div class="tw" style="max-height:220px"><table>
      <thead><tr><th>Colonne</th><th>Type</th><th>% Nulls</th><th>Min</th><th>Max</th><th>Unique</th></tr></thead><tbody>`;
    for(const[col,info] of Object.entries(r.columns||{})){
      const barPct=100-info.null_pct;
      html+=`<tr>
        <td>${col}</td><td style="color:var(--mt)">${info.dtype}</td>
        <td><div class="q-bar"><div class="q-fill" style="width:${barPct}%;background:${info.null_pct>50?C.rd:info.null_pct>20?C.wn:C.gn}"></div></div>${info.null_pct}%</td>
        <td style="color:var(--mt)">${info.min??'—'}</td>
        <td style="color:var(--mt)">${info.max??'—'}</td>
        <td style="color:var(--mt)">${info.unique??'—'}</td>
      </tr>`;
    }
    html+='</tbody></table></div>';
    document.getElementById('quality-content').innerHTML=html;
    document.getElementById('quality-modal').classList.add('show');
  }catch(e){ntf('Erreur : '+e.message,'er');}
}

// ── 5. ANOMALIES ──
function sf(v,b,fld='criticality'){
  document.querySelectorAll('.fbar .flt').forEach(x=>x.classList.remove('on'));b.classList.add('on');
  _an.pg=0;if(fld==='criticality'){_an.f=v;_an.stp='';}else{_an.stp=v;_an.f='ALL';}ldA();
}
function sdly(v){clearTimeout(_st);_st=setTimeout(()=>{_an.sq=v;_an.pg=0;ldA();},350);}
async function ldA(){
  _an.so=document.getElementById('sor').value;_an.or=document.getElementById('ord').value;
  const p=new URLSearchParams({limit:_an.lm,offset:_an.pg*_an.lm,sort:_an.so,order:_an.or});
  if(_an.f!=='ALL')p.set('criticality',_an.f);
  if(_an.stp)p.set('source_type',_an.stp);
  if(_an.sq)p.set('search',_an.sq);
  const d=await api('/api/anomalies?'+p);
  _an.rows=d.rows||[];_an.total=d.total||0;rndrA();
  document.getElementById('acnt').textContent=`${_an.total} · p.${_an.pg+1}`;
  document.getElementById('bprev').disabled=_an.pg===0;
  document.getElementById('bnext').disabled=(_an.pg+1)*_an.lm>=_an.total;
  document.getElementById('pinf').textContent=`Page ${_an.pg+1}/${Math.ceil(_an.total/_an.lm)||1}`;
}
function rndrA(){
  document.getElementById('anTb').innerHTML=_an.rows.map(r=>`<tr id="ar${r.id}">
    <td><input type="checkbox" class="rcb" data-id="${r.id}"></td>
    <td style="color:var(--mt)">${r.id}</td>
    <td style="max-width:90px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:10px">${(r.source_file||'').split('/').pop().slice(-11)}</td>
    <td>${bdt(r.source_type)}</td><td>${bdg(r.criticality)}</td>
    <td style="color:${sc(r.composite_score||0)}">${(+(r.composite_score||0)).toFixed(3)}</td>
    <td style="color:${r.if_flag?C.gn:C.mt}">${r.if_flag?'✓':'—'}</td>
    <td style="color:${r.rf_flag?C.gn:C.mt}">${r.rf_flag?'✓':'—'}</td>
    <td style="color:${r.xgb_flag?C.gn:C.mt}">${r.xgb_flag?'✓':'—'}</td>
    <td style="max-width:80px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:var(--mt);font-size:10px">${r.log_level||r.entity_id||r.category||'—'}</td>
    <td>${bdv(r.validated)}</td>
    <td><div style="display:flex;gap:2px">
      <button class="btn sm" onclick="opDt(${r.id})">Détail</button>
      <button class="btn sm btn-g" onclick="valR(${r.id},1)">✓</button>
      <button class="btn sm btn-r" onclick="valR(${r.id},-1)">✗</button>
      <button class="btn sm" onclick="igR(${r.id})">⊘</button>
    </div></td>
  </tr>`).join('')||'<tr><td colspan="12" style="color:var(--mt);padding:12px;text-align:center">Aucune anomalie.</td></tr>';
}
function prevP(){if(_an.pg>0){_an.pg--;ldA();}}
function nextP(){if((_an.pg+1)*_an.lm<_an.total){_an.pg++;ldA();}}
function selAll(v){document.querySelectorAll('.rcb').forEach(c=>c.checked=v);}
async function igBulk(){
  const ids=[...document.querySelectorAll('.rcb:checked')].map(c=>+c.getAttribute('data-id'));
  if(!ids.length){ntf('Aucune sélection','if');return;}
  await api('/api/ignore_bulk',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({ids})});
  ntf(`${ids.length} ignorée(s)`,'if');ldA();
}
async function valR(id,v){
  await api(`/api/validate/${id}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({validated:v})});
  ntf(v===1?'Confirmée ✓':'Faux positif',v===1?'ok':'if');ldA();
}
async function igR(id){
  await api(`/api/ignore/${id}`,{method:'POST'});
  document.getElementById('ar'+id)?.remove();ntf('Ignorée','if');
}
async function opDt(id){
  const r=await api(`/api/anomaly/${id}`);
  const f={'ID':r.id,'Source':r.source_file,'Type':r.source_type,'Criticité':r.criticality,'Score composé':r.composite_score,'IF flag':r.if_flag,'IF score':r.if_score,'RF flag':r.rf_flag,'RF proba':r.rf_proba,'XGB flag':r.xgb_flag,'XGB score':r.xgb_risk_score,'Log level':r.log_level,'HTTP status':r.http_status,'Latence ms':r.latency_ms,'Entity ID':r.entity_id,'Catégorie':r.category,'Val1':r.numeric_val1,'Val2':r.numeric_val2,'Val3':r.numeric_val3,'Détecté le':r.detected_at,'Validé':r.validated===1?'Confirmé':r.validated===-1?'Faux positif':'Non traité','Note':r.operator_note||'—','Raw (200c)':r.raw_text?(r.raw_text+'').slice(0,200):'—'};
  document.getElementById('dtc').innerHTML=Object.entries(f).map(([k,v])=>`<div class="dr"><span class="dk">${k}</span><span class="dv">${v??'—'}</span></div>`).join('');
  const w=document.getElementById('dtw');w.style.display='block';w.scrollIntoView({behavior:'smooth',block:'nearest'});
}
function cdt(){document.getElementById('dtw').style.display='none';}

// ── 6. ALERTES ──
async function ldAl(){
  const st=await api('/api/stats');
  document.getElementById('al-h').textContent=st.HIGH||0;
  document.getElementById('al-m').textContent=st.MEDIUM||0;
  document.getElementById('al-ok').textContent=
    (await api('/api/anomalies?criticality=HIGH&limit=1')).total||0;
  document.getElementById('al-tot').textContent=st.total_anomalies||0;
  const d=await api('/api/anomalies?criticality=HIGH&limit=20&sort=composite_score&order=desc');
  const lst=document.getElementById('alist');
  if(!(d.rows||[]).length){lst.innerHTML='<div style="padding:11px;color:var(--mt);font-size:11px">Aucune alerte HIGH.</div>';return;}
  lst.innerHTML=(d.rows||[]).map(r=>`<div style="display:flex;align-items:center;gap:7px;padding:7px 9px;border-bottom:1px solid var(--bd)">
    ${bdg(r.criticality)}
    <span style="font-size:11px;flex:1">${(r.source_file||'').split('/').pop().slice(-14)} — <strong style="color:${sc(r.composite_score)}">${(+r.composite_score).toFixed(3)}</strong></span>
    <span style="font-size:10px;color:var(--mt)">${(r.detected_at||'').slice(11,16)}</span>
    <button class="btn sm btn-g" onclick="valR(${r.id},1)">✓</button>
    <button class="btn sm btn-r" onclick="igR(${r.id})">⊘</button>
  </div>`).join('');
  const cfg=await api('/api/alert_config');
  document.getElementById('eon').checked=cfg.email_enabled||false;
  document.getElementById('edst').value=cfg.email_recipients||'';
  document.getElementById('ethr').value=cfg.email_threshold||'HIGH';
  document.getElementById('won').checked=cfg.webhook_enabled||false;
  document.getElementById('wurl').value=cfg.webhook_url||'';
  document.getElementById('wtyp').value=cfg.webhook_type||'slack';
}
async function markAll(){
  const d=await api('/api/anomalies?criticality=HIGH&limit=100');
  for(const r of(d.rows||[]))await api(`/api/validate/${r.id}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({validated:1})});
  ntf('Toutes confirmées','ok');ldAl();
}
async function ignAll(){
  const d=await api('/api/anomalies?criticality=HIGH&limit=100');
  const ids=(d.rows||[]).map(r=>r.id);
  if(ids.length)await api('/api/ignore_bulk',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({ids})});
  ntf('Alertes ignorées','if');ldAl();
}
async function saveAl(){
  const b={email_enabled:document.getElementById('eon').checked,email_recipients:document.getElementById('edst').value,email_threshold:document.getElementById('ethr').value,webhook_enabled:document.getElementById('won').checked,webhook_url:document.getElementById('wurl').value,webhook_type:document.getElementById('wtyp').value};
  await api('/api/alert_config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)});
  ntf('Alertes enregistrées','ok');
}
async function tstAl(ch){
  try{const r=await api('/api/alert_test',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({channel:ch})});ntf(r.message||'Test OK','ok');}
  catch(e){ntf('Erreur : '+e.message,'er');}
}

// ── 7. RÉENTRAÎNEMENT ──
async function ldRt(){
  const s=await api('/api/retrain_status');
  document.getElementById('rtc').textContent=s.confirmed;
  document.getElementById('rtfp').textContent=s.false_positive;
  document.getElementById('rtuv').textContent=s.unvalidated;
  document.getElementById('rtp').style.width=s.progress_pct+'%';
  document.getElementById('rtpct').textContent=`${s.total_labeled}/50`;
  document.getElementById('brt').disabled=s.total_labeled<10;
  const runs=(await api('/api/timeline')).runs||[];
  mk('cPerf',{type:'bar',data:{labels:runs.slice(-6).map((_,i)=>`R${i+1}`),datasets:[{label:'HIGH',data:runs.slice(-6).map(r=>r.high_count),backgroundColor:C.rd+'88'},{label:'MEDIUM',data:runs.slice(-6).map(r=>r.medium_count),backgroundColor:C.wn+'88'}]},options:{...co}});
  const d=await api('/api/anomalies?limit=8&sort=composite_score&order=desc');
  const uv=(d.rows||[]).filter(r=>r.validated===0);
  document.getElementById('vtb').innerHTML=uv.map(r=>`<tr>
    <td style="max-width:90px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:10px">${(r.source_file||'').split('/').pop().slice(-11)}</td>
    <td>${bdg(r.criticality)}</td>
    <td style="color:var(--ac)">${r.if_score!=null?(+r.if_score).toFixed(3):'—'}</td>
    <td style="color:${sc(r.composite_score||0)}">${(+(r.composite_score||0)).toFixed(3)}</td>
    <td style="color:var(--mt);font-size:10px">${r.log_level||r.entity_id||r.category||'—'}</td>
    <td><div style="display:flex;gap:3px">
      <button class="btn sm btn-g" onclick="valR(${r.id},1)">Confirmer</button>
      <button class="btn sm btn-r" onclick="valR(${r.id},-1)">Faux pos.</button>
    </div></td>
  </tr>`).join('')||'<tr><td colspan="6" style="color:var(--mt);padding:9px">Toutes validées.</td></tr>';
}
async function bkVal(v){
  const f=v===1?'HIGH':'LOW';
  const d=await api(`/api/anomalies?criticality=${f}&limit=10`);
  for(const r of(d.rows||[]).filter(x=>x.validated===0).slice(0,10)){
    await api(`/api/validate/${r.id}`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({validated:v})});
  }
  ntf('Labels ajoutés',v===1?'ok':'if');ldRt();
}
async function doRT(){
  clog('rtconsole','Lancement…','lw');
  document.getElementById('st2').className='step active';
  try{
    await api('/api/retrain',{method:'POST'});
    const es=new EventSource('/api/pipeline_run/stream');
    es.onmessage=e=>{
      try{const d=JSON.parse(e.data);
        if(d.level==='END'){es.close();document.getElementById('st5').className='step done';ntf('Réentraînement terminé','ok');ldRt();return;}
        clog('rtconsole',d.msg,{INFO:'li',WARN:'lw',ERROR:'le',OK:'lo'}[d.level]||'li');
        if(d.msg.includes('RF'))document.getElementById('st3').className='step active';
        if(d.msg.includes('terminé')){document.getElementById('st4').className='step done';}
      }catch{}
    };
    es.onerror=()=>es.close();
  }catch(e){clog('rtconsole','Erreur:'+e.message,'le');ntf('Erreur','er');}
}

// ── 8. EXPORT ──
function dlExp(){
  const fmt=document.getElementById('efmt').value,crt=document.getElementById('ecrt').value;
  const raw=document.getElementById('eraw').checked,sc2=document.getElementById('esc').checked;
  window.location.href=`/api/export?format=${fmt}&criticality=${encodeURIComponent(crt)}&include_raw=${raw}&include_scores=${sc2}`;
  const h=document.getElementById('ehist');
  h.innerHTML=`<div style="padding:4px 0;border-bottom:1px solid var(--bd);color:var(--mt)">${new Date().toLocaleString('fr-FR')} — ${fmt.toUpperCase()} · ${crt}</div>`+h.innerHTML;
  ntf('Téléchargement démarré','ok');
}
async function prvExp(){
  const d=await api('/api/anomalies?limit=5&sort=composite_score&order=desc');
  const rows=d.rows||[],cols=['id','source_file','source_type','criticality','composite_score','if_flag','rf_flag','xgb_flag'];
  document.getElementById('epv').style.display='block';
  document.getElementById('epv').innerHTML=`<div class="tw"><table><thead><tr>${cols.map(c=>`<th>${c}</th>`).join('')}</tr></thead><tbody>${rows.map(r=>`<tr>${cols.map(c=>`<td style="color:var(--mt)">${r[c]??'—'}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
}
async function ldRpt(){
  try{const r=await api('/api/report');_rd=r;document.getElementById('rptc').innerHTML=Object.entries(r).map(([k,v])=>`<div class="dr"><span class="dk">${k}</span><span class="dv">${Array.isArray(v)?v.join(', '):(v??'—')}</span></div>`).join('');}
  catch{document.getElementById('rptc').innerHTML='<div style="color:var(--mt)">Aucun run.</div>';}
}
function cpyR(){navigator.clipboard&&navigator.clipboard.writeText(JSON.stringify(_rd,null,2));ntf('Copié','ok');}
function dlR(){const b=new Blob([JSON.stringify(_rd,null,2)],{type:'application/json'});const a=document.createElement('a');a.href=URL.createObjectURL(b);a.download='gafi_report_'+Date.now()+'.json';a.click();ntf('Téléchargé','ok');}

// ── INIT ──
document.getElementById('sbt').textContent=new Date().toLocaleTimeString('fr-FR');
ref('ov');
setInterval(()=>{if(_tab==='ov')ref('ov');},30000);
</script></body></html>"""


def start_dashboard(host="127.0.0.1", port=5000, debug=False, threaded=True):
    init_db()
    log.info(f"[L7] Dashboard → http://{host}:{port}")
    app.run(host=host, port=port, debug=debug, threaded=threaded, use_reloader=False)


def start_dashboard_thread(host="127.0.0.1", port=5000):
    t = threading.Thread(target=start_dashboard, args=(host, port, False, True),
                         daemon=True, name="DashboardThread")
    t.start()
    log.info(f"[L7] Thread démarré → http://{host}:{port}")
    return t


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(name)s] %(levelname)s — %(message)s")
    start_dashboard(debug=True)
