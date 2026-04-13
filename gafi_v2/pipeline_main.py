"""
╔══════════════════════════════════════════════════════════════════════════════╗
║  GAFI — ORCHESTRATEUR PRINCIPAL                                             ║
║  Pipeline Big Data 7 couches · IUT De Douala · Expert'IZ · GL-B 2024-2025  ║
╚══════════════════════════════════════════════════════════════════════════════╝

Usage :
  python pipeline_main.py --mode demo      # Génère + analyse + dashboard
  python pipeline_main.py --mode batch     # Traite data/raw/ et s'arrête
  python pipeline_main.py --mode stream    # Surveille en temps réel
  python pipeline_main.py --mode dashboard # Seulement le dashboard web
"""

import os, sys, time, logging, argparse, datetime, threading, json

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [%(name)-14s]  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            os.path.join(os.path.dirname(__file__), "data", "gafi.log"),
            encoding="utf-8"
        ),
    ],
)
log = logging.getLogger("GAFI.Main")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE_DIR)

from layer1_sources    import FileSourceManager, build_event, FileImporter
from layer2_parsers    import parse_batch
from layer3_preprocessing import preprocess
from layer4_models     import MLDetectionLayer
from layer5_scoring    import run_scoring
from layer6_alerts     import (AlertConfig, run_persistence_and_alerts,
                               log_pipeline_run, get_validated_for_retrain,
                               init_db, db_stats)
from layer7_dashboard  import start_dashboard_thread


class GAFIPipeline:
    """
    Orchestrateur des 7 couches GAFI.
    Modes : batch | stream | demo | dashboard
    """

    def __init__(self, alert_config: AlertConfig = None,
                 threshold_method: str = "iqr",
                 start_dashboard: bool = True,
                 dashboard_port: int = 5000,
                 retrain_every: int = 5,
                 contamination: float = 0.08):

        self.alert_config     = alert_config or AlertConfig()
        self.threshold_method = threshold_method
        self.contamination    = contamination
        self._run_count       = 0
        self._retrain_every   = retrain_every
        self._lock            = threading.Lock()
        self.source_mgr       = FileSourceManager()
        self.importer         = FileImporter()
        self.ml               = MLDetectionLayer(contamination=contamination)
        init_db()

        if start_dashboard:
            start_dashboard_thread(port=dashboard_port)
            log.info(f"Dashboard → http://127.0.0.1:{dashboard_port}")

        log.info("Pipeline GAFI initialisé ✓")

    # ── Traitement d'un lot d'événements ─────────────────────────────────────

    def _process(self, events: list, save_lake: bool = False) -> dict:
        if not events:
            return {"status": "empty"}

        import time as _time; t0 = _time.time()
        fnames = [e.filename for e in events]

        # L2 — Parsing
        df_raw = parse_batch(events)
        if df_raw.empty:
            log.warning("[Main] Aucune donnée parsée")
            return {"status": "no_data"}
        log.info(f"[Main] L2 → {len(df_raw)} enreg.")

        # L3 — Prétraitement
        df_prep = preprocess(df_raw, save_lake=save_lake)
        log.info(f"[Main] L3 → {len(df_prep.columns)} features")

        # L4 — ML
        self.ml.fit_all(df_prep)
        df_pred = self.ml.predict_all(df_prep)

        # L5 — Scoring
        df_sc, report = run_scoring(df_pred, self.threshold_method)

        # L6 — Persistance + alertes
        run_persistence_and_alerts(df_sc, report, self.alert_config)
        dur = round(_time.time() - t0, 2)
        log_pipeline_run(fnames, report["total"], report["HIGH"],
                         report["MEDIUM"], report["LOW"], dur)

        self._run_count += 1
        if self._run_count % self._retrain_every == 0:
            self._retrain()

        self._print_summary(report, dur)
        return {"status": "OK", **report, "duration_sec": dur}

    def _retrain(self):
        df = get_validated_for_retrain()
        if df.empty:
            log.info("[Main] Réentraînement ignoré — pas de labels")
            return
        df_p = preprocess(df)
        self.ml.retrain_from_feedback(df_p, "label")
        log.info(f"[Main] Réentraînement terminé ({len(df)} exemples)")

    def _print_summary(self, rep: dict, dur: float):
        h, m, l = rep["HIGH"], rep["MEDIUM"], rep["LOW"]
        t = rep["total"]
        print(f"""
┌─────────────────────────────────────────────────────────┐
│  RUN #{self._run_count:03d}  ·  {t:5d} enreg.  ·  {dur:.1f}s
│  HIGH   [{'█'*min(h,40):<40}] {h}
│  MEDIUM [{'▓'*min(m,40):<40}] {m}
│  LOW    [{'░'*min(l,40):<40}] {l}
└─────────────────────────────────────────────────────────┘""")

    # ── Modes ─────────────────────────────────────────────────────────────────

    def run_batch(self, directory: str = None) -> dict:
        directory = directory or os.path.join(BASE_DIR, "data", "raw")
        log.info(f"[Batch] Scan de : {directory}")
        n = self.source_mgr.inject_directory(directory)
        if n == 0:
            log.warning("[Batch] Aucun fichier supporté")
            return {"status": "no_files"}
        events = []
        while not self.source_mgr.event_queue.empty():
            events.append(self.source_mgr.event_queue.get_nowait())
        return self._process(events)

    def run_stream(self, max_idle: int = None):
        log.info("[Stream] Mode streaming actif…")
        self.source_mgr.start(use_scheduler=True)
        last = time.time(); batch_window = 3.0
        while True:
            evts = []
            deadline = time.time() + batch_window
            while time.time() < deadline:
                try:
                    ev = self.source_mgr.event_queue.get(timeout=0.5)
                    evts.append(ev); last = time.time()
                except Exception:
                    pass
            if evts:
                log.info(f"[Stream] Lot de {len(evts)} fichier(s)")
                with self._lock:
                    self._process(evts)
            if max_idle and time.time() - last > max_idle:
                log.info("[Stream] Timeout idle — arrêt"); break

    def run_demo(self):
        log.info("[Demo] Génération de données synthétiques…")
        self._generate_demo_data()
        result = self.run_batch()
        stats  = db_stats()
        log.info(f"""
┌─────────────────────────────────────────────────────────┐
│  DÉMO GAFI — Résultat final                             │
│  Anomalies en base : {stats['total_anomalies']:>5}                          │
│    HIGH            : {stats['HIGH']:>5}                          │
│    MEDIUM          : {stats['MEDIUM']:>5}                          │
│  Pipeline runs     : {stats['pipeline_runs']:>5}                          │
│  Dashboard         : http://127.0.0.1:5000              │
└─────────────────────────────────────────────────────────┘""")
        return result

    def _generate_demo_data(self):
        """Génère des fichiers de test si data_generator est disponible."""
        raw_dir = os.path.join(BASE_DIR, "data", "raw")
        os.makedirs(raw_dir, exist_ok=True)
        try:
            # Essaie d'importer depuis gafi_pipeline (projet précédent)
            prev = os.path.join(os.path.dirname(BASE_DIR), "gafi_pipeline")
            if os.path.exists(prev):
                sys.path.insert(0, prev)
            from data_generator import generate_all
            generate_all(500, 300, 200, 0.09)
            log.info("[Demo] Données générées via data_generator")
            return
        except ImportError:
            pass
        # Génération minimale inline
        import random, json as _json, numpy as _np, pandas as _pd

        # Logs
        lines = []
        for i in range(300):
            lvl = random.choices(["INFO","DEBUG","WARNING","ERROR","CRITICAL"],
                                 weights=[50,20,15,10,5])[0]
            lat  = random.randint(8000,25000) if random.random()<0.1 else random.randint(12,800)
            st   = random.choice([500,503]) if random.random()<0.08 else random.choice([200,201,404])
            mod  = random.choice(["auth","payment","inventory","api"])
            ip   = f"192.168.{random.randint(0,254)}.{random.randint(1,254)}"
            uid  = f"USR{random.randint(10000,99999)}"
            from datetime import datetime as _dt
            ts   = _dt.now().strftime("%Y-%m-%d %H:%M:%S")
            lines.append(f"[{ts}] [{lvl}] {mod} | {ip} | {uid} | GET /api/data | HTTP {st} | {lat}ms")
        with open(os.path.join(raw_dir, "app_logs.log"), "w") as f:
            f.write("\n".join(lines))

        n = 200
        df = _pd.DataFrame({
            "client_id":       [f"CLT{i:06d}" for i in range(n)],
            "age":             _np.random.randint(18,75,n).astype(float),
            "country":         _np.random.choice(["CM","SN","CI","GH","FR"], n),
            "status":          _np.random.choice(["ACTIVE","INACTIVE","SUSPENDED"], n),
            "balance_fcfa":    _np.random.uniform(0,50000,n),
            "transaction_cnt": _np.random.randint(0,200,n).astype(float),
            "created_at":      ["2026-01-01"]*n,
        })
        df.loc[:10, "balance_fcfa"]    = _np.random.uniform(-50000,-1,11)
        df.loc[11:15, "age"]           = [0,150,200,-5,999]
        df.to_csv(os.path.join(raw_dir, "clients.csv"), index=False)

        products = [{"product_id":f"PRD{i:05d}","name":f"Product {i}",
                     "category":random.choice(["Electronics","Software","Hardware"]),
                     "price_fcfa":round(random.uniform(-1000 if random.random()<.08 else 500,500000),2),
                     "stock_qty":random.randint(-5 if random.random()<.05 else 0,5000),
                     "sold_qty":random.randint(0,500),"last_restock":"2026-01-01"}
                    for i in range(150)]
        with open(os.path.join(raw_dir, "products.json"), "w") as f:
            _json.dump(products, f, indent=2)
        log.info("[Demo] Données synthétiques minimales générées")


# ══════════════════════════════════════════════════════════════════════════════
# CLI
# ══════════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description="GAFI — Pipeline Big Data de détection d'anomalies")
    parser.add_argument("--mode",     choices=["batch","stream","demo","dashboard"], default="demo")
    parser.add_argument("--dir",      default=os.path.join(BASE_DIR,"data","raw"))
    parser.add_argument("--threshold",choices=["iqr","percentile"], default="iqr")
    parser.add_argument("--port",     type=int, default=5000)
    parser.add_argument("--no-dash",  action="store_true")
    parser.add_argument("--retrain-every", type=int, default=5)
    parser.add_argument("--contamination", type=float, default=0.08)
    args = parser.parse_args()

    print(r"""
 ██████╗  █████╗ ███████╗██╗
██╔════╝ ██╔══██╗██╔════╝██║
██║  ███╗███████║█████╗  ██║
██║   ██║██╔══██║██╔══╝  ██║
╚██████╔╝██║  ██║██║     ██║
 ╚═════╝ ╚═╝  ╚═╝╚═╝     ╚═╝
Gestion Automatisée des Fichiers Internes
IUT De Douala · Expert'IZ · GL-B 2024-2025
""")

    alert_cfg = AlertConfig(email_enabled=False, webhook_enabled=False, min_criticality="HIGH")

    pipeline = GAFIPipeline(
        alert_config=alert_cfg,
        threshold_method=args.threshold,
        start_dashboard=not args.no_dash,
        dashboard_port=args.port,
        retrain_every=args.retrain_every,
        contamination=args.contamination,
    )

    try:
        if args.mode == "batch":
            pipeline.run_batch(args.dir)
            if not args.no_dash:
                log.info("Dashboard actif — Ctrl+C pour quitter")
                while True: time.sleep(5)
        elif args.mode == "stream":
            pipeline.run_stream()
        elif args.mode == "demo":
            pipeline.run_demo()
            if not args.no_dash:
                log.info(f"Dashboard → http://127.0.0.1:{args.port}")
                log.info("Ctrl+C pour quitter")
                while True: time.sleep(5)
        elif args.mode == "dashboard":
            log.info(f"Dashboard seul → http://127.0.0.1:{args.port}")
            while True: time.sleep(5)
    except KeyboardInterrupt:
        log.info("Arrêt demandé. À bientôt !")


if __name__ == "__main__":
    os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)
    main()
