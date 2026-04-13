"""
╔══════════════════════════════════════════════════════════════════════════════╗
║  LAYER 4 — DÉTECTION ML                                                    ║
║  Isolation Forest (non supervisé) + Random Forest + XGBoost (supervisés)   ║
║  Exécution parallèle via ThreadPoolExecutor                                 ║
╚══════════════════════════════════════════════════════════════════════════════╝
"""

import os, pickle, logging, threading
import numpy as np
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, roc_auc_score, f1_score
from sklearn.utils.class_weight import compute_class_weight
import xgboost as xgb
from layer3_preprocessing import get_ml_features

log = logging.getLogger("GAFI.L4")

MODEL_DIR = os.path.join(os.path.dirname(__file__), "data", "models")
MIN_LABELS = 50
os.makedirs(MODEL_DIR, exist_ok=True)
_lock = threading.Lock()


def _X(df, feats):
    return df[feats].fillna(0).replace([np.inf, -np.inf], 0).values.astype(np.float32)

def _save(obj, name):
    with _lock:
        with open(os.path.join(MODEL_DIR, f"{name}.pkl"), "wb") as f:
            pickle.dump(obj, f)
    log.info(f"[L4] Modèle sauvegardé : {name}.pkl")

def _load(name):
    p = os.path.join(MODEL_DIR, f"{name}.pkl")
    if not os.path.exists(p): return None
    with open(p, "rb") as f: return pickle.load(f)


class IsolationForestDetector:
    NAME = "isolation_forest"

    def __init__(self, contamination=0.08, n_estimators=200):
        self.contamination = contamination
        self.n_estimators  = n_estimators
        self._trained = False
        self.features = []
        self.model    = None
        saved = _load(self.NAME)
        if saved:
            self.model = saved.get("model"); self.features = saved.get("features", [])
            self._trained = True

    def fit(self, df):
        feats = get_ml_features(df)
        if not feats: return self
        X = _X(df, feats)
        self.model = IsolationForest(contamination=self.contamination,
                                      n_estimators=self.n_estimators,
                                      random_state=42, n_jobs=-1)
        self.model.fit(X)
        self.features = feats; self._trained = True
        _save({"model": self.model, "features": feats}, self.NAME)
        log.info(f"[L4.IF] Entraîné : {len(df)} × {len(feats)} features")
        return self

    def predict(self, df):
        if not self._trained or self.model is None:
            df["if_flag"] = 0; df["if_score"] = 0.0; return df
        feats = self.features or get_ml_features(df)
        for f in feats:
            if f not in df.columns: df[f] = 0.0
        X = _X(df, feats)
        preds  = self.model.predict(X)
        scores = self.model.score_samples(X)
        df["if_flag"]  = (preds == -1).astype(int)
        df["if_score"] = scores
        log.info(f"[L4.IF] {int(df['if_flag'].sum())} anomalies / {len(df)}")
        return df

    def refit(self, df):
        return self.fit(df)


class RandomForestDetector:
    NAME = "random_forest"

    def __init__(self):
        self._trained = False; self.features = []; self.model = None
        self.metrics  = {}
        saved = _load(self.NAME)
        if saved:
            self.model = saved.get("model"); self.features = saved.get("features", [])
            self.metrics = saved.get("metrics", {}); self._trained = True

    def fit(self, df, label_col="label"):
        if label_col not in df.columns: return self
        labeled = df[df[label_col].notna()].copy()
        if len(labeled) < MIN_LABELS:
            log.warning(f"[L4.RF] Trop peu de labels ({len(labeled)})"); return self
        feats = [f for f in get_ml_features(labeled) if f != label_col]
        X = _X(labeled, feats); y = labeled[label_col].astype(int).values
        X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.2, stratify=y, random_state=42)
        cw = dict(zip(*np.unique(y_tr, return_counts=False),
                      compute_class_weight("balanced", classes=np.unique(y_tr), y=y_tr)))
        self.model = RandomForestClassifier(n_estimators=150, max_depth=12,
                                             class_weight=cw, random_state=42, n_jobs=-1)
        self.model.fit(X_tr, y_tr)
        self.features = feats; self._trained = True
        y_pred = self.model.predict(X_te)
        try:
            auc = roc_auc_score(y_te, self.model.predict_proba(X_te)[:, 1])
        except: auc = 0.0
        f1 = f1_score(y_te, y_pred, zero_division=0)
        self.metrics = {"auc": round(auc, 3), "f1": round(f1, 3), "n_train": len(labeled)}
        _save({"model": self.model, "features": feats, "metrics": self.metrics}, self.NAME)
        log.info(f"[L4.RF] Entraîné — AUC={auc:.3f} F1={f1:.3f}")
        return self

    def predict(self, df):
        if not self._trained or self.model is None:
            df["rf_flag"] = 0; df["rf_proba"] = 0.0; return df
        for f in self.features:
            if f not in df.columns: df[f] = 0.0
        X = _X(df, self.features)
        df["rf_flag"]  = self.model.predict(X)
        df["rf_proba"] = self.model.predict_proba(X)[:, 1]
        log.info(f"[L4.RF] {int(df['rf_flag'].sum())} anomalies / {len(df)}")
        return df

    def feature_importance(self):
        if not self._trained: return pd.DataFrame()
        return pd.DataFrame({"feature": self.features,
                             "importance": self.model.feature_importances_}
                            ).sort_values("importance", ascending=False)


class XGBoostDetector:
    NAME = "xgboost"

    def __init__(self):
        self._trained = False; self.features = []; self.model = None
        self.metrics  = {}
        saved = _load(self.NAME)
        if saved:
            self.model = saved.get("model"); self.features = saved.get("features", [])
            self.metrics = saved.get("metrics", {}); self._trained = True

    def fit(self, df, label_col="label"):
        if label_col not in df.columns: return self
        labeled = df[df[label_col].notna()].copy()
        if len(labeled) < MIN_LABELS: return self
        feats = [f for f in get_ml_features(labeled) if f != label_col]
        X = _X(labeled, feats); y = labeled[label_col].astype(int).values
        X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.2, stratify=y, random_state=42)
        n_neg, n_pos = np.bincount(y_tr)
        self.model = xgb.XGBClassifier(
            n_estimators=200, max_depth=5, learning_rate=0.08,
            scale_pos_weight=n_neg/max(n_pos, 1),
            eval_metric="logloss", random_state=42, n_jobs=-1, verbosity=0,
        )
        self.model.fit(X_tr, y_tr, eval_set=[(X_te, y_te)], verbose=False)
        self.features = feats; self._trained = True
        y_pred = self.model.predict(X_te)
        try:
            auc = roc_auc_score(y_te, self.model.predict_proba(X_te)[:, 1])
        except: auc = 0.0
        f1 = f1_score(y_te, y_pred, zero_division=0)
        self.metrics = {"auc": round(auc, 3), "f1": round(f1, 3), "n_train": len(labeled)}
        _save({"model": self.model, "features": feats, "metrics": self.metrics}, self.NAME)
        log.info(f"[L4.XGB] Entraîné — AUC={auc:.3f} F1={f1:.3f}")
        return self

    def predict(self, df):
        if not self._trained or self.model is None:
            df["xgb_flag"] = 0; df["xgb_risk_score"] = 0.0; return df
        for f in self.features:
            if f not in df.columns: df[f] = 0.0
        X = _X(df, self.features)
        df["xgb_flag"]       = self.model.predict(X)
        df["xgb_risk_score"] = self.model.predict_proba(X)[:, 1]
        log.info(f"[L4.XGB] {int(df['xgb_flag'].sum())} anomalies / {len(df)}")
        return df


class MLDetectionLayer:
    def __init__(self, contamination: float = 0.08):
        self.if_det  = IsolationForestDetector(contamination=contamination)
        self.rf_det  = RandomForestDetector()
        self.xgb_det = XGBoostDetector()

    def fit_all(self, df, label_col="label"):
        log.info("[L4] Entraînement des 3 modèles…")
        with ThreadPoolExecutor(max_workers=3, thread_name_prefix="Fit") as ex:
            futs = {ex.submit(self.if_det.fit, df): "IF",
                    ex.submit(self.rf_det.fit, df, label_col): "RF",
                    ex.submit(self.xgb_det.fit, df, label_col): "XGB"}
            for f in as_completed(futs):
                name = futs[f]
                try: f.result(); log.info(f"[L4] ✓ {name}")
                except Exception as e: log.error(f"[L4] ✗ {name}: {e}")
        return self

    def predict_all(self, df):
        log.info(f"[L4] Prédiction parallèle — {len(df)} enreg.")
        df = df.copy()
        results = {}; rlock = threading.Lock()

        def _pred(name, det, d):
            out = det.predict(d.copy())
            with rlock: results[name] = out

        with ThreadPoolExecutor(max_workers=3, thread_name_prefix="Pred") as ex:
            futs = {ex.submit(_pred, "IF", self.if_det, df): "IF",
                    ex.submit(_pred, "RF", self.rf_det, df): "RF",
                    ex.submit(_pred, "XGB", self.xgb_det, df): "XGB"}
            for f in as_completed(futs):
                try: f.result()
                except Exception as e: log.error(f"[L4] Pred error: {e}")

        cols_map = {"IF": ["if_flag","if_score"], "RF": ["rf_flag","rf_proba"], "XGB": ["xgb_flag","xgb_risk_score"]}
        for mn, cols in cols_map.items():
            for col in cols:
                df[col] = results[mn][col].values if mn in results and col in results[mn].columns else 0
        return df

    def retrain_from_feedback(self, df, label_col="label"):
        log.info(f"[L4] Réentraînement depuis feedback — {len(df)} enreg.")
        return self.fit_all(df, label_col)

    def models_status(self) -> dict:
        return {
            "isolation_forest": {"trained": self.if_det._trained, "features": len(self.if_det.features)},
            "random_forest":    {"trained": self.rf_det._trained, "metrics": self.rf_det.metrics},
            "xgboost":          {"trained": self.xgb_det._trained, "metrics": self.xgb_det.metrics},
        }

    def feature_importances(self) -> dict:
        return {
            "random_forest": self.rf_det.feature_importance().to_dict("records"),
        }
