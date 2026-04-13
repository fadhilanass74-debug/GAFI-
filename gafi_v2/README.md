# GAFI — Gestion Automatisée des Fichiers Internes
**Pipeline Big Data 7 couches · Détection d'anomalies par ML · Dashboard web complet**

> IUT De Douala · Expert'IZ Consulting · GL-B 2024-2025
> Auteur : MBOUOMBOUO FANKAP ANASS FADHIL — 23I02296

---

## Vue d'ensemble

GAFI est un pipeline générique de détection d'anomalies dans des fichiers internes d'entreprise. Il peut être intégré dans **n'importe quel projet** qui produit des données tabulaires, des logs ou des fichiers JSON. Le système ingère les fichiers, les nettoie, les analyse ligne par ligne avec trois modèles de Machine Learning, et présente les résultats dans un dashboard web interactif.

```
Fichiers (CSV, JSON, LOG, TXT, XLSX, Parquet, TSV)
       │
       ▼
┌──────────────────────────────────────────────────────────────────────┐
│ L1 Sources & Import   →  L2 Parsing   →  L3 Prétraitement           │
│ L4 ML (IF ‖ RF ‖ XGB) →  L5 Scoring  →  L6 Alertes + SQLite        │
│                                       →  L7 Dashboard Flask         │
│ ↑_______________ Boucle de réentraînement __________________________|│
└──────────────────────────────────────────────────────────────────────┘
```

---

## Installation

```bash
# Cloner / copier le projet
cd gafi_v2/

# Installer les dépendances
pip install pandas scikit-learn xgboost flask watchdog schedule pyarrow openpyxl numpy

# Lancer en mode démo (génère des données + pipeline + dashboard)
python pipeline_main.py --mode demo
```

Dashboard disponible sur **http://127.0.0.1:5000**

---

## Structure des fichiers

```
gafi_v2/
├── layer1_sources.py       # L1 : Watcher + Import de fichiers locaux
├── layer2_parsers.py       # L2 : Parseurs multi-format → DataFrame unifié
├── layer3_preprocessing.py # L3 : Nettoyage, transformation, feature engineering
├── layer4_models.py        # L4 : Isolation Forest + Random Forest + XGBoost
├── layer5_scoring.py       # L5 : Scoring agrégé + seuillage IQR/percentile
├── layer6_alerts.py        # L6 : Alertes email/webhook + SQLite + exports
├── layer7_dashboard.py     # L7 : Dashboard Flask 8 onglets + 28 routes API
├── pipeline_main.py        # Orchestrateur principal (CLI)
├── README.md
└── data/
    ├── raw/                # Fichiers sources surveillés
    ├── uploads/            # Fichiers importés manuellement
    ├── lake/               # Data Lake (Parquet / CSV / JSON)
    ├── results/            # Résultats ML analysés
    ├── models/             # Modèles entraînés (pickle)
    ├── db/gafi.sqlite      # Base de données SQLite
    └── exports/            # Exports CSV/JSON générés
```

---

## Modes de lancement

```bash
# Démo complète (génère données synthétiques + run + dashboard)
python pipeline_main.py --mode demo

# Batch : traite data/raw/ et s'arrête
python pipeline_main.py --mode batch

# Batch sur un dossier custom
python pipeline_main.py --mode batch --dir /chemin/vers/mes/fichiers

# Streaming : surveille data/raw/ en temps réel
python pipeline_main.py --mode stream

# Dashboard seul (sans pipeline)
python pipeline_main.py --mode dashboard

# Options avancées
python pipeline_main.py --mode demo \
    --threshold percentile \
    --port 8080 \
    --contamination 0.10 \
    --retrain-every 3
```

---

## Architecture des 7 couches

### Couche 1 — Sources & Import (`layer1_sources.py`)

**Rôle** : Détecter et importer les fichiers à traiter.

**Fonctionnalités :**
- **Watcher automatique** : inotify (Linux, temps réel) avec fallback polling toutes les 5s
- **Scheduler cron** : scan périodique configurable (via lib `schedule`)
- **Import manuel** depuis n'importe quel chemin local
- **Upload HTTP** : réception de fichiers via l'API `/api/upload`
- **Déduplication SHA-256** : évite de traiter deux fois le même fichier
- **FileEvent unifié** : objet de contrat entre L1 et L2

**Formats supportés** : `.log` `.csv` `.tsv` `.json` `.txt` `.xlsx` `.parquet`

```python
from layer1_sources import FileSourceManager, FileImporter

# Watcher automatique
mgr = FileSourceManager(watch_dir="data/raw")
mgr.register_callback(mon_handler)
mgr.start()

# Import manuel d'un fichier local
importer = FileImporter()
ev = importer.import_file("/home/user/ventes_Q3.csv")

# Import depuis bytes (upload web)
ev = importer.import_bytes(bytes_data, "rapport.json")
```

---

### Couche 2 — Parseurs multi-format (`layer2_parsers.py`)

**Rôle** : Convertir n'importe quel format en un DataFrame pandas unifié à 26 colonnes.

**Parseurs :**

| Format | Stratégie |
|--------|-----------|
| `.log` | Regex GAFI + fallback générique (timestamp + niveau) |
| `.csv` / `.tsv` | Mapping automatique des colonnes vers le schéma unifié |
| `.json` | Aplatissement récursif (`_flatten`) + mapping |
| `.txt` | Détection de timestamps et niveaux de log |
| `.xlsx` | Conversion via openpyxl + parseur CSV |
| `.parquet` | Chargement direct ou adaptation si schéma différent |

**Schéma unifié (26 colonnes garanties en sortie) :**
```
record_id, source_file, source_type, ingested_at, timestamp,
hour, day_of_week, is_weekend,
log_level, module, ip_address, user_id, http_method, http_route, http_status, latency_ms,
entity_id, entity_type, numeric_val1, numeric_val2, numeric_val3,
category, status, raw_text, file_size_kb, parse_warnings
```

```python
from layer1_sources import build_event
from layer2_parsers import parse_file, parse_batch

ev = build_event("mon_fichier.csv", "manual")
df = parse_file(ev)          # Un fichier
df = parse_batch([ev1, ev2]) # Plusieurs fichiers concaténés
```

---

### Couche 3 — Prétraitement & Transformation (`layer3_preprocessing.py`)

**Rôle** : Nettoyer, encoder, normaliser et enrichir les données.

**Étapes :**

1. **Rapport qualité** : null%, doublons, min/max/moyenne, avertissements
2. **Nettoyage** :
   - Suppression des colonnes >95% nulles
   - Déduplication par (source_file + raw_text)
   - Correction des outliers métier (latence, HTTP status, valeurs extrêmes)
   - Imputation par médiane (numériques) / "UNKNOWN" (catégorielles)
3. **Encodage** :
   - LabelEncoder avec cache (cohérence entre runs)
   - Encodage ordinal sémantique (log_level : DEBUG=0…CRITICAL=4)
   - One-hot classes HTTP
4. **Normalisation** : StandardScaler ou MinMaxScaler (au choix)
5. **Feature engineering** :
   - `is_slow`, `is_very_slow`, `is_critical` (logs)
   - `is_neg_val1/2`, `oversold`, `sell_ratio` (produits)
   - `is_night`, `is_peak`, `hour_sin/cos` (temporel)
   - `pre_risk_score` (score heuristique pré-ML)
6. **Export Data Lake** : Parquet / CSV / JSON

```python
from layer3_preprocessing import preprocess, transform_file, data_quality_report, save_to_lake

# Pipeline complet
df_enrichi = preprocess(df, save_lake=True, lake_format="parquet")

# Transformation à la demande
df_clean = transform_file(df, {
    "remove_duplicates": True,
    "fix_outliers": True,
    "normalize_method": "standard",
    "save_lake": True,
    "lake_format": "parquet",
    "name": "ventes_Q3",
})

# Rapport qualité avant traitement
rapport = data_quality_report(df)
print(rapport["warnings"])  # ['age: 73% valeurs nulles', ...]
```

---

### Couche 4 — Détection ML (`layer4_models.py`)

**Rôle** : Détecter les anomalies avec 3 modèles complémentaires en parallèle.

| Modèle | Type | Quand actif | Sortie |
|--------|------|-------------|--------|
| **Isolation Forest** | Non supervisé | Toujours | `if_flag`, `if_score` |
| **Random Forest** | Supervisé | Si ≥50 labels | `rf_flag`, `rf_proba` |
| **XGBoost** | Supervisé | Si ≥50 labels | `xgb_flag`, `xgb_risk_score` |

Les 3 modèles s'exécutent via `ThreadPoolExecutor` — pas de blocage en séquence.

```python
from layer4_models import MLDetectionLayer

ml = MLDetectionLayer(contamination=0.08)

# Entraîne les 3 modèles (IF toujours, RF+XGB si colonne 'label' présente)
ml.fit_all(df_prep)

# Prédit en parallèle
df_avec_scores = ml.predict_all(df_prep)

# Métriques RF et XGB
status = ml.models_status()
# {"isolation_forest": {"trained": True, "features": 45},
#  "random_forest": {"trained": True, "metrics": {"auc": 0.91, "f1": 0.87}}, ...}

# Importance des features (Random Forest)
fi = ml.feature_importances()
```

---

### Couche 5 — Scoring & Seuillage (`layer5_scoring.py`)

**Rôle** : Agréger les scores des 3 modèles et classifier en LOW / MEDIUM / HIGH.

**Vote pondéré** (configurable) :
```
composite_score = IF×0.35 + RF×0.40 + XGB×0.25
```

**Seuillage dynamique** (deux méthodes) :

| Méthode | Calcul | Usage recommandé |
|---------|--------|-----------------|
| `iqr` | `seuil = Q3 + k×IQR` | Données avec outliers (défaut) |
| `percentile` | `seuil = percentile(75)` et `percentile(92)` | Distribution connue |

```python
from layer5_scoring import run_scoring

df_scored, rapport = run_scoring(
    df_pred,
    method="iqr",
    weights={"if": 35, "rf": 40, "xgb": 25}
)
# df_scored contient les colonnes : composite_score, consensus_flag, criticality
```

---

### Couche 6 — Alertes & Persistance (`layer6_alerts.py`)

**Rôle** : Persister les anomalies, envoyer des alertes, exporter les résultats.

**Base de données SQLite** (tables) :
- `anomalies` : tous les enregistrements HIGH et MEDIUM avec leurs scores
- `pipeline_runs` : historique des exécutions (durée, compteurs)
- `alert_log` : journal des alertes envoyées

**Canaux d'alerte :**
- Email SMTP (Gmail, Outlook, serveur custom)
- Webhook Slack / Microsoft Teams / Discord / URL générique

**Exports :**
- CSV (UTF-8 BOM, compatible Excel)
- JSON (orient records, pour API)

```python
from layer6_alerts import AlertConfig, run_persistence_and_alerts

alert_cfg = AlertConfig(
    email_enabled=True,
    smtp_host="smtp.gmail.com", smtp_port=587,
    smtp_user="gafi@company.com", smtp_password="app_password",
    email_recipients=["admin@company.com", "equipe@company.com"],
    webhook_enabled=True,
    webhook_url="https://hooks.slack.com/services/XXX/YYY/ZZZ",
    webhook_type="slack",          # slack | teams | discord | generic
    min_criticality="HIGH",
)

layer6_result = run_persistence_and_alerts(df_scored, rapport, alert_cfg, export_csv=True)
```

---

### Couche 7 — Dashboard Web (`layer7_dashboard.py`)

**Rôle** : Interface complète Flask + Chart.js pour piloter le pipeline.

**8 onglets fonctionnels :**

| Onglet | Fonctionnalités |
|--------|-----------------|
| **Tableau de bord** | KPI temps réel, 4 graphiques (camembert, timeline, histogramme score, par source), activité récente |
| **Pipeline ML** | Configurer contamination IF / méthode seuillage / pondération, lancer le pipeline avec logs SSE en temps réel |
| **Import fichiers** | Upload drag-and-drop multi-fichiers, aperçu des données, analyse à la demande, suppression |
| **Nettoyage** | Sélection fichier importé, options de transformation, rapport qualité interactif, visualisation Data Lake |
| **Anomalies** | Table paginée, filtres (criticité + type), recherche texte, tri, détail complet, validation opérateur (✓ / ✗ / ⊘), sélection multiple |
| **Alertes** | Centre d'alertes HIGH, confirmation/rejet en masse, configuration email SMTP + webhook avec test |
| **Réentraînement** | Suivi progression labels, validation anomalies pour feedback, lancer RF+XGB retrain avec SSE, métriques AUC/F1 |
| **Export** | Téléchargement CSV/JSON filtré, aperçu 5 lignes, rapport JSON du run, historique des exports |

**28 routes API REST :**

```
GET  /                              → Dashboard HTML
GET  /api/health                    → Health check
GET  /api/stats                     → KPI globaux (SQLite)
GET  /api/anomalies                 → Liste avec filtres + pagination
GET  /api/anomaly/<id>              → Détail d'une anomalie
GET  /api/timeline                  → Données graphiques (runs + distribution)
GET  /api/score_histogram           → Histogramme composite_score
POST /api/validate/<id>             → Valider / rejeter anomalie
POST /api/ignore/<id>               → Ignorer une anomalie
POST /api/ignore_bulk               → Ignorer une sélection
GET  /api/retrain_status            → État labels + métriques modèles
POST /api/retrain                   → Lancer le réentraînement
POST /api/pipeline_run              → Lancer le pipeline complet
GET  /api/pipeline_run/stream       → SSE : logs temps réel
GET/POST /api/pipeline_config       → Lire/sauvegarder la config
GET/POST /api/alert_config          → Lire/sauvegarder alertes
POST /api/alert_test                → Tester email ou webhook
POST /api/upload                    → Upload multi-fichiers
GET  /api/uploads                   → Lister les fichiers importés
DELETE /api/uploads/<filename>      → Supprimer un fichier importé
GET  /api/uploads/<filename>/preview → Aperçu 50 premières lignes
POST /api/uploads/<filename>/analyze → Analyser un fichier importé
POST /api/transform                 → Nettoyer + transformer + sauvegarder
POST /api/data_quality              → Rapport qualité d'un fichier
GET  /api/lake_files                → Lister le Data Lake
GET  /api/export                    → Télécharger CSV ou JSON
GET  /api/report                    → Dernier rapport de run JSON
```

---

## Intégration dans un projet existant

GAFI est conçu pour s'intégrer dans n'importe quel projet Python :

```python
from gafi_v2.pipeline_main import GAFIPipeline
from gafi_v2.layer6_alerts import AlertConfig
from gafi_v2.layer1_sources import FileImporter

# Configuration des alertes
alert_cfg = AlertConfig(
    webhook_enabled=True,
    webhook_url="https://hooks.slack.com/...",
    webhook_type="slack",
    min_criticality="HIGH",
)

# Initialisation
pipeline = GAFIPipeline(
    alert_config=alert_cfg,
    threshold_method="iqr",        # iqr | percentile
    contamination=0.08,            # taux d'anomalies estimé
    start_dashboard=True,
    dashboard_port=5000,
    retrain_every=5,               # réentraîne tous les 5 runs
)

# Option A — Analyser un dossier complet
rapport = pipeline.run_batch("/chemin/vers/mes/fichiers")

# Option B — Importer et analyser un fichier spécifique
importer = FileImporter()
ev = importer.import_file("/home/user/logs_production.log")
# Puis lancer le pipeline qui inclura automatiquement data/uploads/

# Option C — Surveillance temps réel
pipeline.run_stream()

# Option D — Accès direct aux couches
from gafi_v2.layer1_sources import build_event
from gafi_v2.layer2_parsers import parse_file
from gafi_v2.layer3_preprocessing import preprocess, data_quality_report
from gafi_v2.layer4_models import MLDetectionLayer
from gafi_v2.layer5_scoring import run_scoring

ev   = build_event("mon_fichier.csv", "manual")
df   = parse_file(ev)
qr   = data_quality_report(df)        # rapport qualité
df_p = preprocess(df)
ml   = MLDetectionLayer()
ml.fit_all(df_p)
df_s = ml.predict_all(df_p)
df_f, rep = run_scoring(df_s)
```

---

## Nouveautés v2

### Import de fichiers locaux (Couche 1)
- Upload drag-and-drop depuis le navigateur (onglet "Import fichiers")
- Import programmatique depuis n'importe quel chemin local
- Support XLSX et Parquet en plus de CSV/JSON/LOG/TXT/TSV
- Aperçu des 50 premières lignes avant analyse
- Gestion des doublons de noms de fichiers

### Nettoyage et transformation (Couche 3)
- Rapport qualité interactif : % nulls, min/max, doublons, avertissements
- Transformation configurable depuis le dashboard : supprimer doublons, corriger outliers, normaliser
- Export direct vers le Data Lake en Parquet, CSV ou JSON
- Feature engineering automatique : 50+ features générées depuis 26 colonnes d'entrée

### Analyse ligne par ligne (Pipeline)
- Chaque ligne du fichier est traitée individuellement par les 3 modèles ML
- Score composite par ligne avec niveau de criticité LOW/MEDIUM/HIGH
- Détail complet par anomalie : tous les scores IF/RF/XGB + données métier originales

### Dashboard 8 onglets
- Logs SSE (Server-Sent Events) en temps réel pendant les runs
- Notifications toast non-bloquantes
- Modals pour aperçu fichier et rapport qualité
- Pagination côté serveur pour les grandes tables

### Fonctionnalités transversales
- **Boucle de réentraînement** : les anomalies validées par l'opérateur alimentent RF et XGB
- **Configuration persistée** en mémoire (JSON configurable pour prod)
- **Health check** `/api/health` pour monitoring externe
- **Multi-projet** : importer GAFI comme module dans n'importe quelle app Python

---

## Formats de fichiers supportés

| Extension | Parser | Détection automatique |
|-----------|--------|----------------------|
| `.log` | Regex GAFI + générique | Timestamp + niveau log |
| `.csv` | pandas + mapping colonnes | Colonnes métier → schéma unifié |
| `.tsv` | pandas (sep=\\t) | Idem CSV |
| `.json` | Aplatissement + mapping | Array ou dict racine |
| `.txt` | Lignes + regex timestamp | Logs non structurés |
| `.xlsx` | openpyxl → CSV interne | Première feuille |
| `.parquet` | pyarrow | Schéma unifié ou générique |

---

## Base de données SQLite — Schéma

```sql
-- Anomalies détectées
CREATE TABLE anomalies (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    record_id       TEXT,           -- ID unique de l'enregistrement
    source_file     TEXT,           -- Nom du fichier source
    source_type     TEXT,           -- log | csv | json | txt | xlsx | parquet
    detected_at     TEXT,           -- ISO datetime
    criticality     TEXT,           -- LOW | MEDIUM | HIGH
    composite_score REAL,           -- Score agrégé [0, 1]
    if_flag         INTEGER,        -- 1 si Isolation Forest détecte anomalie
    rf_flag         INTEGER,        -- 1 si Random Forest détecte anomalie
    xgb_flag        INTEGER,        -- 1 si XGBoost détecte anomalie
    consensus_flag  INTEGER,        -- 1 si majorité des modèles s'accordent
    log_level       TEXT,           -- DEBUG | INFO | WARNING | ERROR | CRITICAL
    http_status     REAL,           -- Code HTTP (logs applicatifs)
    latency_ms      REAL,           -- Latence en ms (logs)
    entity_id       TEXT,           -- client_id / product_id / ...
    entity_type     TEXT,           -- client | product | transaction | generic
    numeric_val1    REAL,           -- age / price / montant
    numeric_val2    REAL,           -- balance / stock
    numeric_val3    REAL,           -- transactions / sold_qty
    category        TEXT,           -- pays / catégorie produit
    status_field    TEXT,           -- ACTIVE | INACTIVE | SUSPENDED
    raw_text        TEXT,           -- Ligne brute (500 premiers caractères)
    validated       INTEGER DEFAULT 0,  -- 0=non traité | 1=confirmé | -1=faux positif
    operator_note   TEXT            -- Note de l'opérateur
);

-- Historique des runs pipeline
CREATE TABLE pipeline_runs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    run_at       TEXT,
    source_files TEXT,   -- JSON array des fichiers traités
    total_rows   INTEGER, high_count INTEGER,
    medium_count INTEGER, low_count  INTEGER,
    duration_sec REAL,   status TEXT
);
```

---

## Dépendances

```
pandas>=1.5          # Traitement tabulaire
scikit-learn>=1.2    # Isolation Forest, Random Forest, preprocessing
xgboost>=1.7         # XGBoost Classifier
flask>=2.3           # Serveur web dashboard
watchdog>=3.0        # Watcher inotify (Linux)
schedule>=1.2        # Scheduler cron-like
pyarrow>=10.0        # Format Parquet
openpyxl>=3.1        # Lecture fichiers Excel .xlsx
numpy>=1.23          # Calculs numériques
```

---

## Licence

Projet académique — IUT De Douala, Département Génie Informatique.
Stage Expert'IZ Consulting, 16 Février – 12 Mai 2026.
