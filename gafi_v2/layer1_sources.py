"""
╔══════════════════════════════════════════════════════════════════════════════╗
║  LAYER 1 — SOURCES, WATCHER & FILE IMPORTER                                ║
║  • Watcher automatique (inotify / polling / scheduler)                      ║
║  • Import manuel de fichiers locaux (CSV, JSON, LOG, TXT, XLSX, Parquet)    ║
║  • Détection de type automatique                                            ║
║  • FileEvent unifié avec SHA-256 pour déduplication                         ║
╚══════════════════════════════════════════════════════════════════════════════╝
"""

import os, re, time, queue, hashlib, logging, threading, schedule
from pathlib import Path
from datetime import datetime
from dataclasses import dataclass, field
from typing import Callable, List, Optional

log = logging.getLogger("GAFI.L1")

SUPPORTED_EXT = {".log", ".csv", ".json", ".txt", ".xlsx", ".parquet", ".tsv"}
DEFAULT_WATCH  = os.path.join(os.path.dirname(__file__), "data", "raw")
UPLOAD_DIR     = os.path.join(os.path.dirname(__file__), "data", "uploads")
POLL_INTERVAL  = 5


@dataclass
class FileEvent:
    path:        str
    ext:         str
    event_type:  str        # created | modified | manual | upload | batch
    size_bytes:  int
    sha256:      str
    original_name: str = ""
    detected_at: str  = field(default_factory=lambda: datetime.now().isoformat())
    metadata:    dict = field(default_factory=dict)

    @property
    def filename(self):
        return os.path.basename(self.path)

    def to_dict(self):
        return {"path": self.path, "ext": self.ext, "event_type": self.event_type,
                "size_bytes": self.size_bytes, "sha256": self.sha256,
                "filename": self.filename, "detected_at": self.detected_at,
                "original_name": self.original_name or self.filename}


def _sha256(path: str) -> str:
    h = hashlib.sha256()
    try:
        with open(path, "rb") as f:
            while buf := f.read(65536): h.update(buf)
    except OSError:
        return ""
    return h.hexdigest()


def build_event(path: str, etype: str = "manual", original_name: str = "") -> Optional[FileEvent]:
    ext = Path(path).suffix.lower()
    if ext not in SUPPORTED_EXT:
        return None
    try:
        size = os.path.getsize(path)
        sha  = _sha256(path)
    except OSError:
        return None
    return FileEvent(path=path, ext=ext, event_type=etype,
                     size_bytes=size, sha256=sha,
                     original_name=original_name or os.path.basename(path))


# ── Polling fallback ──────────────────────────────────────────────────────────

class _PollingWatcher(threading.Thread):
    def __init__(self, watch_dir, q, hashes, stop):
        super().__init__(daemon=True, name="PollingWatcher")
        self._dir, self._q, self._h, self._stop = watch_dir, q, hashes, stop

    def run(self):
        log.info(f"[L1] Polling actif — scan /{POLL_INTERVAL}s")
        while not self._stop.is_set():
            for fname in os.listdir(self._dir):
                path = os.path.join(self._dir, fname)
                if not os.path.isfile(path): continue
                ev = build_event(path, "modified")
                if not ev: continue
                etype = "created" if path not in self._h else "modified"
                if self._h.get(path) != ev.sha256:
                    self._h[path] = ev.sha256
                    ev.event_type = etype
                    self._q.put(ev)
                    log.info(f"[L1] {etype.upper()} → {ev.filename}")
            self._stop.wait(POLL_INTERVAL)


class _SchedulerWatcher(threading.Thread):
    def __init__(self, watch_dir, q, interval_min, stop):
        super().__init__(daemon=True, name="SchedulerWatcher")
        self._dir, self._q, self._stop, self._seen = watch_dir, q, stop, set()
        schedule.every(interval_min).minutes.do(self._scan)

    def _scan(self):
        count = 0
        for fname in os.listdir(self._dir):
            path = os.path.join(self._dir, fname)
            if os.path.isfile(path):
                ev = build_event(path, "scheduled")
                if ev and path not in self._seen:
                    self._seen.add(path); self._q.put(ev); count += 1
        if count: log.info(f"[L1] Scheduler → {count} fichier(s)")

    def run(self):
        while not self._stop.is_set():
            schedule.run_pending(); time.sleep(1)


# ── FileImporter — import manuel / upload ─────────────────────────────────────

class FileImporter:
    """
    Importe des fichiers locaux dans le pipeline.
    Copie vers data/uploads/, construit un FileEvent.
    """

    def __init__(self, upload_dir: str = UPLOAD_DIR):
        self.upload_dir = upload_dir
        os.makedirs(upload_dir, exist_ok=True)

    def import_file(self, src_path: str, event_type: str = "upload") -> Optional[FileEvent]:
        """Importe un fichier depuis n'importe quel chemin local."""
        if not os.path.isfile(src_path):
            log.error(f"[L1.Import] Fichier introuvable : {src_path}")
            return None
        ext = Path(src_path).suffix.lower()
        if ext not in SUPPORTED_EXT:
            log.warning(f"[L1.Import] Extension non supportée : {ext}")
            return None
        import shutil
        fname    = os.path.basename(src_path)
        dst_path = os.path.join(self.upload_dir, fname)
        # Évite les conflits de noms
        base, e = os.path.splitext(fname)
        counter = 1
        while os.path.exists(dst_path):
            dst_path = os.path.join(self.upload_dir, f"{base}_{counter}{e}")
            counter += 1
        shutil.copy2(src_path, dst_path)
        ev = build_event(dst_path, event_type, original_name=fname)
        log.info(f"[L1.Import] {fname} → {dst_path} ({os.path.getsize(dst_path)} B)")
        return ev

    def import_bytes(self, data: bytes, filename: str) -> Optional[FileEvent]:
        """Importe depuis des bytes (upload HTTP multipart)."""
        ext = Path(filename).suffix.lower()
        if ext not in SUPPORTED_EXT:
            return None
        os.makedirs(self.upload_dir, exist_ok=True)
        dst = os.path.join(self.upload_dir, filename)
        base, e = os.path.splitext(filename)
        counter = 1
        while os.path.exists(dst):
            dst = os.path.join(self.upload_dir, f"{base}_{counter}{e}")
            counter += 1
        with open(dst, "wb") as f:
            f.write(data)
        ev = build_event(dst, "upload", original_name=filename)
        log.info(f"[L1.Upload] {filename} → {dst}")
        return ev

    def list_uploads(self) -> list:
        """Liste les fichiers déjà importés."""
        result = []
        for fname in sorted(os.listdir(self.upload_dir)):
            path = os.path.join(self.upload_dir, fname)
            if os.path.isfile(path):
                result.append({
                    "filename": fname, "path": path,
                    "size_kb":  round(os.path.getsize(path) / 1024, 1),
                    "ext":      Path(path).suffix.lower(),
                    "modified": datetime.fromtimestamp(os.path.getmtime(path)).strftime("%Y-%m-%d %H:%M"),
                })
        return result

    def delete_upload(self, filename: str) -> bool:
        path = os.path.join(self.upload_dir, os.path.basename(filename))
        if os.path.isfile(path):
            os.remove(path); return True
        return False


# ── FileSourceManager — point d'entrée public ─────────────────────────────────

class FileSourceManager:
    def __init__(self, watch_dir: str = DEFAULT_WATCH, scheduler_min: int = 10):
        self.watch_dir   = watch_dir
        self.importer    = FileImporter()
        self.event_queue: queue.Queue = queue.Queue()
        self._hashes:    dict = {}
        self._stop       = threading.Event()
        self._threads    = []
        self._callbacks: List[Callable] = []
        os.makedirs(watch_dir, exist_ok=True)
        self._initial_scan()

    def _initial_scan(self):
        n = 0
        for fname in os.listdir(self.watch_dir):
            path = os.path.join(self.watch_dir, fname)
            ev = build_event(path, "initial")
            if ev: self._hashes[path] = ev.sha256; n += 1
        log.info(f"[L1] Scan initial : {n} fichier(s) dans {self.watch_dir}")

    def start(self, use_scheduler: bool = True):
        try:
            from watchdog.observers import Observer
            from watchdog.events import FileSystemEventHandler

            class _H(FileSystemEventHandler):
                def __init__(self_, q, h):
                    self_._q, self_._h = q, h
                def _push(self_, path, etype):
                    ev = build_event(path, etype)
                    if not ev: return
                    if self_._h.get(path) == ev.sha256: return
                    self_._h[path] = ev.sha256; self_._q.put(ev)
                def on_created(self_, e):
                    if not e.is_directory: self_._push(e.src_path, "created")
                def on_modified(self_, e):
                    if not e.is_directory: self_._push(e.src_path, "modified")

            obs = Observer()
            obs.schedule(_H(self.event_queue, self._hashes), self.watch_dir, recursive=False)
            obs.start(); self._threads.append(obs)
            log.info("[L1] Watchdog (inotify) actif")
        except Exception as e:
            log.warning(f"[L1] Watchdog indispo ({e}) → polling")
            p = _PollingWatcher(self.watch_dir, self.event_queue, self._hashes, self._stop)
            p.start(); self._threads.append(p)

        if use_scheduler:
            s = _SchedulerWatcher(self.watch_dir, self.event_queue, 10, self._stop)
            s.start(); self._threads.append(s)

        d = threading.Thread(target=self._dispatch, daemon=True, name="Dispatcher")
        d.start(); self._threads.append(d)
        log.info("[L1] FileSourceManager démarré ✓")

    def stop(self):
        self._stop.set()

    def _dispatch(self):
        while not self._stop.is_set():
            try:
                ev = self.event_queue.get(timeout=1)
                for cb in self._callbacks:
                    try: cb(ev)
                    except Exception as e: log.error(f"[L1] Callback error: {e}")
            except queue.Empty:
                continue

    def register_callback(self, fn: Callable):
        self._callbacks.append(fn)

    def inject_file(self, path: str):
        ev = build_event(path, "manual")
        if ev: self.event_queue.put(ev)

    def inject_directory(self, directory: str) -> int:
        count = 0
        for fname in sorted(os.listdir(directory)):
            path = os.path.join(directory, fname)
            if os.path.isfile(path):
                ev = build_event(path, "batch")
                if ev: self.event_queue.put(ev); count += 1
        log.info(f"[L1] Batch : {count} fichier(s) depuis {directory}")
        return count

    def stats(self) -> dict:
        return {"watch_dir": self.watch_dir, "known_files": len(self._hashes),
                "queue_pending": self.event_queue.qsize(),
                "uploads": len(self.importer.list_uploads())}
