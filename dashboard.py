#!/usr/bin/env python3
"""
dashboard.py — Strangers Project Archive Dashboard

A local web interface for running and monitoring archive pipeline tools.
Runs entirely on your machine — no internet required.

Usage:
    python3 tools/dashboard.py --archive-root /path/to/archive

Or just: python3 tools/dashboard.py
(will prompt for archive root on first launch)

Setup (one-time):
    pip3 install flask
    brew install tesseract
    pip3 install pytesseract Pillow
"""

import argparse
import csv
import json
import os
import re
import subprocess
import sys
import threading
import webbrowser
from datetime import datetime
from pathlib import Path

from flask import Flask, Response, jsonify, redirect, render_template, request, url_for

# ---------------------------------------------------------------------------
# Pipeline stage registry
# Each entry defines one automatable stage. Add future tools here.
# ---------------------------------------------------------------------------
PIPELINE_STAGES = [
    {
        "id": "separate",
        "label": "Separation",
        "description": "Classify files as stories or releases, rename, and move from 00_Raw/.",
        "marks_columns": ["separated", "releases_converted"],
        "ready_when": lambda row: not row.get("separated", "").strip(),
        "script": "separate_releases.py",
        "script_args": lambda folder, archive_root: [
            "--archive-root", str(archive_root),
            "--folder", folder,
            "--verbose",
        ],
    },
    # Future stages — add here as tools are built:
    # {
    #     "id": "ingest",
    #     "label": "Ingestion",
    #     "description": "Add all stories in a folder to the database.",
    #     "marks_columns": ["ingested"],
    #     "ready_when": lambda row: (
    #         row.get("cleaning_reviewed", "").strip()
    #         and not row.get("ingested", "").strip()
    #     ),
    #     "script": "ingest.py",
    #     "script_args": lambda folder, archive_root: [...],
    # },
]

CSV_COLUMNS = [
    "folder", "location", "separated", "releases_converted",
    "curated", "cleaning_reviewed", "ingested", "notes",
]

# Human-readable labels for each CSV column shown in the table
COLUMN_LABELS = {
    "separated": "Separated",
    "releases_converted": "Releases Converted",
    "curated": "Curated",
    "cleaning_reviewed": "Cleaning Reviewed",
    "ingested": "Ingested",
}

# ---------------------------------------------------------------------------
# App setup
# ---------------------------------------------------------------------------

tools_dir = Path(__file__).parent.resolve()
config_file = tools_dir / "dashboard_config.txt"

app = Flask(__name__, template_folder=str(tools_dir / "templates"))

# Simple global state — this is a single-user local tool
_archive_root = None  # Optional[Path]
_active_run = None   # Optional[dict] — {"stage_id": ..., "folder": ..., "proc": ...}
_run_lock = threading.Lock()

# ---------------------------------------------------------------------------
# Config helpers
# ---------------------------------------------------------------------------

def load_archive_root():
    if config_file.exists():
        path = Path(config_file.read_text().strip())
        if path.exists():
            return path
    return None


def save_archive_root(path: Path):
    config_file.write_text(str(path))


def get_archive_root():
    return _archive_root


# ---------------------------------------------------------------------------
# Archive log helpers
# ---------------------------------------------------------------------------

def read_log(archive_root: Path) -> list:
    log_path = archive_root / "archive_log.csv"
    if not log_path.exists():
        return []
    with open(log_path, newline="") as f:
        reader = csv.DictReader(f)
        return [dict(row) for row in reader]


def folder_path_for(row: dict, archive_root: Path):
    """Resolve the actual filesystem path for a folder row."""
    config = read_archive_config(archive_root)
    location = row.get("location", "local")
    base = config.get(location, archive_root)
    p = base / row["folder"]
    return p if p.exists() else None


def read_archive_config(archive_root: Path) -> dict:
    config_path = archive_root / "archive_config.txt"
    result = {}
    if config_path.exists():
        for line in config_path.read_text().splitlines():
            line = line.strip()
            if line and ":" in line and not line.startswith("#"):
                name, _, path = line.partition(":")
                result[name.strip()] = Path(path.strip())
    return result


SCAN_PATTERN = re.compile(r"sp-scan_\d{8}_\d+\.(png|jpg|jpeg|tiff?)$", re.IGNORECASE)
YEAR_DIRS = [str(y) for y in range(2009, 2040)]
LEGACY_DIR = "Batches"


def discover_all_folders(archive_root: Path) -> list:
    """Scan archive_root for YYYY/YYYY-MM-DD/ and Batches/L####/ folders."""
    day_pattern = re.compile(r"^\d{4}-\d{2}-\d{2}$")
    legacy_pattern = re.compile(r"^L\d+$", re.IGNORECASE)
    found = []
    for year_name in YEAR_DIRS:
        year_dir = archive_root / year_name
        if not year_dir.is_dir():
            continue
        for entry in sorted(year_dir.iterdir()):
            if entry.is_dir() and day_pattern.match(entry.name):
                found.append((f"{year_name}/{entry.name}", entry))
    batches_dir = archive_root / LEGACY_DIR
    if batches_dir.is_dir():
        for entry in sorted(batches_dir.iterdir()):
            if entry.is_dir() and legacy_pattern.match(entry.name):
                found.append((f"{LEGACY_DIR}/{entry.name}", entry))
    return found


def count_raw_files(folder_path: Path) -> int:
    """Count scan files in 00_Raw/ or the folder root if 00_Raw doesn't exist."""
    raw_dir = folder_path / "00_Raw"
    search_dir = raw_dir if raw_dir.exists() else folder_path
    try:
        return sum(1 for f in search_dir.iterdir()
                   if f.is_file() and SCAN_PATTERN.match(f.name))
    except Exception:
        return 0


def enrich_folders(rows: list, archive_root: Path) -> list:
    """
    Merge CSV rows with on-disk discovery.
    Shows all folders found on disk, filling in CSV data where available.
    """
    # Build a map of folder_key → CSV row
    csv_map = {row["folder"]: row for row in rows}

    # Discover all folders on disk
    disk_folders = discover_all_folders(archive_root)

    # Also include any CSV rows whose folder isn't found on disk (e.g. offline drive)
    disk_keys = {k for k, _ in disk_folders}
    offline_rows = [row for row in rows if row["folder"] not in disk_keys]

    enriched = []

    for folder_key, folder_path in disk_folders:
        row = csv_map.get(folder_key, {})
        raw_count = count_raw_files(folder_path)
        stage_readiness = {}
        for stage in PIPELINE_STAGES:
            stage_readiness[stage["id"]] = stage["ready_when"](row) and raw_count > 0

        year = folder_key.split("/")[0] if "/" in folder_key else ""
        enriched.append({
            **{col: row.get(col, "") for col in CSV_COLUMNS},
            "folder": folder_key,
            "location": row.get("location", "local"),
            "accessible": True,
            "raw_count": raw_count,
            "stage_readiness": stage_readiness,
            "year": year,
        })

    for row in offline_rows:
        enriched.append({
            **row,
            "accessible": False,
            "raw_count": 0,
            "stage_readiness": {s["id"]: False for s in PIPELINE_STAGES},
            "year": row["folder"].split("/")[0] if "/" in row["folder"] else "",
        })

    return enriched


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    root = get_archive_root()
    if not root:
        return render_template("index.html",
                               archive_root=None,
                               folders=[],
                               stages=PIPELINE_STAGES,
                               column_labels=COLUMN_LABELS,
                               active_run=_active_run)

    rows = read_log(root)
    folders = enrich_folders(rows, root)

    # Summary counts
    summary = {
        "total": len(folders),
        "separated": sum(1 for f in folders if f.get("separated", "").strip()),
        "curated": sum(1 for f in folders if f.get("curated", "").strip()),
        "ingested": sum(1 for f in folders if f.get("ingested", "").strip()),
        "needs_separation": sum(1 for f in folders
                                if f["stage_readiness"].get("separate") and f["accessible"]),
    }

    # Group folders by year for the template
    from itertools import groupby
    folders_by_year = []
    for year, group in groupby(folders, key=lambda f: f.get("year", "")):
        folders_by_year.append((year, list(group)))

    return render_template("index.html",
                           archive_root=str(root),
                           folders=folders,
                           folders_by_year=folders_by_year,
                           stages=PIPELINE_STAGES,
                           column_labels=COLUMN_LABELS,
                           summary=summary,
                           active_run=_active_run)


@app.route("/config", methods=["POST"])
def set_config():
    global _archive_root
    path = Path(request.form.get("archive_root", "").strip()).expanduser().resolve()
    if not path.exists():
        return "Path does not exist", 400
    _archive_root = path
    save_archive_root(path)
    return redirect(url_for("index"))


@app.route("/run/<stage_id>")
def run_stage(stage_id):
    """SSE endpoint — streams subprocess output line by line."""
    global _active_run

    folder = request.args.get("folder")
    root = get_archive_root()

    if not root:
        return "Archive root not configured", 400

    stage = next((s for s in PIPELINE_STAGES if s["id"] == stage_id), None)
    if not stage:
        return "Unknown stage", 404

    with _run_lock:
        if _active_run is not None:
            return "A run is already in progress", 409

    script_path = tools_dir / stage["script"]
    args = stage["script_args"](folder, root) if folder else [
        "--archive-root", str(root), "--verbose"
    ]
    cmd = [sys.executable, str(script_path)] + args
    env = {**os.environ, "PATH": f"/opt/homebrew/bin:{os.environ.get('PATH', '')}"}

    def generate():
        global _active_run
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env=env,
            cwd=str(tools_dir),
        )
        with _run_lock:
            _active_run = {"stage_id": stage_id, "folder": folder or "all", "proc": proc}

        try:
            for line in proc.stdout:
                line = line.rstrip()
                yield f"data: {json.dumps({'line': line})}\n\n"
            proc.wait()
            yield f"data: {json.dumps({'done': True, 'code': proc.returncode})}\n\n"
        finally:
            with _run_lock:
                _active_run = None

    return Response(generate(), mimetype="text/event-stream",
                    headers={"X-Accel-Buffering": "no", "Cache-Control": "no-cache"})


@app.route("/status")
def status():
    """JSON status — used by the UI to poll for active run state."""
    return jsonify({
        "active_run": {
            "stage_id": _active_run["stage_id"],
            "folder": _active_run["folder"],
        } if _active_run else None
    })


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    global _archive_root

    parser = argparse.ArgumentParser(description="Strangers Project Archive Dashboard")
    parser.add_argument("--archive-root", help="Path to archive root directory")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--no-browser", action="store_true",
                        help="Don't auto-open browser on launch")
    args = parser.parse_args()

    if args.archive_root:
        _archive_root = Path(args.archive_root).expanduser().resolve()
        save_archive_root(_archive_root)
    else:
        _archive_root = load_archive_root()

    if _archive_root:
        print(f"Archive root: {_archive_root}")
    else:
        print("No archive root set — configure it in the dashboard.")

    url = f"http://localhost:{args.port}"
    print(f"Dashboard running at {url}")

    if not args.no_browser:
        threading.Timer(1.0, lambda: webbrowser.open(url)).start()

    app.run(port=args.port, debug=False, threaded=True)


if __name__ == "__main__":
    main()
