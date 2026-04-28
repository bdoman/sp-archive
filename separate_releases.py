#!/usr/bin/env python3
"""
separate_releases.py — Strangers Project archive pipeline, Stage 1: Separation

Scans the archive for day folders, classifies each file as a story or release form,
renames to permanent IDs, and moves them to Stories/ and Releases/.
Updates archive_log.csv marking separated + releases_converted on completion.

Archive structure expected:
    {archive_root}/YYYY/YYYY-MM-DD/   ← day folders (scans land here directly)
    {archive_root}/Batches/L####/     ← legacy folders

On first run, creates 00_Raw/ inside each day folder and moves the raw scans in.
After separation, 00_Raw/ will be empty (or contain only uncertain files).

Normal usage:
    python3 tools/separate_releases.py --archive-root /path/to/archive

Test a single folder without moving anything:
    python3 tools/separate_releases.py --archive-root /path/to/archive --folder 2026-01-15 --dry-run

One-time setup:
    brew install tesseract
    pip3 install pytesseract Pillow
"""

import argparse
import csv
import os
import re
import shutil
import struct
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
from pathlib import Path
from typing import Optional

try:
    from PIL import Image
    import pytesseract
except ImportError:
    print("ERROR: Missing dependencies. Run: pip3 install pytesseract Pillow")
    sys.exit(1)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SCAN_PATTERN = re.compile(r"sp-scan_\d{8}_\d+\.(png|jpg|jpeg|tiff?)$", re.IGNORECASE)
STORY_PREFIX = "sp"
RELEASE_PREFIX = "rel"
RELEASE_KEYWORDS = ["STORY RELEASE", "STORY CONSENT FORM", "LEGAL NOTICE"]
OCR_CROP_FRACTION = 0.30     # top 30% of image for header detection
RELEASE_OUTPUT_WIDTH = 1000   # px — downsampled width for release output
RELEASE_BW_THRESHOLD = 160    # pixels above this → white, below → black

# Year directories to scan for day folders
YEAR_DIRS = [str(y) for y in range(2009, 2040)]
LEGACY_DIR = "Batches"

CSV_COLUMNS = ["folder", "location", "separated", "releases_converted",
               "curated", "cleaning_reviewed", "ingested", "notes"]

# ---------------------------------------------------------------------------
# Tesseract check
# ---------------------------------------------------------------------------

def check_tesseract():
    try:
        pytesseract.get_tesseract_version()
    except Exception:
        print("ERROR: Tesseract not found. Run: brew install tesseract")
        sys.exit(1)

# ---------------------------------------------------------------------------
# Folder discovery
# ---------------------------------------------------------------------------

def discover_all_folders(archive_root: Path) -> list:
    """
    Scan archive_root for all day folders and legacy folders.
    Returns list of (folder_key, folder_path) tuples.
    folder_key is the relative path used as the CSV 'folder' column,
    e.g. '2026/2026-01-15' or 'Batches/L0008'.
    """
    day_pattern = re.compile(r"^\d{4}-\d{2}-\d{2}$")
    legacy_pattern = re.compile(r"^L\d+$", re.IGNORECASE)
    found = []

    # Year subdirectories
    for year_name in YEAR_DIRS:
        year_dir = archive_root / year_name
        if not year_dir.is_dir():
            continue
        for entry in sorted(year_dir.iterdir()):
            if entry.is_dir() and day_pattern.match(entry.name):
                folder_key = f"{year_name}/{entry.name}"
                found.append((folder_key, entry))

    # Legacy batches
    batches_dir = archive_root / LEGACY_DIR
    if batches_dir.is_dir():
        for entry in sorted(batches_dir.iterdir()):
            if entry.is_dir() and legacy_pattern.match(entry.name):
                folder_key = f"{LEGACY_DIR}/{entry.name}"
                found.append((folder_key, entry))

    return found


def has_unprocessed_scans(folder_path: Path) -> bool:
    """Return True if the folder has scans in 00_Raw/ or directly in the folder root."""
    raw_dir = folder_path / "00_Raw"
    if raw_dir.exists():
        return any(SCAN_PATTERN.match(f.name) for f in raw_dir.iterdir() if f.is_file())
    # No 00_Raw yet — check the folder root
    return any(SCAN_PATTERN.match(f.name) for f in folder_path.iterdir() if f.is_file())

# ---------------------------------------------------------------------------
# Archive config & log
# ---------------------------------------------------------------------------

def read_archive_config(archive_root: Path) -> dict:
    """Parse archive_config.txt → {name: absolute_path}."""
    config_path = archive_root / "archive_config.txt"
    locations = {}
    if config_path.exists():
        for line in config_path.read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if ":" in line:
                name, _, path = line.partition(":")
                locations[name.strip()] = Path(path.strip())
    return locations


def read_archive_log(archive_root: Path) -> list:
    """Read archive_log.csv → list of dicts (one per folder row)."""
    log_path = archive_root / "archive_log.csv"
    if not log_path.exists():
        return []
    with open(log_path, newline="") as f:
        reader = csv.DictReader(f)
        return [dict(row) for row in reader]


def write_archive_log(archive_root: Path, rows: list):
    """Write rows back to archive_log.csv, sorted by folder key."""
    log_path = archive_root / "archive_log.csv"
    rows_sorted = sorted(rows, key=lambda r: r.get("folder", ""))
    with open(log_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows_sorted)


def find_or_create_row(rows: list, folder_key: str, location: str = "local") -> dict:
    """Return the row for folder_key, creating it if missing."""
    for row in rows:
        if row["folder"] == folder_key:
            return row
    new_row = {col: "" for col in CSV_COLUMNS}
    new_row["folder"] = folder_key
    new_row["location"] = location
    rows.append(new_row)
    return new_row

# ---------------------------------------------------------------------------
# 00_Raw bootstrap
# ---------------------------------------------------------------------------

def bootstrap_raw_dir(folder_path: Path, dry_run: bool) -> Path:
    """
    If 00_Raw/ doesn't exist, create it and move existing scans into it.
    Returns the raw_dir path.
    """
    raw_dir = folder_path / "00_Raw"
    if raw_dir.exists():
        return raw_dir

    # Find scans sitting directly in the folder
    scans = sorted(
        f for f in folder_path.iterdir()
        if f.is_file() and SCAN_PATTERN.match(f.name)
    )

    if not scans:
        return raw_dir  # Nothing to move; caller handles empty case

    print(f"  Creating 00_Raw/ and moving {len(scans)} existing scans in")
    if not dry_run:
        raw_dir.mkdir()
        for f in scans:
            shutil.move(str(f), str(raw_dir / f.name))

    return raw_dir

# ---------------------------------------------------------------------------
# Classification
# ---------------------------------------------------------------------------

def get_png_dimensions(path: Path) -> Optional[tuple]:
    """Read width, height from PNG header using struct (fast, no PIL needed)."""
    try:
        with open(path, "rb") as f:
            sig = f.read(8)
            if sig != b"\x89PNG\r\n\x1a\n":
                return None
            f.read(4)  # chunk length
            chunk = f.read(4)
            if chunk != b"IHDR":
                return None
            w, h = struct.unpack(">II", f.read(8))
            return w, h
    except Exception:
        return None


def classify_file(path: Path):
    """
    Returns (classification, method, ocr_snippet).
    classification: "story" | "release" | "uncertain"
    method: "ratio" | "ocr"
    """
    # Stage 1: aspect ratio (landscape → old STORY RELEASE format)
    dims = get_png_dimensions(path)
    if dims:
        w, h = dims
        if w > h:
            return "release", "ratio", f"{w}x{h}"

    # Stage 2: OCR top portion
    try:
        img = Image.open(path)
        iw, ih = img.size
        crop = img.crop((0, 0, iw, int(ih * OCR_CROP_FRACTION)))
        text = pytesseract.image_to_string(crop, config="--psm 6 --oem 1").upper()
        snippet = text[:80].replace("\n", " ").strip()

        for kw in RELEASE_KEYWORDS:
            if kw in text:
                return "release", "ocr", snippet

        # Low OCR output (upside-down scans, sparse drawings, mostly blank pages)
        # still can't be a release — releases always have extensive printed text.
        # Classify as story. A human curator will handle orientation issues.
        return "story", "ocr", snippet

    except Exception as e:
        # Only genuine technical failures (corrupt file, etc.) go to uncertain
        return "uncertain", "ocr", str(e)[:80]

# ---------------------------------------------------------------------------
# Sequence numbering
# ---------------------------------------------------------------------------

def get_next_sequence(dest_dir: Path, prefix: str) -> int:
    """
    Scan dest_dir for existing permanent files and return the next sequence number.
    Handles both YYYYMMDD and L#### date strings.
    """
    pattern = re.compile(rf"^{re.escape(prefix)}_[^_]+_(\d+)\.", re.IGNORECASE)
    max_num = 0
    if dest_dir.exists():
        for f in dest_dir.iterdir():
            m = pattern.match(f.name)
            if m:
                max_num = max(max_num, int(m.group(1)))
    return max_num + 1


def folder_date_str(folder_key: str) -> str:
    """
    Derive the date string used in permanent filenames from the folder key.
    '2026/2026-01-15' → '20260115'
    'Batches/L0008'   → 'L0008'
    """
    name = Path(folder_key).name  # last component: '2026-01-15' or 'L0008'
    if re.match(r"^\d{4}-\d{2}-\d{2}$", name):
        return name.replace("-", "")
    return name  # legacy: L0008, etc.

# ---------------------------------------------------------------------------
# File processing
# ---------------------------------------------------------------------------

def process_one_file(src: Path, stories_dir: Path, releases_dir: Path,
                     date_str: str, story_seq: list, release_seq: list,
                     dry_run: bool, verbose: bool) -> dict:
    """
    Classify and move one file. story_seq/release_seq are single-element
    mutable lists used as counters (GIL-safe for simple increments).
    """
    classification, method, snippet = classify_file(src)

    if classification == "story":
        n = story_seq[0]
        story_seq[0] += 1
        dest_name = f"{STORY_PREFIX}_{date_str}_{n:04d}{src.suffix.lower()}"
        dest = stories_dir / dest_name
    elif classification == "release":
        n = release_seq[0]
        release_seq[0] += 1
        dest_name = f"{RELEASE_PREFIX}_{date_str}_{n:04d}.png"
        dest = releases_dir / dest_name
    else:  # uncertain — stays in 00_Raw
        dest_name = src.name
        dest = None

    if verbose:
        tag = "[DRY RUN] " if dry_run else ""
        print(f"  {tag}{src.name} → {classification.upper()} ({method}) → {dest_name}")

    if not dry_run and dest is not None:
        if dest.exists():
            print(f"  WARNING: destination exists, skipping: {dest.name}")
            return {"src": src.name, "classification": "uncertain",
                    "method": method, "snippet": snippet, "error": "collision"}

        if classification == "release":
            img = Image.open(src).convert("L")
            scale = RELEASE_OUTPUT_WIDTH / img.width
            new_h = int(img.height * scale)
            img = img.resize((RELEASE_OUTPUT_WIDTH, new_h), Image.LANCZOS)
            # Convert to pure 1-bit black and white — ~82% smaller than grayscale JPEG
            img = img.point(lambda x: 255 if x > RELEASE_BW_THRESHOLD else 0).convert("1")
            img.save(dest, "PNG", optimize=True)
            src.unlink()
        else:
            shutil.move(str(src), str(dest))

    return {"src": src.name, "classification": classification,
            "method": method, "snippet": snippet, "dest": dest_name}

# ---------------------------------------------------------------------------
# Folder processing
# ---------------------------------------------------------------------------

def process_folder(folder_key: str, folder_path: Path,
                   dry_run: bool, workers: int, verbose: bool) -> dict:
    """
    Process all scans in a day folder.
    Creates 00_Raw/ if it doesn't exist, then classifies, renames, and moves files.
    Returns summary dict.
    """
    # Bootstrap: create 00_Raw/ if needed
    raw_dir = bootstrap_raw_dir(folder_path, dry_run)
    stories_dir = folder_path / "Stories"
    releases_dir = folder_path / "Releases"

    if not raw_dir.exists():
        print(f"  {folder_key}: no files found — skipping")
        return {"stories": 0, "releases": 0, "uncertain": []}

    files = sorted(
        f for f in raw_dir.iterdir()
        if f.is_file() and SCAN_PATTERN.match(f.name)
    )

    if not files:
        print(f"  {folder_key}: 00_Raw/ is empty — skipping")
        return {"stories": 0, "releases": 0, "uncertain": []}

    print(f"\n{folder_key}: {len(files)} files to process")

    if not dry_run:
        stories_dir.mkdir(exist_ok=True)
        releases_dir.mkdir(exist_ok=True)

    date_str = folder_date_str(folder_key)
    story_seq = [get_next_sequence(stories_dir, STORY_PREFIX)]
    release_seq = [get_next_sequence(releases_dir, RELEASE_PREFIX)]

    results = []
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(
                process_one_file, f, stories_dir, releases_dir,
                date_str, story_seq, release_seq, dry_run, verbose
            ): f for f in files
        }
        done = 0
        for future in as_completed(futures):
            result = future.result()
            results.append(result)
            done += 1
            if done % 50 == 0:
                print(f"  ... {done}/{len(files)} processed")

    story_count = sum(1 for r in results if r["classification"] == "story")
    release_count = sum(1 for r in results if r["classification"] == "release")
    uncertain = [r["src"] for r in results if r["classification"] == "uncertain"]

    print(f"  → {story_count} stories, {release_count} releases, {len(uncertain)} uncertain")

    return {"stories": story_count, "releases": release_count, "uncertain": uncertain}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(
        description="Strangers Project — separate release forms from stories"
    )
    parser.add_argument("--archive-root", required=True,
                        help="Path to archive root (e.g. /path/to/2026Scans)")
    parser.add_argument("--folder",
                        help="Process a single folder by name (e.g. 2026-01-15)")
    parser.add_argument("--dry-run", action="store_true",
                        help="Show what would happen without moving files or updating CSV")
    parser.add_argument("--workers", type=int, default=4,
                        help="Parallel OCR threads (default: 4)")
    parser.add_argument("--verbose", action="store_true",
                        help="Log each file's classification")
    return parser.parse_args()


def main():
    args = parse_args()
    check_tesseract()

    archive_root = Path(args.archive_root).expanduser().resolve()
    if not archive_root.exists():
        print(f"ERROR: archive root not found: {archive_root}")
        sys.exit(1)

    rows = read_archive_log(archive_root)
    today = date.today().isoformat()

    # Discover all folders on disk and auto-register any new ones
    all_folders = discover_all_folders(archive_root)
    registered_keys = {row["folder"] for row in rows}
    for folder_key, folder_path in all_folders:
        if folder_key not in registered_keys:
            find_or_create_row(rows, folder_key, "local")
            registered_keys.add(folder_key)

    if args.folder:
        # Single-folder mode: find by day name (accepts '2026-01-15' or '2026/2026-01-15')
        target = args.folder
        match = [(k, p) for k, p in all_folders
                 if k == target or Path(k).name == target]
        if not match:
            print(f"ERROR: folder not found: {target}")
            sys.exit(1)
        folders_to_process = match
    else:
        # Batch mode: all folders where separated is blank and folder has scans
        completed = {row["folder"] for row in rows if row.get("separated", "").strip()}
        folders_to_process = [
            (k, p) for k, p in all_folders
            if k not in completed and has_unprocessed_scans(p)
        ]

        if not folders_to_process:
            print("Nothing to process — all folders are already separated.")
            return

        print(f"Found {len(folders_to_process)} folder(s) to process.\n")

    total_stories = total_releases = total_uncertain = 0

    for folder_key, folder_path in folders_to_process:
        summary = process_folder(folder_key, folder_path,
                                 dry_run=args.dry_run,
                                 workers=args.workers,
                                 verbose=args.verbose)

        total_stories += summary["stories"]
        total_releases += summary["releases"]
        total_uncertain += len(summary["uncertain"])

        if not args.dry_run:
            row = find_or_create_row(rows, folder_key)
            if summary["uncertain"]:
                note = f"uncertain after separation: {', '.join(summary['uncertain'])}"
                existing = row.get("notes", "").strip()
                row["notes"] = f"{existing}; {note}".lstrip("; ")

            # Mark done only if 00_Raw has no remaining scans
            raw_dir = folder_path / "00_Raw"
            remaining = [f for f in raw_dir.iterdir()
                         if f.is_file() and SCAN_PATTERN.match(f.name)] if raw_dir.exists() else []
            if not remaining:
                row["separated"] = today
                row["releases_converted"] = today
                print(f"  ✓ Marked separated + releases_converted ({today})")
            else:
                print(f"  {len(remaining)} uncertain file(s) remain in 00_Raw/ — not marking done")

    if not args.dry_run:
        write_archive_log(archive_root, rows)

    tag = "[DRY RUN] " if args.dry_run else ""
    print(f"\n{tag}Done: {total_stories} stories, {total_releases} releases, "
          f"{total_uncertain} uncertain")


if __name__ == "__main__":
    main()
