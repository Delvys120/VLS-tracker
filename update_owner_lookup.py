"""
update_owner_lookup.py
─────────────────────────────────────────────────────────────────────────────
Weekly script that downloads the Florida Department of Revenue NAL (Name-
Address-Legal) property roll files for Sumter, Lake, and Marion counties,
then builds a single compressed lookup file: data/owner_lookup.csv.gz
(compressed so it stays well under GitHub's 100 MB file limit)

This file is then used by main.py to automatically add owner names to any
removed/sold listings — no manual county website lookups needed.

Run schedule: Once per week (Sunday) via GitHub Actions.
─────────────────────────────────────────────────────────────────────────────
"""

import os
import io
import zipfile
import requests
import pandas as pd
from datetime import datetime

# ── Paths ──────────────────────────────────────────────────────────────────
folder_path = os.path.join(os.path.dirname(__file__), 'data')
os.makedirs(folder_path, exist_ok=True)
LOOKUP_FILE = os.path.join(folder_path, 'owner_lookup.csv.gz')

# ── Florida DOR NAL file URL pattern ──────────────────────────────────────
# Files are named: "{County} {##} Final NAL {YEAR}.zip"
# Base URL for the current year's final NAL files:
# https://floridarevenue.com/property/dataportal/Documents/PTO Data Portal/Tax Roll Data Files/NAL/{YEAR}F/
#
# County numbers used in the DOR file names (checked on the DOR site
# Dec 2026: "Lake 45 Final NAL 2026.zip", "Marion 52 ...", "Sumter 70 ..."):
#   Lake    = 45
#   Marion  = 52
#   Sumter  = 70

CURRENT_YEAR = datetime.now().year

# The DOR site keeps ONLY the most current version of each roll type, so a
# previous year's Final roll is usually gone once the new one is posted.
# Try, in order: this year's Final roll, this year's Preliminary roll (posted
# around July), then last year's Final roll.
ROLL_CANDIDATES = [
    (CURRENT_YEAR,     "F", "Final"),
    (CURRENT_YEAR,     "P", "Preliminary"),
    (CURRENT_YEAR - 1, "F", "Final"),
]
NAL_YEAR = CURRENT_YEAR  # kept for the log line in main()

BASE_URL = (
    "https://floridarevenue.com/property/dataportal/Documents/"
    "PTO%20Data%20Portal/Tax%20Roll%20Data%20Files/NAL/{year}{code}/"
    "{county_name}%20{county_code}%20{kind}%20NAL%20{year}.zip"
)

COUNTIES = [
    {"name": "Lake",   "code": "45"},
    {"name": "Marion", "code": "52"},
    {"name": "Sumter", "code": "70"},
]

# ── NAL column positions we care about ────────────────────────────────────
# Per Florida DOR NAL User Guide the key fields are:
#   CO_NO       = County number
#   PARCEL_ID   = Parcel ID
#   OWN_NAME    = Owner name (primary)
#   OWN_ADDR1   = Owner mailing address line 1
#   OWN_ADDR2   = Owner mailing address line 2
#   OWN_ADDR3   = Owner mailing address line 3
#   PHY_ADDR1   = Physical/situs address (the property address)
#   PHY_ADDR2   = Physical address line 2
#   PHY_CITY    = Physical city
#   PHY_ZIPCD   = Physical ZIP code

KEEP_COLS = [
    'CO_NO', 'PARCEL_ID',
    'OWN_NAME',
    'OWN_ADDR1', 'OWN_ADDR2', 'OWN_ADDR3',
    'PHY_ADDR1', 'PHY_ADDR2', 'PHY_CITY', 'PHY_ZIPCD',
]


def download_and_parse_nal(county_name, county_code):
    """Download a county NAL zip, extract the CSV, return a DataFrame."""
    resp = None
    for roll_year, code, kind in ROLL_CANDIDATES:
        url = BASE_URL.format(
            year=roll_year, code=code, kind=kind.replace(" ", "%20"),
            county_name=county_name, county_code=county_code,
        )
        print(f"  [⬇️] Trying {county_name} County {kind} NAL {roll_year}...")
        print(f"       URL: {url}")
        try:
            r = requests.get(url, timeout=180)
            r.raise_for_status()
            resp = r
            print(f"  [✅] Found {kind} {roll_year} roll for {county_name}.")
            break
        except requests.exceptions.RequestException as e:
            print(f"  [⚠️] Not available: {e}")
    if resp is None:
        raise RuntimeError(
            f"No NAL roll found for {county_name}. The file names on the DOR site "
            f"may have changed; check the NAL folder in the PTO Data Portal."
        )

    # The zip contains one CSV file
    with zipfile.ZipFile(io.BytesIO(resp.content)) as z:
        csv_files = [f for f in z.namelist() if f.lower().endswith('.csv')]
        if not csv_files:
            raise ValueError(f"No CSV found in ZIP for {county_name}")
        csv_name = csv_files[0]
        print(f"  [📄] Parsing {csv_name} ({len(resp.content) / 1_000_000:.1f} MB download)...")
        with z.open(csv_name) as f:
            # NAL files are large — read only the columns we need
            df = pd.read_csv(
                f,
                dtype=str,          # keep everything as string (parcel IDs have leading zeros)
                low_memory=False,
                usecols=lambda c: c in KEEP_COLS,  # NAL rows have 100+ columns
                encoding='latin-1', # DOR files sometimes use latin-1
                on_bad_lines='skip'
            )

    print(f"  [✅] {county_name}: {len(df):,} parcels loaded, {len(df.columns)} columns")

    # Keep only columns that exist in this file
    available = [c for c in KEEP_COLS if c in df.columns]
    missing = [c for c in KEEP_COLS if c not in df.columns]
    if missing:
        print(f"  [⚠️] Columns not found in {county_name} NAL (will be blank): {missing}")

    df = df[available].copy()
    df['COUNTY'] = county_name

    # Build a clean physical address string for matching against VLS addresses
    df['FULL_PHY_ADDR'] = (
        df.get('PHY_ADDR1', '').fillna('').str.strip() + ' ' +
        df.get('PHY_ADDR2', '').fillna('').str.strip()
    ).str.strip().str.upper()

    df['PHY_CITY'] = df.get('PHY_CITY', '').fillna('').str.strip().str.upper()
    df['OWN_NAME'] = df.get('OWN_NAME', '').fillna('').str.strip()

    return df


def build_lookup(dfs):
    """Merge all county DataFrames into a single lookup table."""
    combined = pd.concat(dfs, ignore_index=True)

    # Normalize address for fuzzy matching later
    combined['FULL_PHY_ADDR'] = combined['FULL_PHY_ADDR'].str.upper().str.strip()

    # Drop rows with no owner name or no physical address (not useful for lookup)
    combined = combined[
        combined['OWN_NAME'].str.len() > 0
    ].reset_index(drop=True)

    print(f"\n[📊] Combined lookup table: {len(combined):,} parcels across {combined['COUNTY'].nunique()} counties")
    return combined


def main():
    print(f"[▶️] Owner lookup update started — newest roll first, starting with {NAL_YEAR}")
    print(f"[📅] Run date: {datetime.now().strftime('%Y-%m-%d %H:%M')}\n")

    dfs = []
    for county in COUNTIES:
        try:
            df = download_and_parse_nal(county['name'], county['code'])
            dfs.append(df)
        except Exception as e:
            print(f"  [❌] Failed to load {county['name']} County: {e}")
            print(f"       Skipping this county — lookup will work for the others.")

    if not dfs:
        print("[❌] No county data loaded. Exiting without saving.")
        raise SystemExit(1)  # shows as a failed step (the daily report still runs)

    lookup = build_lookup(dfs)
    lookup.to_csv(LOOKUP_FILE, index=False, encoding='utf-8-sig', compression='gzip')
    print(f"[💾] Saved owner_lookup.csv.gz → {len(lookup):,} parcels")
    print(f"[✅] Done. main.py will use this file for owner name lookups.")


if __name__ == '__main__':
    main()
