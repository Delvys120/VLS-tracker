import os
import pandas as pd
import requests
from datetime import datetime
import re
import smtplib
from email.message import EmailMessage
from email.utils import formataddr

# ─────────────────────────────────────────────
# Email config — loaded from GitHub Secrets
# ─────────────────────────────────────────────
EMAIL_ADDRESS = os.getenv('EMAIL_ADDRESS')
EMAIL_PASSWORD = os.getenv('EMAIL_PASSWORD')
EMAIL_TO = os.getenv('EMAIL_TO')

if not EMAIL_ADDRESS or not EMAIL_PASSWORD or not EMAIL_TO:
    raise ValueError("❌ Missing EMAIL_ADDRESS, EMAIL_PASSWORD, or EMAIL_TO in GitHub secrets.")

# ─────────────────────────────────────────────
# Paths
# ─────────────────────────────────────────────
folder_path = os.path.join(os.path.dirname(__file__), 'data')
os.makedirs(folder_path, exist_ok=True)

tracking_file = os.path.join(folder_path, 'listing_first_seen.csv')
owner_lookup_file = os.path.join(folder_path, 'owner_lookup.csv.gz')
if not os.path.exists(owner_lookup_file):  # older uncompressed name
    owner_lookup_file = os.path.join(folder_path, 'owner_lookup.csv')

SNAPSHOT_PATTERN = re.compile(r"^VLS_(\d{4}-\d{2}-\d{2})\.csv$")

# ─────────────────────────────────────────────
# Columns to save in daily snapshot
# ─────────────────────────────────────────────
LISTING_COLUMNS = [
    "ULIKey", "Address", "Village", "County", "Model", "Price",
    "Bedrooms", "Baths", "SquareFeet", "Garage", "Pool",
    "Latitude", "Longitude", "Status", "SaleType",
    "YouTubeVideoId", "VLSNumber",
]

# VLS ListingStatus codes for homes under contract (left out of the
# possible expireds/solds list). "P" = Pending.
PENDING_STATUSES = {"P"}


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────
def find_latest_snapshot(folder, today_str):
    """Return (filepath, date_str) of the most recent snapshot before today."""
    latest_date = None
    latest_file = None
    for filename in os.listdir(folder):
        match = SNAPSHOT_PATTERN.match(filename)
        if not match:
            continue
        snapshot_date = match.group(1)
        if snapshot_date >= today_str:
            continue
        if latest_date is None or snapshot_date > latest_date:
            latest_date = snapshot_date
            latest_file = os.path.join(folder, filename)
    return latest_file, latest_date


def normalize_address(addr):
    """Normalize an address string for matching (uppercase, strip extra spaces)."""
    if not addr or not isinstance(addr, str):
        return ''
    addr = re.sub(r'\b(APT|UNIT|STE|#)\s*\S+', '', addr, flags=re.IGNORECASE)
    addr = re.sub(r'\s+', ' ', addr).strip().upper()
    return addr


def load_owner_lookup():
    """Load owner names from the county tax rolls (built by update_owner_lookup.py).

    Returns a dict with:
      'by_county': {(COUNTY, ADDRESS): owner}
      'by_house':  {(COUNTY, HOUSE_NUMBER): [(ADDRESS, owner), ...]} for near matches
    """
    if not os.path.exists(owner_lookup_file):
        print("[⚠️] owner lookup file not found. Run update_owner_lookup.py first.")
        print("     Owner names will NOT be added this run.")
        return {}

    df = pd.read_csv(owner_lookup_file, dtype=str, low_memory=False,
                     usecols=lambda c: c in ('FULL_PHY_ADDR', 'OWN_NAME', 'COUNTY'))
    df = df.fillna('')
    by_county, by_house = {}, {}
    for addr, name, county in zip(df['FULL_PHY_ADDR'], df['OWN_NAME'], df['COUNTY']):
        key = normalize_address(addr)
        name = name.strip()
        if not key or not name:
            continue
        county = county.strip().upper()
        by_county.setdefault((county, key), name)
        house = key.split(' ', 1)[0]
        by_house.setdefault((county, house), []).append((key, name))

    print(f"[✅] Owner lookup loaded: {len(by_county):,} addresses across counties")
    return {'by_county': by_county, 'by_house': by_house}


def lookup_owner(address, county, owner_lookup):
    """Find the owner for a listing address, within the listing's own county."""
    if not address or not owner_lookup:
        return ''
    county = str(county or '').strip().upper()
    street = str(address).split(',')[0].strip()
    normalized = normalize_address(street)
    if not normalized:
        return ''
    exact = owner_lookup['by_county'].get((county, normalized))
    if exact:
        return exact
    # Near match: same county, same house number, and one address starts with
    # the other (covers "ST" vs "STREET", trailing unit text, and so on).
    house = normalized.split(' ', 1)[0]
    for key, name in owner_lookup['by_house'].get((county, house), []):
        if len(normalized) >= 8 and (key.startswith(normalized) or normalized.startswith(key)):
            return name
    return ''


def add_owner_names(df, owner_lookup):
    """Add OwnerName column to a DataFrame of listings."""
    if not owner_lookup or df.empty:
        df['OwnerName'] = ''
        return df
    counties = df['County'] if 'County' in df.columns else pd.Series([''] * len(df), index=df.index)
    df['OwnerName'] = [lookup_owner(a, c, owner_lookup) for a, c in zip(df['Address'], counties)]
    matched = (df['OwnerName'] != '').sum()
    print(f"[👤] Owner names matched: {matched}/{len(df)} listings ({matched/max(len(df),1)*100:.0f}%)")
    return df


def _fmt_price(raw):
    raw = str(raw)
    try:
        return f"${int(float(raw)):,}" if raw and raw != 'nan' else 'N/A'
    except (ValueError, TypeError):
        return 'N/A'


def build_removed_table(rows_df):
    """Build a plain-text table of listings that left the active list."""
    if rows_df is None or rows_df.empty:
        return "  None today.\n"

    lines = []
    lines.append(f"  {'ADDRESS':<34} {'VILLAGE':<20} {'COUNTY':<8} {'PRICE':>10}  {'BD/BA':<9} {'DAYS':>5}  {'VLS#':<8} {'OWNER':<30}")
    lines.append("  " + "-" * 132)
    for _, row in rows_df.iterrows():
        address = str(row.get('Address', 'N/A'))[:33]
        village = str(row.get('Village', 'N/A'))[:19]
        county  = str(row.get('County', 'N/A'))[:7]
        bedbath = f"{row.get('Bedrooms', '?')}/{row.get('Baths', '?')}"[:9]
        days    = row.get('DaysOnMarket', '')
        days    = '' if pd.isna(days) or days == '' else str(int(float(days)))
        vls     = str(row.get('VLSNumber', 'N/A'))[:8]
        owner   = str(row.get('OwnerName', '') or '')[:30]
        lines.append(f"  {address:<34} {village:<20} {county:<8} {_fmt_price(row.get('Price', '')):>10}  {bedbath:<9} {days:>5}  {vls:<8} {owner:<30}")
    return "\n".join(lines) + "\n"


def send_email_with_attachments(subject, body, attachments):
    """Send email via Gmail SMTP with CSV attachments."""
    msg = EmailMessage()
    msg['Subject'] = subject
    msg['From'] = formataddr(('VLS Tracker Bot', EMAIL_ADDRESS))
    msg['To'] = EMAIL_TO
    msg.set_content(body)

    for file_path in attachments:
        if not os.path.exists(file_path):
            print(f"[⚠️] Attachment not found, skipping: {file_path}")
            continue
        with open(file_path, 'rb') as f:
            file_data = f.read()
        file_name = os.path.basename(file_path)
        msg.add_attachment(file_data, maintype='application', subtype='octet-stream', filename=file_name)

    with smtplib.SMTP_SSL('smtp.gmail.com', 465) as smtp:
        smtp.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
        smtp.send_message(msg)


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────
def main():
    print("[▶️] Script started")

    # ── 1. Load owner lookup ───────────────────────────────────────────────
    owner_lookup = load_owner_lookup()

    # ── 2. Fetch today's VLS data ──────────────────────────────────────────
    url = "https://api.thevillages.com/hf/search/allhomelisting"
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    data = response.json()

    all_homes = data.get("HomeList", [])
    print(f"[✅] Total homes received from API: {len(all_homes)}")

    filtered_homes = [
        home for home in all_homes
        if home.get("SaleType") == "P" and home.get("ListingStatus") == "A"
    ]
    print(f"[🏡] Filtered PreOwned & Active homes: {len(filtered_homes)}")

    # ── 3. Build today's DataFrame ─────────────────────────────────────────
    today = datetime.now().strftime('%Y-%m-%d')
    today_date = datetime.now().date()

    df_today = pd.DataFrame([{
        "ULIKey":         home.get("ULIKey"),
        "Address":        home.get("Address"),
        "Village":        home.get("Village"),
        "County":         home.get("County"),
        "Model":          home.get("Model"),
        "Price":          home.get("Price", "").replace("$", "").replace(",", "") if home.get("Price") else "",
        "Bedrooms":       home.get("Bedrooms"),
        "Baths":          home.get("Baths"),
        "SquareFeet":     home.get("SquareFeet"),
        "Garage":         home.get("Garage"),
        "Pool":           home.get("Pool"),
        "Latitude":       home.get("GISLat"),
        "Longitude":      home.get("GISLong"),
        "Status":         home.get("ListingStatus"),
        "SaleType":       home.get("SaleType"),
        "YouTubeVideoId": home.get("YouTubeVideoId"),
        "VLSNumber":      home.get("VLSNumber"),
    } for home in filtered_homes], columns=LISTING_COLUMNS)

    # ── 4. Save today's snapshot ───────────────────────────────────────────
    today_filename = f'VLS_{today}.csv'
    today_full_path = os.path.join(folder_path, today_filename)
    df_today.to_csv(today_full_path, index=False, encoding='utf-8-sig')
    print(f"[💾] Today's snapshot saved: {today_filename}")

    # ── 5. Load previous snapshot ──────────────────────────────────────────
    previous_snapshot_path, previous_snapshot_date = find_latest_snapshot(folder_path, today)
    is_first_run = previous_snapshot_path is None

    if is_first_run:
        print("[⚠️] No prior snapshot found — this is a baseline run. Skipping removal check.")
        df_previous = pd.DataFrame(columns=LISTING_COLUMNS)
    else:
        df_previous = pd.read_csv(previous_snapshot_path)
        print(f"[✅] Previous snapshot loaded: VLS_{previous_snapshot_date}.csv ({len(df_previous)} listings)")

    # ── 6. Detect listings that left the active pre-owned list ───────────
    # Two kinds:
    #   • Off market: gone from the VLS site entirely (likely sold, expired or withdrawn)
    #   • Status changed: still on the VLS site but no longer Active or Pending
    #     (for example sold) — the new status code from the site is shown as-is.
    #   Homes that went pending are left out.
    removed_filename = f'VLS_removed_{today}.csv'
    removed_full_path = os.path.join(folder_path, removed_filename)
    removed_df = pd.DataFrame(columns=LISTING_COLUMNS + ['Change', 'NewStatus', 'NewSaleType'])

    if not is_first_run:
        df_previous_active = df_previous[df_previous['Status'] == 'A']
        removed_df = df_previous_active[~df_previous_active['ULIKey'].isin(df_today['ULIKey'])].copy()
        homes_by_key = {home.get("ULIKey"): home for home in all_homes}
        changes, new_status, new_saletype = [], [], []
        for key in removed_df['ULIKey']:
            home = homes_by_key.get(key)
            if home is None:
                changes.append('Off market (sold, expired or withdrawn)')
                new_status.append('')
                new_saletype.append('')
            else:
                status = str(home.get('ListingStatus') or '')
                changes.append(f"Status changed to '{status}'")
                new_status.append(status)
                new_saletype.append(str(home.get('SaleType') or ''))
        removed_df['Change'] = changes
        removed_df['NewStatus'] = new_status
        removed_df['NewSaleType'] = new_saletype

        # Leave out homes that went pending: they are under contract, not expired
        # or sold yet, so they don't belong in the possible expireds/solds list.
        is_pending = removed_df['NewStatus'].isin(PENDING_STATUSES)
        pending_count = int(is_pending.sum())
        removed_df = removed_df[~is_pending].copy()
        print(f"[⏳] Left out {pending_count} listing(s) that went pending")

    off_market_df = removed_df[removed_df['Change'].str.startswith('Off market')] if not removed_df.empty else removed_df
    status_changed_df = removed_df[~removed_df.index.isin(off_market_df.index)] if not removed_df.empty else removed_df
    expired_count = len(off_market_df)
    status_changed_count = len(status_changed_df)
    print(f"[📂] Left the active list: {len(removed_df)} "
          f"({expired_count} off market, {status_changed_count} status changed)")

    # ── 7. Update listing age tracking ────────────────────────────────────
    print("[🕒] Updating listing age tracker...")

    if os.path.exists(tracking_file):
        df_tracking = pd.read_csv(tracking_file)
        print(f"[✅] Loaded tracking data: {len(df_tracking)} listings")
    else:
        df_tracking = pd.DataFrame(columns=['ULIKey', 'FirstSeen', 'Address', 'Village', 'Price', 'VLSNumber'])
        print("[🆕] No tracking file found — creating fresh database")

    existing_ulikeys = set(df_tracking['ULIKey'].values)
    new_listings = []
    for _, home in df_today.iterrows():
        if home['ULIKey'] not in existing_ulikeys:
            new_listings.append({
                'ULIKey':    home['ULIKey'],
                'FirstSeen': today,
                'Address':   home['Address'],
                'Village':   home['Village'],
                'Price':     home['Price'],
                'VLSNumber': home['VLSNumber'],
            })

    if new_listings:
        df_tracking = pd.concat([df_tracking, pd.DataFrame(new_listings)], ignore_index=True)
        print(f"[➕] Added {len(new_listings)} new listing(s) to tracker")
    else:
        print("[✅] No new listings to add to tracker")

    df_tracking['FirstSeen'] = pd.to_datetime(df_tracking['FirstSeen'], errors='coerce')
    df_tracking['DaysOnMarket'] = df_tracking['FirstSeen'].apply(
        lambda d: (today_date - d.date()).days if pd.notna(d) else None
    )

    df_tracking.to_csv(tracking_file, index=False, encoding='utf-8-sig')
    print(f"[💾] Tracking database saved: {len(df_tracking)} total listings")

    # Days tracked + owner names for listings that left the active list
    days_by_key = dict(zip(df_tracking['ULIKey'], df_tracking['DaysOnMarket']))
    if not removed_df.empty:
        removed_df['DaysOnMarket'] = removed_df['ULIKey'].map(days_by_key)
        removed_df = add_owner_names(removed_df, owner_lookup)
        off_market_df = removed_df[removed_df['Change'].str.startswith('Off market')]
        status_changed_df = removed_df[~removed_df.index.isin(off_market_df.index)]
    else:
        removed_df = removed_df.assign(DaysOnMarket=pd.Series(dtype=float), OwnerName=pd.Series(dtype=str))
    removed_df.to_csv(removed_full_path, index=False, encoding='utf-8-sig')

    # ── 8. Build 5-month aged listings report ─────────────────────────────
    # Days are counted from the first day the tracker saw the listing. Listings
    # that were already for sale when tracking began are marked, because their
    # real time on the market is longer than shown.
    tracking_start = df_tracking['FirstSeen'].min()
    active_ulikeys = set(df_today['ULIKey'].tolist())
    aged_listings = df_tracking[
        (df_tracking['ULIKey'].isin(active_ulikeys)) &
        (df_tracking['DaysOnMarket'] >= 150)
    ].sort_values(by='DaysOnMarket', ascending=False).copy()

    current = df_today.set_index('ULIKey')
    aged_listings = aged_listings.rename(columns={'Price': 'FirstSeenPrice'})
    for col in ['County', 'Model', 'Bedrooms', 'Baths', 'SquareFeet', 'Pool']:
        aged_listings[col] = aged_listings['ULIKey'].map(current[col])
    aged_listings['CurrentPrice'] = aged_listings['ULIKey'].map(current['Price'])
    aged_listings['PriceChange'] = (
        pd.to_numeric(aged_listings['CurrentPrice'], errors='coerce') -
        pd.to_numeric(aged_listings['FirstSeenPrice'], errors='coerce')
    )
    aged_listings['ListedBeforeTracking'] = (aged_listings['FirstSeen'] == tracking_start).map({True: 'Yes', False: ''})
    aged_listings['FirstSeen'] = aged_listings['FirstSeen'].dt.strftime('%Y-%m-%d')
    aged_listings = add_owner_names(aged_listings, owner_lookup)
    aged_listings = aged_listings[[
        'ULIKey', 'VLSNumber', 'Address', 'Village', 'County', 'Model',
        'Bedrooms', 'Baths', 'SquareFeet', 'Pool',
        'CurrentPrice', 'FirstSeenPrice', 'PriceChange',
        'FirstSeen', 'DaysOnMarket', 'ListedBeforeTracking', 'OwnerName',
    ]]

    aged_filename = f'VLS_5month_{today}.csv'
    aged_full_path = os.path.join(folder_path, aged_filename)
    aged_listings.to_csv(aged_full_path, index=False, encoding='utf-8-sig')

    if not aged_listings.empty:
        print(f"[🏠] {len(aged_listings)} listing(s) on market 5+ months → {aged_filename}")
    else:
        print("[✅] No listings on market 5+ months")

    # ── 9. Build and send email ────────────────────────────────────────────
    if owner_lookup:
        owner_lookup_status = f"{len(owner_lookup['by_county']):,} addresses loaded"
    else:
        owner_lookup_status = "NOT LOADED — the weekly county roll download has not succeeded yet"

    email_subject = f"VLS Tracker Report — {today}"

    if is_first_run:
        email_body = (
            f"🆕 BASELINE RUN — no previous snapshot existed to compare against.\n\n"
            f"Today's snapshot has been saved as {today_filename}.\n"
            f"Tomorrow's run will begin detecting removed/sold listings.\n\n"
            f"─────────────────────────────\n"
            f"Total homes from API:          {len(all_homes)}\n"
            f"PreOwned & Active filtered:    {len(filtered_homes)}\n"
            f"Tracking DB initialized with:  {len(df_tracking)} listings\n"
            f"Owner lookup:                  {owner_lookup_status}\n"
        )
    else:
        compared_to = f"compared with {previous_snapshot_date}"
        email_body = (
            f"Daily VLS Tracker run complete ({compared_to}).\n\n"
            f"─────────────────────────────\n"
            f"Total homes from API:            {len(all_homes)}\n"
            f"PreOwned & Active filtered:      {len(filtered_homes)}\n"
            f"New listings added to tracker:   {len(new_listings)}\n"
            f"Total tracked listings:          {len(df_tracking)}\n"
            f"Possible expired/sold today:     {expired_count + status_changed_count}"
            f"  ({expired_count} off market, {status_changed_count} status changed)\n"
            f"Listings on market 5+ months:    {len(aged_listings)}\n"
            f"Owner lookup:                    {owner_lookup_status}\n"
            f"─────────────────────────────\n\n"
            f"OFF MARKET — POSSIBLE EXPIRED / WITHDRAWN / SOLD ({expired_count})\n"
            f"Gone from the VLS site since the last report.\n"
            f"{'─' * 134}\n"
            f"{build_removed_table(off_market_df)}\n"
            f"STATUS CHANGED — POSSIBLE SOLD ({status_changed_count})\n"
            f"Still on the VLS site, but no longer Active (pendings left out).\n"
            f"{'─' * 134}\n"
            f"{build_removed_table(status_changed_df)}\n"
            f"─────────────────────────────\n"
            f"Attachments:\n"
            f"  • {removed_filename} — every listing that left the active list (pendings left out), with owner names\n"
            f"  • {aged_filename} — listings active 150+ days, with current price and owner names\n"
        )

    attachments = [removed_full_path, aged_full_path]
    send_email_with_attachments(email_subject, email_body, attachments)
    print("[✉️] Email sent successfully.")
    print("[✅] Script complete.")


if __name__ == '__main__':
    main()
