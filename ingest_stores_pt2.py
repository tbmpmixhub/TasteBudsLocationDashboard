# This file runs on a schedule to retrieve files from Toast and upload data to the Postgres database on Digital Ocean.
#
# Which dates it loads:
#   - Scheduled run: the last LOOKBACK_DAYS (default 5) business dates, counted in Central time
#     (America/Chicago), ending yesterday. Re-loading a date is safe: save_report_data()
#     replaces existing rows for that date + location. A late or missed run therefore
#     repairs itself on the next run instead of leaving a permanent gap.
#   - Manual backfill: set TARGET_DATES to a comma/space separated list of YYYYMMDD dates
#     (the "Run workflow" button in GitHub Actions has a field for this).
#
# Only the most recent date (yesterday) is retried while Toast finishes publishing.
# Older dates get one pass. The script exits with code 1 when any date is left
# unloaded, so the GitHub Actions run shows as failed and GitHub sends an email.
from dotenv import load_dotenv
load_dotenv()

import os
import re
import sys
import time
import paramiko
import utils
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

HOST = os.getenv("SFTP_HOST")
USERNAME = os.getenv("SFTP_USERNAME")
KEY_PATH = os.getenv("SFTP_KEY_PATH")

BUSINESS_TZ = ZoneInfo("America/Chicago")
EXCLUDED_STORES = {"217184"}  # 8301 Oak St (corporate/test), never has data

# Retry settings (apply to yesterday only)
SLEEP_SECONDS = 300   # 5 minutes between checks
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "60"))
LOOKBACK_DAYS = int(os.getenv("LOOKBACK_DAYS", "5"))


def business_dates() -> tuple[list[str], str | None]:
    """Return (dates to load, the one date to keep retrying or None)."""
    manual = os.getenv("TARGET_DATES", "").strip()
    if manual:
        dates = sorted(set(re.split(r"[,\s]+", manual)))
        for d in dates:
            datetime.strptime(d, "%Y%m%d")  # raises on a bad date
        return dates, None
    yesterday = datetime.now(BUSINESS_TZ).date() - timedelta(days=1)
    dates = [(yesterday - timedelta(days=i)).strftime("%Y%m%d") for i in range(LOOKBACK_DAYS - 1, -1, -1)]
    return dates, yesterday.strftime("%Y%m%d")


def connect():
    if not HOST or not USERNAME or not KEY_PATH:
        raise RuntimeError("SFTP env vars missing: SFTP_HOST, SFTP_USERNAME, SFTP_KEY_PATH")
    key = paramiko.RSAKey.from_private_key_file(KEY_PATH)
    transport = paramiko.Transport((HOST, 22))
    transport.connect(username=USERNAME, pkey=key)
    return transport, paramiko.SFTPClient.from_transport(transport)


def ingest_pass(pending: dict[str, set[str]]) -> None:
    """One pass over SFTP. pending maps date -> stores still to load; loaded or
    confirmed-empty stores are removed from it. Stores are discovered on first pass."""
    transport, sftp = connect()
    try:
        stores = sorted(s for s in sftp.listdir(".") if s not in EXCLUDED_STORES)
        print(f"📂 Store folders: {stores}", flush=True)
        for date_str, remaining in pending.items():
            if remaining is None or not remaining:
                continue
            for store in sorted(remaining):
                remote_dir = f"{store}/{date_str}"
                try:
                    files = sftp.listdir(remote_dir)
                except FileNotFoundError:
                    print(f"  ⏳ {remote_dir}: no folder yet")
                    continue

                item_remote = mod_remote = None
                for fname in files:
                    lower = fname.lower()
                    if "itemselectiondetails" in lower:
                        item_remote = f"{remote_dir}/{fname}"
                    elif "modifiersselectiondetails" in lower:
                        mod_remote = f"{remote_dir}/{fname}"
                if not item_remote or not mod_remote:
                    print(f"  ⏳ {remote_dir}: CSVs not published yet (found {files})")
                    continue

                try:
                    with sftp.open(item_remote, "rb") as items_f, sftp.open(mod_remote, "rb") as mods_f:
                        items_df, mods_df = utils.load_data(items_f, mods_f)
                    if items_df is None or items_df.empty:
                        # Toast publishes empty files for a day with no sales (store closed).
                        print(f"  ⚪ {remote_dir}: no sales in file (store closed?), nothing to load")
                        remaining.discard(store)
                        continue
                    report_df = utils.generate_report_data(items_df, mods_df, interval_type="1 Hour")
                    if report_df.empty:
                        print(f"  ⚪ {remote_dir}: report empty, nothing to load")
                        remaining.discard(store)
                        continue
                    report_date = items_df["Order Date"].dt.date.iloc[0]
                    location = items_df["Location"].iloc[0]
                    utils.save_report_data(report_date, location, report_df)
                    print(f"  ✅ {remote_dir}: saved {len(report_df)} rows for '{location}' on {report_date}")
                    remaining.discard(store)
                except Exception as e:
                    print(f"  ⚠️ {remote_dir}: error, will retry: {e}")
    finally:
        sftp.close()
        transport.close()


def main() -> int:
    dates, retry_date = business_dates()
    print(f"🚀 Loading business dates {dates} (retrying {retry_date or 'none'})", flush=True)

    transport, sftp = connect()
    try:
        stores = {s for s in sftp.listdir(".") if s not in EXCLUDED_STORES}
    finally:
        sftp.close()
        transport.close()

    pending = {d: set(stores) for d in dates}

    # One pass over every date.
    ingest_pass(pending)

    # Keep retrying yesterday while Toast finishes publishing it.
    attempts = 1
    while retry_date and pending[retry_date] and attempts < MAX_ATTEMPTS:
        print(f"\nWaiting on {retry_date} for {sorted(pending[retry_date])}; "
              f"attempt {attempts}/{MAX_ATTEMPTS}, sleeping {SLEEP_SECONDS}s", flush=True)
        time.sleep(SLEEP_SECONDS)
        attempts += 1
        ingest_pass({retry_date: pending[retry_date]})

    print("\n===== Summary =====")
    failed = False
    for d in dates:
        if pending[d]:
            failed = True
            print(f"❌ {d}: {len(stores) - len(pending[d])}/{len(stores)} stores loaded, missing {sorted(pending[d])}")
        else:
            print(f"✅ {d}: {len(stores)}/{len(stores)} stores done")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
