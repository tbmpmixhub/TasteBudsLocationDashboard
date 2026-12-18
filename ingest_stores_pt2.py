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
# Raw files: every downloaded CSV is also saved to Postgres (raw_archive.py, table
# raw_toast_files) for 30 days. When SFTP no longer has a date, the archive copy is used.
#
# Only the most recent date (yesterday) is retried while Toast finishes publishing.
# Older dates get one pass. The script exits with code 1 when any date is left
# unloaded, so the GitHub Actions run shows as failed and GitHub sends an email.
from dotenv import load_dotenv
load_dotenv()

import io
import os
import re
import sys
import time
import paramiko
import utils
import raw_archive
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

ARCHIVE_ERRORS: list[str] = []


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
                    files = []

                item_name = mod_name = None
                for fname in files:
                    lower = fname.lower()
                    if "itemselectiondetails" in lower:
                        item_name = fname
                    elif "modifiersselectiondetails" in lower:
                        mod_name = fname

                try:
                    if item_name and mod_name:
                        # Download once, archive the raw files, then parse from memory.
                        with sftp.open(f"{remote_dir}/{item_name}", "rb") as f:
                            f.prefetch()  # pipelined reads; plain read() is ~10s per file
                            item_bytes = f.read()
                        with sftp.open(f"{remote_dir}/{mod_name}", "rb") as f:
                            f.prefetch()  # pipelined reads; plain read() is ~10s per file
                            mod_bytes = f.read()
                        source = "SFTP"
                        try:
                            raw_archive.save_file(store, date_str, item_name, item_bytes)
                            raw_archive.save_file(store, date_str, mod_name, mod_bytes)
                        except Exception as e:
                            ARCHIVE_ERRORS.append(f"{remote_dir}: {e}")
                            print(f"  ⚠️ {remote_dir}: could not archive raw files: {e}")
                    else:
                        # Not on SFTP (not published yet, or Toast already deleted it): try the archive.
                        archived = raw_archive.load_files(store, date_str)
                        item_bytes = next((b for n, b in archived.items() if "itemselectiondetails" in n.lower()), None)
                        mod_bytes = next((b for n, b in archived.items() if "modifiersselectiondetails" in n.lower()), None)
                        if item_bytes is None or mod_bytes is None:
                            print(f"  ⏳ {remote_dir}: not on SFTP (found {files}) and not in archive")
                            continue
                        source = "archive"

                    items_df, mods_df = utils.load_data(io.BytesIO(item_bytes), io.BytesIO(mod_bytes))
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
                    print(f"  ✅ {remote_dir}: saved {len(report_df)} rows for '{location}' on {report_date} (from {source})")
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

    raw_archive.init_archive()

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
    try:
        purged = raw_archive.purge(datetime.now(BUSINESS_TZ).date())
        print(f"🗄️ Raw file archive: purged {purged} files older than {raw_archive.ARCHIVE_DAYS} days; {raw_archive.stats()}")
    except Exception as e:
        ARCHIVE_ERRORS.append(f"purge/stats: {e}")
    if ARCHIVE_ERRORS:
        failed = True
        print(f"❌ Raw file archive errors ({len(ARCHIVE_ERRORS)}): {ARCHIVE_ERRORS[:5]}")
    for d in dates:
        if pending[d]:
            failed = True
            print(f"❌ {d}: {len(stores) - len(pending[d])}/{len(stores)} stores loaded, missing {sorted(pending[d])}")
        else:
            print(f"✅ {d}: {len(stores)}/{len(stores)} stores done")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
