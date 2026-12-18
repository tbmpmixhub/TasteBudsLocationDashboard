# Keeps a copy of the raw Toast CSV files in Postgres (table raw_toast_files) for ARCHIVE_DAYS.
#
# Why: Toast only keeps about 8 days of files on its SFTP server. With this archive a missed
# day can be reloaded for up to ARCHIVE_DAYS (default 30) after Toast deletes its copy.
# Files are stored gzip-compressed. ingest_stores_pt2.py writes every file it downloads here,
# reads from here when SFTP no longer has a date, and purges rows older than ARCHIVE_DAYS.
import gzip
import os
from datetime import date, timedelta
from sqlalchemy import text
import utils

ARCHIVE_DAYS = int(os.getenv("ARCHIVE_DAYS", "30"))


def init_archive() -> None:
    with utils.engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS raw_toast_files (
                store         TEXT        NOT NULL,
                business_date DATE        NOT NULL,
                file_name     TEXT        NOT NULL,
                content_gz    BYTEA       NOT NULL,
                size_bytes    INTEGER     NOT NULL,
                fetched_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (store, business_date, file_name)
            )
        """))


def save_file(store: str, date_str: str, file_name: str, data: bytes) -> None:
    """Insert or replace one raw file."""
    with utils.engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO raw_toast_files (store, business_date, file_name, content_gz, size_bytes, fetched_at)
            VALUES (:store, to_date(:d, 'YYYYMMDD'), :name, :gz, :size, now())
            ON CONFLICT (store, business_date, file_name)
            DO UPDATE SET content_gz = EXCLUDED.content_gz, size_bytes = EXCLUDED.size_bytes, fetched_at = now()
        """), {"store": store, "d": date_str, "name": file_name, "gz": gzip.compress(data), "size": len(data)})


def load_files(store: str, date_str: str) -> dict[str, bytes]:
    """Return {file_name: raw bytes} archived for this store and date (may be empty)."""
    with utils.engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT file_name, content_gz FROM raw_toast_files
            WHERE store = :store AND business_date = to_date(:d, 'YYYYMMDD')
        """), {"store": store, "d": date_str}).fetchall()
    return {name: gzip.decompress(bytes(gz)) for name, gz in rows}


def purge(today: date) -> int:
    cutoff = today - timedelta(days=ARCHIVE_DAYS)
    with utils.engine.begin() as conn:
        result = conn.execute(text("DELETE FROM raw_toast_files WHERE business_date < :cutoff"), {"cutoff": cutoff})
    return result.rowcount or 0


def stats() -> str:
    with utils.engine.connect() as conn:
        files, raw, oldest, newest, table, db = conn.execute(text("""
            SELECT count(*), coalesce(sum(size_bytes), 0), min(business_date), max(business_date),
                   pg_total_relation_size('raw_toast_files'), pg_database_size(current_database())
            FROM raw_toast_files
        """)).one()
    mb = lambda b: f"{b / 1048576:.1f} MB"
    return (f"{files} files, {oldest} to {newest}, raw {mb(raw)}, "
            f"stored {mb(table)} (table on disk), whole database {mb(db)}")
