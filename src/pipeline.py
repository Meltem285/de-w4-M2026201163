import argparse
import json
import logging
import random
import sqlite3
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]


def setup_logging():
    log_path = ROOT / "logs" / "pipeline.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.FileHandler(log_path, encoding="utf-8"), logging.StreamHandler(sys.stdout)],
    )


def extract_day(day: str, student_id: int, base_url: str, retries: int, base_delay: float,
                per_page: int = 20) -> dict:
    bronze_dir = ROOT / "bronze" / day
    bronze_dir.mkdir(parents=True, exist_ok=True)
    stats = {"requests": 0, "status_429": 0, "status_503": 0, "retry_attempts": 0,
             "total_items": 0, "longest_wait": 0.0}

    page = 1
    while True:
        params = urlencode({"date": day, "page": page, "per_page": per_page})
        url = f"{base_url}/v1/readings?{params}"
        for attempt in range(retries + 1):
            stats["requests"] += 1
            try:
                with urlopen(url, timeout=5) as response:
                    status = response.status
                    body = json.loads(response.read().decode("utf-8"))
                if status != 200:
                    raise RuntimeError(f"Unexpected HTTP status {status}")
                break
            except HTTPError as exc:
                stats["status_429" if exc.code == 429 else "status_503"] += 1 if exc.code in (429, 503) else 0
                if exc.code not in (429, 503) or attempt == retries:
                    raise
                retry_after = exc.headers.get("Retry-After")
                wait = float(retry_after) if retry_after else base_delay * (2 ** attempt)
                if not retry_after:
                    wait += random.uniform(0, base_delay)
                stats["retry_attempts"] += 1
                stats["longest_wait"] = max(stats["longest_wait"], wait)
                logging.warning("student=%s date=%s page=%s status=%s retry=%s wait=%.2fs",
                                student_id, day, page, exc.code, attempt + 1, wait)
                time.sleep(wait)
            except (URLError, TimeoutError) as exc:
                if attempt == retries:
                    raise
                wait = base_delay * (2 ** attempt) + random.uniform(0, base_delay)
                stats["retry_attempts"] += 1
                stats["longest_wait"] = max(stats["longest_wait"], wait)
                logging.warning("student=%s date=%s page=%s timeout=%s retry=%s wait=%.2fs",
                                student_id, day, page, exc, attempt + 1, wait)
                time.sleep(wait)
        else:
            raise RuntimeError(f"Failed to extract page {page}")

        items = body.get("items", [])
        (bronze_dir / f"page_{page}.json").write_text(
            json.dumps(body, ensure_ascii=False), encoding="utf-8"
        )
        stats["total_items"] += len(items)
        logging.info("extract student=%s date=%s page=%s items=%s status=200",
                     student_id, day, page, len(items))
        if not items:
            break
        if len(items) < per_page:
            break
        page += 1

    return stats


def transform_day(day: str) -> pd.DataFrame:
    bronze_dir = ROOT / "bronze" / day
    rows = []
    for page_file in sorted(bronze_dir.glob("page_*.json")):
        payload = json.loads(page_file.read_text(encoding="utf-8"))
        rows.extend(payload.get("items", []))

    if not rows:
        raise RuntimeError(f"No bronze rows found for {day}")

    silver = pd.DataFrame(rows)
    silver["sensor"] = silver["sensor"].astype("string")
    silver["city"] = silver["city"].astype("string")
    silver["ts"] = pd.to_datetime(silver["ts"], errors="raise")
    silver["temp_c"] = pd.to_numeric(silver["temp_c"], errors="raise").astype("float64")
    silver["pm25"] = pd.to_numeric(silver["pm25"], errors="raise").astype("float64")
    silver_dir = ROOT / "silver"
    silver_dir.mkdir(parents=True, exist_ok=True)
    silver_path = silver_dir / f"{day}.parquet"
    silver.to_parquet(silver_path, engine="pyarrow", index=False)

    gold = (
        silver.assign(day=day)
        .groupby(["sensor", "day"], as_index=False)
        .agg(
            avg_temp_c=("temp_c", "mean"),
            max_pm25=("pm25", "max"),
            pm25_hours_over_35=("pm25", lambda values: int((values > 35).sum())),
        )
    )
    gold_dir = ROOT / "gold"
    gold_dir.mkdir(parents=True, exist_ok=True)
    gold.to_csv(gold_dir / f"{day}.csv", index=False)
    logging.info("transform date=%s silver_rows=%s gold_rows=%s",
                 day, len(silver), len(gold))
    return gold


def load_gold(day: str) -> int:
    gold_path = ROOT / "gold" / f"{day}.csv"
    gold = pd.read_csv(gold_path)
    db_path = ROOT / "gold.db"
    with sqlite3.connect(db_path) as con:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS gold (
                sensor TEXT NOT NULL,
                day TEXT NOT NULL,
                avg_temp_c REAL NOT NULL,
                max_pm25 REAL NOT NULL,
                pm25_hours_over_35 INTEGER NOT NULL,
                PRIMARY KEY (sensor, day)
            )
            """
        )
        con.executemany(
            """
            INSERT INTO gold (sensor, day, avg_temp_c, max_pm25, pm25_hours_over_35)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(sensor, day) DO UPDATE SET
                avg_temp_c=excluded.avg_temp_c,
                max_pm25=excluded.max_pm25,
                pm25_hours_over_35=excluded.pm25_hours_over_35
            """,
            [
                (
                    str(row.sensor), str(row.day), float(row.avg_temp_c),
                    float(row.max_pm25), int(row.pm25_hours_over_35),
                )
                for row in gold.itertuples(index=False)
            ],
        )
        count = con.execute("SELECT COUNT(*) FROM gold").fetchone()[0]
    logging.info("load date=%s gold_db_rows=%s operation=upsert", day, count)
    return count


def date_range(start: str, end: str):
    current = date.fromisoformat(start)
    final = date.fromisoformat(end)
    while current <= final:
        yield current.isoformat()
        current += timedelta(days=1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=int, required=True)
    parser.add_argument("--start", default="2026-11-01")
    parser.add_argument("--end", default="2026-11-07")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--retries", type=int, default=5)
    parser.add_argument("--base-delay", type=float, default=1.0)
    args = parser.parse_args()

    setup_logging()
    aggregate = {"requests": 0, "status_429": 0, "status_503": 0,
                 "retry_attempts": 0, "longest_wait": 0.0}
    for day in date_range(args.start, args.end):
        stats = extract_day(day, args.id, args.base_url, args.retries,
                            args.base_delay)
        for key in aggregate:
            if key == "longest_wait":
                aggregate[key] = max(aggregate[key], stats[key])
            else:
                aggregate[key] += stats[key]
        gold = transform_day(day)
        load_gold(day)

    logging.info("SUMMARY student=%s requests=%s status_429=%s status_503=%s "
                 "retry_attempts=%s longest_wait=%.2f",
                 args.id, aggregate["requests"], aggregate["status_429"],
                 aggregate["status_503"], aggregate["retry_attempts"],
                 aggregate["longest_wait"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
