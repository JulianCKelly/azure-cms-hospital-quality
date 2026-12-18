"""Offline reference for the Azure pipeline. Python 3.10+, standard library only."""
from datetime import date
from pathlib import Path
import argparse
import csv
import json
import sqlite3

SAMPLE = Path(__file__).parent / "hospitals.csv"
HEADERS = ("Facility ID", "State", "Hospital Ownership", "Hospital overall rating")
DDL = """
create table if not exists bronze (
  facility_id text not null, state text not null, ownership text not null,
  rating integer check (rating between 1 and 5), load_date text not null,
  primary key (facility_id, load_date)
);
create view if not exists silver as
with ranked as (
  select *, row_number() over (partition by facility_id order by load_date desc) as position
  from bronze
)
select facility_id, state, ownership, rating, load_date from ranked where position=1;
"""
GOLD = """
select {dimension}, count(*) as facilities, count(rating) as rated,
       count(*)-count(rating) as unrated, round(avg(rating),2) as mean_rating,
       round(100.0 * sum(case when rating >= 4 then 1 else 0 end) /
             nullif(count(rating),0),2) as pct_rated_4_or_5
from silver group by {dimension} order by {dimension}
"""


def read_rows(path):
    rows = {}
    with Path(path).open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if any((reader.fieldnames or []).count(name) != 1 for name in HEADERS):
            raise ValueError("Expected the four CMS columns exactly once")
        for i, row in enumerate(reader, 2):
            if None in row or None in row.values():
                raise ValueError(f"Malformed CSV row {i}")
            fid, state, owner, raw = (row[name].strip() for name in HEADERS)
            if not fid or not state or not owner:
                raise ValueError(f"Missing key or dimension at row {i}")
            if raw.lower() in ("", "not available", "not rated"):
                rating = None
            elif raw in ("1", "2", "3", "4", "5"):
                rating = int(raw)
            else:
                raise ValueError(f"Unexpected rating at row {i}")
            record = (fid, state.upper(), owner, rating)
            if fid in rows and record != rows[fid]:
                raise ValueError(f"Conflicting facility at row {i}")
            rows[fid] = record
    if not rows:
        raise ValueError("Empty snapshot")
    return sorted(rows.values())


def load(db, path, day):
    if date.fromisoformat(day).isoformat() != day:
        raise ValueError("Expected YYYY-MM-DD")
    rows = read_rows(path)
    db.executescript(DDL)
    with db:
        db.execute("begin immediate")
        prior = db.execute("select facility_id,state,ownership,rating from bronze "
                           "where load_date=? order by facility_id", (day,)).fetchall()
        if prior and prior != rows:
            raise ValueError("Snapshot changed for an existing load date")
        if not prior:
            db.executemany("insert into bronze values (?,?,?,?,?)", (r + (day,) for r in rows))
        result = {}
        for dim in ("state", "ownership"):
            cur = db.execute(GOLD.format(dimension=dim))
            result[dim] = [dict(zip([c[0] for c in cur.description], row)) for row in cur]
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=SAMPLE)
    parser.add_argument("--date", default="2026-12-17", help="Snapshot date (YYYY-MM-DD)")
    parser.add_argument("--db", default=":memory:", help="Use a dedicated SQLite database for replay tests")
    args = parser.parse_args()
    connection = sqlite3.connect(args.db)
    try:
        print(json.dumps(load(connection, args.csv, args.date), indent=2))
    finally:
        connection.close()
