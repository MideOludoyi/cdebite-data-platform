"""Exercise the GPS model SQL on synthetic receipts in an in-memory database."""

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

DBT = Path(__file__).resolve().parents[1] / "dbt"


def local_sql(path):
    # Resolve just the dbt relation names. The SQL under test stays unchanged.
    sql = (DBT / path).read_text(encoding="utf-8")
    sql = sql.replace("{{ source('landing', 'driver_gps_pings') }}", "driver_gps_pings")
    for name in ("stg_gps_receipts", "stg_gps_readings", "int_gps_pings"):
        sql = sql.replace("{{ ref('" + name + "') }}", name)
    return sql


@pytest.fixture
def db():
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute("pragma temp_store = memory")
        conn.execute("""
            create table driver_gps_pings (
                ping_id text, courier_id text, order_id text, ping_timestamp integer,
                received_at integer, latitude real, longitude real, speed_kmh real,
                heading_deg real, accuracy_m real, courier_status text, battery_pct integer,
                _batch_id text default '20261001T000000Z_20261002T000000Z_r1'
            )
        """)
        for folder, model in (
            ("staging", "stg_gps_receipts"),
            ("staging", "stg_gps_readings"),
            ("intermediate", "int_gps_pings"),
        ):
            query = local_sql(f"models/{folder}/{model}.sql")
            conn.execute(f"create view {model} as {query}")
        yield conn


def add_receipts(db, rows):
    db.executemany(
        """insert into driver_gps_pings
           (ping_id, ping_timestamp, received_at, speed_kmh) values (?, ?, ?, ?)""",
        rows,
    )


def balance_failures(db):
    return db.execute(local_sql("tests/assert_gps_row_balance.sql")).fetchall()


def test_later_receipt_keeps_original_observation_and_both_receipt_times(db):
    # The later receipt appears first in the input.
    add_receipts(db, [("A", 100, 112, 20), ("A", 100, 103, 20)])
    assert db.execute("""
        select ping_timestamp, first_received_at, last_received_at,
               source_row_count, repeat_count
        from int_gps_pings
    """).fetchall() == [(100, 103, 112, 2, 1)]
    assert db.execute("select count(*) from driver_gps_pings").fetchone() == (2,)
    assert balance_failures(db) == []


def test_exact_copies_collapse_without_merging_different_ids(db):
    add_receipts(db, [("A", 100, 105, 20)] * 3 + [("B", 100, 105, 20)])
    assert db.execute("""
        select ping_id, repeat_count from int_gps_pings order by ping_id
    """).fetchall() == [("A", 2), ("B", 0)]
    assert balance_failures(db) == []


def test_conflicting_readings_stay_in_review_including_their_repeats(db):
    add_receipts(db, [("A", 100, 102, 20), ("A", 100, 103, 20), ("A", 100, 104, 23)])
    assert db.execute("select count(*) from int_gps_pings").fetchone() == (0,)
    assert db.execute("""
        select rejection_reason, sum(source_row_count)
        from stg_gps_readings group by rejection_reason
    """).fetchall() == [("conflicting_readings", 3)]
    assert balance_failures(db) == []


def test_missing_ids_and_timestamps_are_accounted_for(db):
    add_receipts(
        db,
        [
            (None, 100, 110, 20),
            ("  ", 100, 110, 20),
            ("A", None, 110, 20),
            ("B", 100, None, 20),
            ("B", 100, 110, 20),
        ],
    )
    assert dict(
        db.execute("""
        select rejection_reason, sum(source_row_count)
        from stg_gps_readings group by rejection_reason
    """)
    ) == {"missing_ping_id": 2, "missing_timestamp": 3}
    assert balance_failures(db) == []


def test_balance_check_detects_a_lost_reading(db):
    add_receipts(db, [("A", 100, 101, 20)])
    db.execute("drop view int_gps_pings")
    db.execute("create view int_gps_pings as select 0 as repeat_count where 1 = 0")
    assert balance_failures(db) == [(1, 0, 0, 0)]


def test_synthetic_october_counts_reconcile(db):
    # Match the observed distribution without downloading actual GPS records.
    add_receipts(db, ((str(i), 100, 104, 20) for i in range(79_241)))
    add_receipts(db, ((str(i), 100, 109, 20) for i in range(832)))
    assert db.execute("""
        select count(*), count(distinct ping_id), sum(repeat_count), sum(source_row_count)
        from int_gps_pings
    """).fetchone() == (79_241, 79_241, 832, 80_073)
    assert balance_failures(db) == []


def test_a_later_revision_of_a_day_replaces_the_earlier_one(db):
    add_receipts(db, [("A", 100, 104, 20), ("B", 100, 104, 20)])
    revised = "20261001T000000Z_20261002T000000Z_r2"
    db.executemany(
        """insert into driver_gps_pings
           (ping_id, ping_timestamp, received_at, speed_kmh, _batch_id)
           values (?, ?, ?, ?, ?)""",
        [
            ("A", 100, 104, 20, revised),
            ("B", 100, 104, 20, revised),
            ("C", 100, 106, 20, revised),
        ],
    )
    assert db.execute(
        "select ping_id, repeat_count from int_gps_pings order by ping_id"
    ).fetchall() == [("A", 0), ("B", 0), ("C", 0)]
    assert balance_failures(db) == []
