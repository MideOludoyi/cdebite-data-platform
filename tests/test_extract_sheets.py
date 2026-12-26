"""Check snapshotting a Google Sheets tracker without Google or AWS access."""

import io
from datetime import UTC, datetime

import pyarrow.parquet as pq
import pytest
from fakes import FakeS3

from cdebite.extract_sheets import (
    api_status,
    column_names,
    snapshot_tracker,
    tracker_table,
)
from cdebite.lake_batch import Batch
from cdebite.postgres_source import SourceError
from cdebite.redshift_load import landing_tables

BATCH = Batch(
    "sheets",
    "support_refunds_disputes",
    datetime(2026, 10, 1, tzinfo=UTC),
    datetime(2026, 11, 2, tzinfo=UTC),
    revision=1,
)
ROWS = [
    ["Ticket ID", "order_id", " Refund Amount ", "status"],
    ["T-1", "O-1", "€12,50", "Refunded "],
    ["T-2", "O-2"],
]


class Response:
    def __init__(self, body):
        self.body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self.body


class FakeSession:
    """Answer the two Sheets API calls the extractor makes and record them."""

    def __init__(self, rows):
        self.rows = rows
        self.urls = []

    def get(self, url, params):
        self.urls.append(url)
        if "/values/" in url:
            return Response({"values": self.rows})
        return Response(
            {
                "sheets": [
                    {"properties": {"title": "Notes", "index": 1}},
                    {"properties": {"title": "Refunds 2026", "index": 0}},
                ]
            }
        )


def test_headers_become_unique_snake_case_columns():
    assert column_names(["Ticket ID", " Refund Amount ", "ticket id", "", "2nd"]) == [
        "ticket_id",
        "refund_amount",
        "ticket_id_3",
        "column_4",
        "c_2nd",
    ]


def test_cells_stay_as_displayed_and_short_rows_end_in_nulls():
    table, headers = tracker_table(ROWS)

    assert headers == ROWS[0]
    assert table.column_names == [
        "ticket_id",
        "order_id",
        "refund_amount",
        "status",
        "_row_number",
    ]
    assert table.to_pylist() == [
        {
            "ticket_id": "T-1",
            "order_id": "O-1",
            "refund_amount": "€12,50",
            "status": "Refunded ",
            "_row_number": 2,
        },
        {
            "ticket_id": "T-2",
            "order_id": "O-2",
            "refund_amount": None,
            "status": None,
            "_row_number": 3,
        },
    ]


@pytest.mark.parametrize(
    ("rows", "message"),
    [([], "no header row"), ([["a"], ["1", "extra"]], "beyond the headers")],
)
def test_unreadable_layouts_are_refused(rows, message):
    with pytest.raises(SourceError, match=message):
        tracker_table(rows)


def test_snapshot_reads_the_first_tab_and_records_its_provenance():
    lake, session = FakeS3(), FakeSession(ROWS)

    manifest, status = snapshot_tracker(session, "sheet-id", lake, "lake", BATCH, "r1")

    assert status == "committed"
    assert session.urls[1].endswith("/values/Refunds%202026")
    assert manifest["rows"] == 2
    assert manifest["sheet_title"] == "Refunds 2026"
    assert manifest["source_headers"] == ROWS[0]
    assert "sheet-id" not in str(manifest)
    (entry,) = manifest["files"]
    assert pq.read_table(io.BytesIO(lake.objects[entry["key"]])).num_rows == 2

    template, _ = landing_tables(BATCH.table, manifest["columns"])
    assert '"refund_amount" varchar(4096)' in template
    assert '"_row_number" integer' in template


def test_replaying_the_window_reuses_the_snapshot():
    lake = FakeS3()
    snapshot_tracker(FakeSession(ROWS), "sheet-id", lake, "lake", BATCH, "r1")
    writes = list(lake.writes)
    later = FakeSession([*ROWS, ["T-3", "O-3", "1", "open"]])

    manifest, status = snapshot_tracker(later, "sheet-id", lake, "lake", BATCH, "r2")

    assert (status, manifest["rows"]) == ("reused", 2)
    assert later.urls == []
    assert lake.writes == writes


class ErrorResponse:
    status_code = 400

    def __init__(self, body):
        self.body = body

    def json(self):
        if self.body is None:
            raise ValueError("not JSON")
        return self.body


def test_api_errors_report_only_the_code_and_status():
    unsupported = {"error": {"status": "FAILED_PRECONDITION", "message": "cell text"}}

    assert api_status(ErrorResponse(unsupported)) == "400 FAILED_PRECONDITION"
    assert api_status(ErrorResponse(None)) == "400 UNKNOWN"
