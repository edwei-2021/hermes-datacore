"""Independent L1 closure probes for datacore@e763f44.

Run from a checkout of the pinned repository:
    python -m pytest /absolute/path/to/test_datacore_closure_e763f44.py -q

All tests are expected to fail at the pinned revision. They use local temp
SQLite files; the ledger failure is injected with a SQLite trigger, so the
failure occurs at the actual registry write after the pool schema transaction.
"""

import sqlite3

import pytest

from datacore import Datacore


def _pool(tmp_path):
    dc = Datacore(tmp_path / "data")
    dc.pool_register("p", source_url="fixture://p", freshness_max_days=1)
    return dc


def test_diff_preserves_valid_payload_equal_to_absent_marker(tmp_path):
    # This JSON object is a legal payload value. Removing and restoring it
    # must each produce a field-level revision diff, even if an internal
    # missing-field marker happens to have the same shape.
    dc = _pool(tmp_path)
    marker_shaped_value = {"__absent__": True}
    dc.ingest("p", [{"key": "a", "payload": {"field": marker_shaped_value}}],
              trace_id="initial")
    dc.ingest("p", [{"key": "a", "payload": {}}], trace_id="removed")
    removed = dc.revisions("p", key="a")[-1]["diff"]
    assert "field" in removed, "field removal disappeared from the revision"
    dc.ingest("p", [{"key": "a", "payload": {"field": marker_shaped_value}}],
              trace_id="restored")
    restored = dc.revisions("p", key="a")[-1]["diff"]
    assert "field" in restored, "field addition disappeared from the revision"


def test_first_revision_distinguishes_missing_old_field_from_null(tmp_path):
    # On initial insertion there was no previous field. The SPEC's absent
    # marker must appear on the old side, even when the newly inserted value
    # is explicitly JSON null. [null, null] erases that distinction.
    dc = _pool(tmp_path)
    dc.ingest("p", [{"key": "a", "payload": {"field": None}}],
              trace_id="initial")
    first = dc.revisions("p", key="a")[0]["diff"]
    assert first["field"] == [{"__absent__": True}, None]


def test_failed_ledger_write_cannot_leave_untracked_applied_migration(tmp_path):
    # The migration must not commit the real schema and version while the
    # sha ledger remains absent. A later edit to the same migration number
    # must therefore be rejected or the original hash must be retained.
    dc = _pool(tmp_path)
    folder = tmp_path / "migrations"
    folder.mkdir()
    migration = folder / "003_note.sql"
    migration.write_text("ALTER TABLE records ADD COLUMN note TEXT;", encoding="utf-8")
    with sqlite3.connect(dc.reg_path) as c:
        c.execute("CREATE TRIGGER fail_ledger BEFORE INSERT ON migration_ledger "
                  "BEGIN SELECT RAISE(ABORT, 'injected ledger failure'); END")

    with pytest.raises(sqlite3.IntegrityError, match="injected ledger failure"):
        dc.migrate("p", folder)
    current_version = dc.schema_version("p")
    with sqlite3.connect(dc.reg_path) as c:
        tracked = c.execute("SELECT COUNT(*) FROM migration_ledger "
                            "WHERE pool='p' AND num=3").fetchone()[0]
    # The observable invariant after a failed migration is: either nothing
    # applied, or the applied hash is durably tracked for future tamper checks.
    assert current_version == 2 or tracked == 1, (
        f"schema version {current_version} applied without migration ledger")
