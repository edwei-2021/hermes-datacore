"""Regression probe for datacore@789feaf revision encoding ambiguity.

Run from a checkout of this exact pin:
    python -m pytest /absolute/path/to/test_datacore_diff_direction_789feaf.py -q

Both transitions use legal JSON payloads. Their revision entries must encode
different old/new presence so a reader can tell removal from restoration.
"""

from datacore import Datacore


def test_absent_marker_shaped_value_has_unambiguous_change_direction(tmp_path):
    dc = Datacore(tmp_path / "data")
    dc.pool_register("p", source_url="fixture://p", freshness_max_days=1)
    value = {"__absent__": True}
    dc.ingest("p", [{"key": "a", "payload": {"field": value}}], trace_id="initial")
    dc.ingest("p", [{"key": "a", "payload": {}}], trace_id="remove")
    removed = dc.revisions("p", key="a")[-1]["diff"]["field"]
    dc.ingest("p", [{"key": "a", "payload": {"field": value}}], trace_id="restore")
    restored = dc.revisions("p", key="a")[-1]["diff"]["field"]
    # At 789feaf both are [{"__absent__": true}, {"__absent__": true}].
    # A revision consumer therefore cannot recover which side was missing.
    assert removed != restored, ("removal and restoration encoded identically", removed)
