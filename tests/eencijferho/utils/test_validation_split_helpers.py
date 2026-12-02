"""Validation behaviour kept through the split into helpers (#175).

Synthetic codes only.
"""

import json

import polars as pl
import pytest

from eencijferho.utils.snapshot_validator import generate_snapshot, validate_snapshot
from eencijferho.utils.value_validation import _build_lookup


def test_build_lookup_splits_leeg_keys_and_strips_zeros():
    lookup = _build_lookup(
        [
            {"name": "Indicatie", "values": {"[leeg] of 01": "Onbekend", "02": "Twee"}},
            {"name": "Soort", "values": {"[leeg]": "Leeg", "A": "Een"}},
        ]
    )

    assert lookup["indicatie"] == {"", "01", "1", "02", "2"}
    assert lookup["soort"] == {"", "A"}


@pytest.mark.parametrize(
    "var",
    [
        {"name": "Ref", "values": {"reference": "Dec_x"}},
        {"name": "Lijst", "values": {"list": ["a"]}},
        {"name": "Open", "values": {"1": "a"}, "non_exhaustive_values": True},
        {"name": "Oud", "values": {"1": "a > b voor overige"}},
        {"name": "Gevuld", "values": {" [Gevuld] ": "elke waarde"}},
        {"name": "Bereik", "values": {"1 t/m 9": "cijfer"}},
        {"name": "Bereik2", "values": {"1": "1 t/m 9"}},
        {"name": "Extern", "values": {"1": "Zie bestand Dec_x"}},
        {"name": "Leeg", "values": {}},
    ],
)
def test_build_lookup_skips_fields_that_are_not_exhaustive(var):
    assert _build_lookup([var]) == {}


@pytest.fixture
def snapshot_case(tmp_path):
    output = tmp_path / "output"
    output.mkdir()
    (output / "EV-test.csv").write_bytes(b"code;label\n0001;Een\n")
    snapshot = tmp_path / "snapshot.json"
    generate_snapshot(str(output), str(snapshot))
    return output, snapshot


def _edit_entry(snapshot, **changes):
    data = json.loads(snapshot.read_text(encoding="utf-8"))
    data["files"]["EV-test.csv"].update(changes)
    snapshot.write_text(json.dumps(data), encoding="utf-8")


def test_schema_changes_are_each_reported(snapshot_case):
    output, snapshot = snapshot_case
    _edit_entry(snapshot, row_count=5, column_count=3, columns=["code", "oud"])

    passed, errors, _ = validate_snapshot(str(output), str(snapshot))

    assert not passed
    assert errors == [
        "EV-test.csv: rijen 1 ≠ verwacht 5",
        "EV-test.csv: kolommen 2 ≠ verwacht 3",
        "EV-test.csv: kolomnamen verwijderd: ['oud']",
        "EV-test.csv: kolomnamen toegevoegd: ['label']",
    ]


def test_parquet_dtype_change_is_reported(tmp_path):
    # Only Parquet entries carry dtypes; a CSV is read as strings.
    output = tmp_path / "output"
    output.mkdir()
    pl.DataFrame({"code": ["0001"], "aantal": [3]}).write_parquet(
        output / "EV-test.parquet"
    )
    snapshot = tmp_path / "snapshot.json"
    generate_snapshot(str(output), str(snapshot))
    data = json.loads(snapshot.read_text(encoding="utf-8"))
    data["files"]["EV-test.parquet"]["dtypes"]["aantal"] = "String"
    snapshot.write_text(json.dumps(data), encoding="utf-8")

    passed, errors, _ = validate_snapshot(str(output), str(snapshot))

    assert not passed
    assert errors == ["EV-test.parquet: kolom 'aantal' type Int64 ≠ verwacht String"]
