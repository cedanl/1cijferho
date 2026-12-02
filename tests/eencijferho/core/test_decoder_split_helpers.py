"""Decoder behaviour kept through the split into helpers (#175).

Synthetic codes and labels only.
"""

import json

import polars as pl
import pytest

from eencijferho.core.decoder import (
    _apply_single_mapping,
    _fallback_code_column,
    load_variable_mappings,
)


@pytest.mark.parametrize(
    ("title", "code_col", "columns", "expected"),
    [
        # The code column is there: always used as is.
        ("dec_landcode", "landcode", ["landcode", "code_land"], "landcode"),
        # Known tables fall back to their alternative name ...
        ("dec_landcode", "landcode", ["code_land"], "code_land"),
        (
            "dec_nationaliteitscode_2024",
            "nat",
            ["code_nationaliteit"],
            "code_nationaliteit",
        ),
        # ... and are skipped when that is missing too.
        ("dec_landcode", "landcode", ["iets_anders"], None),
        ("dec_nationaliteitscode", "nat", ["iets_anders"], None),
        # Other tables keep their code column, also when the Dec CSV lacks it.
        ("dec_vooropl", "vooropl", ["iets_anders"], "vooropl"),
    ],
)
def test_fallback_code_column(title, code_col, columns, expected):
    assert _fallback_code_column(title, code_col, columns) == expected


def test_empty_or_code_key_gives_every_code_variant(tmp_path):
    path = tmp_path / "variable_metadata.json"
    path.write_text(
        json.dumps(
            [
                {
                    "name": "Indicatie",
                    "values": {
                        "[leeg] of 0": "Onbekend",
                        " 1 ": "Ja",
                        "j": "Ja (kort)",
                    },
                }
            ]
        ),
        encoding="utf-8",
    )

    maps = load_variable_mappings(str(path))

    mapping = maps["indicatie"]["mapping"]
    assert maps["indicatie"]["orig_name"] == "Indicatie"
    # The leeg key stays; "0" becomes a key of its own with its variants.
    assert mapping["[leeg] of 0"] == "Onbekend"
    assert mapping["0"] == mapping["00"] == mapping[0] == "Onbekend"
    # Keys are stripped and get a zero-padded and an int variant.
    assert mapping["1"] == mapping["01"] == mapping[1] == "Ja"
    # A lower-case key also gets its upper-case variant.
    assert mapping["j"] == mapping["J"] == "Ja (kort)"


def test_metadata_listing_code_separately_wins_over_the_leeg_part(tmp_path):
    path = tmp_path / "variable_metadata.json"
    path.write_text(
        json.dumps([{"name": "Veld", "values": {"0": "Nul", "[leeg] of 0": "Leeg"}}]),
        encoding="utf-8",
    )

    mapping = load_variable_mappings(str(path))["veld"]["mapping"]

    assert mapping["0"] == "Nul"
    assert mapping["[leeg] of 0"] == "Leeg"


def test_mapping_lookup_order_and_int_fallback():
    df = pl.DataFrame({"veld": [" 01 ", "7", "x", "", None, "9"]})
    # "01" maps to None, so its lookup falls through to the int key 1.
    mapping = {"01": None, 1: "Een", "07": "Zeven", "X": "Iks", "[leeg]": "Leeg"}

    result = _apply_single_mapping(df, "veld", mapping, "veld", "Veld")

    assert result["veld"].to_list() == ["Een", "Zeven", "Iks", "Leeg", None, "9"]


def test_long_label_mapping_is_withheld():
    df = pl.DataFrame({"veld": ["1", "2"]})
    mapping = {"1": "x" * 301, "2": "Twee"}

    result = _apply_single_mapping(df, "veld", mapping, "veld", "Veld")

    assert result["veld"].to_list() == ["1", "2"]
