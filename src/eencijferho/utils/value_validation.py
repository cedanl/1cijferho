from eencijferho.config import DECODED_SUFFIX, ENRICHED_SUFFIX

# -----------------------------------------------------------------------------
# Organization: CEDA
# License: MIT
# -----------------------------------------------------------------------------
"""
Validates that column values in a converted CSV match the allowed values
defined in the bestandsbeschrijving (variable_metadata.json).
"""

import json
import logging
import re
from pathlib import Path
from typing import Any

import polars as pl

from eencijferho.utils.converter_headers import normalize_name
from eencijferho.utils.run_log import log_failed

logger = logging.getLogger(__name__)


def _has_exhaustive_values(var: dict[str, Any], values: dict) -> bool:
    """True when *values* lists every allowed code of *var* (see _build_lookup)."""
    if "reference" in values or "list" in values:
        return False
    # Skip non-exhaustive fields: DUO marks these with a '>' note below the
    # value ("0000 = …" / "> 0000 voor overige inschrijvingen"), meaning the
    # list does not cover every case. The parser records that as
    # non_exhaustive_values; the ' > ' check stays for JSON from an older
    # extractor, which still carries the marker inside the value text.
    if var.get("non_exhaustive_values"):
        return False
    if any(" > " in str(v) for v in values.values()):
        return False
    # Skip open-ended fields: [gevuld] means "any non-empty value is valid"
    if any(
        re.match(r"^\[gevuld\]$", str(k).strip(), re.IGNORECASE) for k in values
    ):
        return False
    # Skip range fields: " t/m " in keys or value descriptions indicates a numeric range
    if any(" t/m " in str(k) for k in values):
        return False
    if any(" t/m " in str(v) for v in values.values()):
        return False
    # Skip fields that reference an external file for remaining values
    return not any("Zie bestand" in str(v) for v in values.values())


def _add_allowed_value(allowed_clean: set, value: str) -> None:
    """Add one allowed code; a bracketed key such as [leeg] allows the empty value."""
    if re.match(r"^\[.*\]$", value):
        allowed_clean.add("")
        return
    allowed_clean.add(value)
    # Also add zero-stripped version so "01" matches "1" in data
    if value.isdigit():
        allowed_clean.add(value.lstrip("0") or "0")


def _allowed_values(values: dict) -> set:
    """Allowed string values of one variable, from the keys of its values spec."""
    allowed_clean: set = set()
    for k in values:
        key = str(k).strip()
        # Handle compound keys like "[leeg] of 0" — split and add each part
        if re.search(r"\[leeg\]", key, re.IGNORECASE) and " of " in key:
            for part in key.split(" of "):
                _add_allowed_value(allowed_clean, part.strip())
        else:
            _add_allowed_value(allowed_clean, key)
    return allowed_clean


def _build_lookup(variables: list[dict[str, Any]]) -> dict[str, set]:
    """
    Build a dict mapping normalised column name -> set of allowed string values.
    Only includes variables that have an exhaustive key-value `values` spec.

    Skips:
    - Fields with 'reference' or 'list' values (non-concrete)
    - Fields where any value description contains ' > ' — DUO notation for
      "value X for case Y > value Z for all other cases", meaning the list is
      not exhaustive and we cannot reliably validate against it. The parser
      records this as non_exhaustive_values.
    """
    lookup: dict[str, set] = {}
    for var in variables:
        values = var.get("values", {})
        if not values or not _has_exhaustive_values(var, values):
            continue
        allowed_clean = _allowed_values(values)
        norm_name = normalize_name(var["name"])
        lookup[norm_name] = allowed_clean
    return lookup


def validate_column_values(
    data_file_path: str | Path,
    variable_metadata_path: str | Path,
) -> tuple[bool, dict[str, Any]]:
    """
    Validate column values in a CSV file against allowed values from metadata.

    Args:
        data_file_path: Path to a converted CSV file (semicolon-separated, UTF-8).
        variable_metadata_path: Path to variable_metadata.json.

    Returns:
        Tuple of (success, results) where results contains per-column outcomes.
    """
    results: dict[str, Any] = {
        "columns_checked": 0,
        "columns_failed": 0,
        "column_results": [],
        "total_issues": 0,
    }

    try:
        with open(variable_metadata_path, encoding="utf-8") as f:
            variables = json.load(f)
    except (
        OSError,
        ValueError,
    ) as e:  # ValueError: JSONDecodeError, UnicodeDecodeError
        log_failed(
            logger,
            "value_validation",
            e,
            file=str(variable_metadata_path),
            show_message=True,
            detail=f"Kolomwaarden validatie: {Path(variable_metadata_path).name} niet leesbaar",
        )
        results["load_error"] = str(e)
        results["total_issues"] += 1
        return False, results

    lookup = _build_lookup(variables)
    if not lookup:
        results["warning"] = (
            "No columns with concrete allowed values found in metadata."
        )
        return True, results

    try:
        df = pl.read_csv(
            data_file_path, separator=";", encoding="utf-8", infer_schema_length=0
        )
    except (OSError, ValueError, pl.exceptions.PolarsError) as e:
        # A CSV read error can quote cell values: the run log gets the type only.
        log_failed(
            logger,
            "value_validation",
            e,
            file=str(data_file_path),
            detail=f"Kolomwaarden validatie: {Path(data_file_path).name} niet leesbaar",
        )
        results["load_error"] = str(e)
        results["total_issues"] += 1
        return False, results

    csv_cols = {normalize_name(c): c for c in df.columns}

    for norm_name, allowed in lookup.items():
        original_col = csv_cols.get(norm_name)
        if original_col is None:
            continue  # column not in this file, skip silently

        results["columns_checked"] += 1

        unique_vals = (
            df.select(pl.col(original_col).cast(pl.Utf8).str.strip_chars())
            .unique()
            .to_series()
            .to_list()
        )
        unique_vals_str = {v if v is not None else "" for v in unique_vals}

        invalid = unique_vals_str - allowed
        # Remove empty string from invalid if [leeg]/empty is already in allowed or
        # if there are null-derived empties not relevant to validation
        # (Only flag truly unexpected values)
        invalid_reported = {v for v in invalid if v != "" or "" not in allowed}

        col_result: dict[str, Any] = {
            "column": original_col,
            "allowed_values": sorted(allowed),
            "invalid_values": sorted(invalid_reported),
            "status": "ok" if not invalid_reported else "failed",
        }

        if invalid_reported:
            results["columns_failed"] += 1
            results["total_issues"] += 1

        results["column_results"].append(col_result)

    success = results["total_issues"] == 0
    return success, results


def validate_column_values_folder(
    output_dir: str | Path,
    variable_metadata_path: str | Path,
) -> dict[str, Any]:
    """
    Run validate_column_values on all non-decoded, non-enriched CSV files in output_dir.

    Returns a summary dict keyed by filename.
    """
    output_dir = Path(output_dir)
    summary: dict[str, Any] = {}

    csv_files = [
        f
        for f in output_dir.glob("*.csv")
        if not f.name.endswith(DECODED_SUFFIX) and not f.name.endswith(ENRICHED_SUFFIX)
    ]

    for csv_file in csv_files:
        success, results = validate_column_values(csv_file, variable_metadata_path)
        summary[csv_file.name] = {"success": success, "results": results}

    return summary


def read_value_validation_log(log_path: str | Path) -> list[dict[str, Any]]:
    """
    Read (5b)_value_validation_log_latest.json and return a flat list of failing columns.

    Returns list of dicts with keys: file, column, invalid_values.
    Returns empty list if log does not exist or has no failures.
    """
    log_path = Path(log_path)
    if not log_path.exists():
        return []
    with open(log_path, encoding="utf-8") as f:
        data = json.load(f)
    failures = []
    for fname, file_results in data.get("details", {}).items():
        for col in file_results.get("column_results", []):
            if col.get("status") == "failed":
                failures.append(
                    {
                        "file": fname,
                        "column": col["column"],
                        "invalid_values": col["invalid_values"],
                    }
                )
    return failures
