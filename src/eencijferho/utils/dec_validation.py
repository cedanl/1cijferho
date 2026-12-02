from eencijferho.config import DECODED_SUFFIX, ENRICHED_SUFFIX

# -----------------------------------------------------------------------------
# Organization: CEDA
# License: MIT
# -----------------------------------------------------------------------------
"""
Validates that column values in a converted main CSV match the valid codes
defined in the DEC (decoder) CSV files.

The mapping between DEC files and main file columns is parsed from the
bestandsbeschrijving .txt file via the "Ten behoeve van de decodering van"
sections.

Two mapping types are supported:

  simple    - single-column lookup, e.g.:
                "Ten behoeve van de decodering van de velden:"
                "* Geboorteland"
              Valid codes = first column of DEC CSV.

  composite - two-column key lookup, e.g.:
                "Ten behoeve van de decodering van instellingscode
                 in combinatie met het veld"
                "* Vestigingsnummer"
              Valid pairs = (col1, col2) of DEC CSV.
              Anchor col = the column named in the "van <X> in combinatie" part.
              Each target col is the second key column validated against the anchor.
"""

import json
import logging
import re
from pathlib import Path
from typing import Any

import polars as pl

from eencijferho.io.backends.disk import DiskBackend
from eencijferho.io.text_encoding import read_description_text
from eencijferho.utils.converter_headers import normalize_name
from eencijferho.utils.run_log import log_failed

logger = logging.getLogger(__name__)


def _read_bullet_list(
    lines: list[str], i: int, skip_plus: bool = False
) -> tuple[list[str], int]:
    """Read the "* name" lines from index *i*; return the names and the next index.

    The list ends at the first other line; an empty line is consumed. With
    *skip_plus*, names that still contain a '+' are left out.
    """
    names: list[str] = []
    while i < len(lines):
        col_line = lines[i].strip()
        if col_line.startswith("*"):
            name = col_line.lstrip("* ").strip()
            if not (skip_plus and "+" in name):
                names.append(name)
            i += 1
        elif col_line == "":
            i += 1
            break
        else:
            break
    return names, i


def _dec_header(lines: list[str], i: int) -> str | None:
    """DEC name when line *i* is a "Dec_xxx.asc" header followed by a separator line."""
    line = lines[i].strip()
    if not re.match(r"^Dec_\S+\.asc$", line, re.IGNORECASE):
        return None
    next_line = lines[i + 1].strip() if i + 1 < len(lines) else ""
    if not re.match(r"^[=\-]+$", next_line):
        return None
    return line.replace(".asc", "")


def _parse_decoding_block(
    lines: list[str], i: int
) -> tuple[dict[str, Any] | None, int] | None:
    """Parse the block of decoded fields that starts at line *i*.

    Returns ``(spec, next index)``, with spec None when the block lists no
    columns, or None when line *i* starts no such block.
    """
    line = lines[i].strip()
    # --- Composite key: "Ten behoeve van de decodering van <X> in combinatie met het veld" --- lighthouse: allow-language
    composite_match = re.match(
        r"^Ten behoeve van de decodering van (.+?) in combinatie met het veld",
        line,
        re.IGNORECASE,
    )
    if composite_match:
        anchor_raw = composite_match.group(1).strip()
        targets, i = _read_bullet_list(lines, i + 1)
        if not targets:
            return None, i
        return {"type": "composite", "anchor": anchor_raw, "targets": targets}, i

    # --- Simple key: "Ten behoeve van de decodering van de veld(en):" --- lighthouse: allow-language
    if re.match(r"^Ten behoeve van de decodering van", line, re.IGNORECASE):
        # Skip lines that still contain a '+' (e.g. Dec_vestnr_ho_compleet
        # uses "Instellingscode + Vestigingsnummer van ..." as a single line)
        columns, i = _read_bullet_list(lines, i + 1, skip_plus=True)
        if not columns:
            return None, i
        return {"type": "simple", "columns": columns}, i

    return None


def parse_dec_mapping(dec_txt_path: str | Path) -> dict[str, dict[str, Any]]:
    """
    Parse the bestandsbeschrijving .txt file to build a mapping of
    DEC filename -> validation spec.

    Returns a dict where each value is one of:

        {"type": "simple",    "columns": ["Geboorteland", ...]}
        {"type": "composite", "anchor": "instellingscode",
                              "targets": ["Vestigingsnummer", ...]}

    Simple mappings come from "Ten behoeve van de decodering van de veld(en):"
    Composite mappings come from "Ten behoeve van de decodering van <X>
        in combinatie met het veld"

    The file is read from the local filesystem through the shared reader
    (eencijferho.io.text_encoding), so latin-1 and UTF-8 (with or without
    BOM) give the same names.

    Raises:
        DescriptionEncodingError: When the file contains U+FFFD replacement
            characters.
    """
    text = read_description_text(DiskBackend(), str(dec_txt_path))
    # Same line splitting as text-mode open(): only \r\n, \r and \n end a line.
    lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")

    mapping: dict[str, dict[str, Any]] = {}
    current_dec: str | None = None

    i = 0
    while i < len(lines):
        dec_name = _dec_header(lines, i)
        if dec_name is not None:
            current_dec = dec_name
            i += 2
            continue

        block = _parse_decoding_block(lines, i) if current_dec is not None else None
        if current_dec is None or block is None:
            i += 1
            continue
        spec, i = block
        if spec is not None:
            mapping[current_dec] = spec

    return mapping


def _resolve_col(
    col_name: str,
    csv_cols: dict[str, str],
) -> str | None:
    """Look up the original CSV column for a DEC txt column name via normalize_name."""
    return csv_cols.get(normalize_name(col_name))


def _find_dec_csv(dec_csv_dir: Path, dec_name: str) -> Path | None:
    """Path of the DEC CSV for *dec_name*, or None when it is not there."""
    dec_csv = dec_csv_dir / f"{dec_name}.csv"
    if dec_csv.exists():
        return dec_csv
    matches = list(dec_csv_dir.glob(f"{dec_name}.csv"))
    return matches[0] if matches else None


def _read_dec_table(dec_csv: Path, main_csv_path: str | Path) -> pl.DataFrame | None:
    """Read a DEC CSV as strings; None (logged) when it cannot be read."""
    try:
        return pl.read_csv(
            dec_csv, separator=";", encoding="utf-8", infer_schema_length=0
        )
    except (OSError, ValueError, pl.exceptions.PolarsError) as e:
        log_failed(
            logger,
            "dec_validation",
            e,
            file=dec_csv.name,
            detail=(
                f"DEC validatie: {dec_csv.name} niet leesbaar, "
                f"kolommen van {Path(main_csv_path).name} via deze tabel niet gecontroleerd"
            ),
        )
        return None


def _stripped_values(df: pl.DataFrame, column: str) -> list:
    """Values of *column* as stripped strings (None stays None)."""
    return (
        df.select(pl.col(column).cast(pl.Utf8).str.strip_chars()).to_series().to_list()
    )


def _add_column_result(
    results: dict[str, Any], column: str, dec_file: str, invalid_values: list[str]
) -> None:
    """Append one column outcome to *results* and count a failure."""
    results["column_results"].append(
        {
            "column": column,
            "dec_file": dec_file,
            "invalid_values": invalid_values,
            "status": "ok" if not invalid_values else "failed",
        }
    )
    if invalid_values:
        results["columns_failed"] += 1
        results["total_issues"] += 1


def _check_simple(
    df: pl.DataFrame,
    dec_df: pl.DataFrame,
    spec: dict[str, Any],
    csv_cols: dict[str, str],
    dec_file: str,
    results: dict[str, Any],
) -> None:
    """Check each column of a simple spec against the codes in the DEC table."""
    # Valid codes = all values in first column of DEC CSV
    valid_codes: set[str] = set(
        dec_df.select(pl.col(dec_df.columns[0]).cast(pl.Utf8).str.strip_chars())
        .to_series()
        .drop_nulls()
        .to_list()
    )
    valid_codes.add("")  # always allow empty/null

    for col_name in spec["columns"]:
        original_col = _resolve_col(col_name, csv_cols)
        if original_col is None:
            continue

        results["columns_checked"] += 1
        unique_vals = (
            df.select(pl.col(original_col).cast(pl.Utf8).str.strip_chars())
            .unique()
            .to_series()
            .to_list()
        )
        unique_vals_str = {v if v is not None else "" for v in unique_vals}
        _add_column_result(
            results, original_col, dec_file, sorted(unique_vals_str - valid_codes)
        )


def _check_composite(
    df: pl.DataFrame,
    dec_df: pl.DataFrame,
    spec: dict[str, Any],
    csv_cols: dict[str, str],
    dec_file: str,
    results: dict[str, Any],
) -> None:
    """Check each (anchor, target) pair of a composite spec against the DEC table."""
    # Valid pairs = (col1_value, col2_value) from first two DEC CSV columns
    if len(dec_df.columns) < 2:
        return

    col1, col2 = dec_df.columns[0], dec_df.columns[1]
    valid_pairs: set[tuple[str, str]] = set(
        zip(
            dec_df[col1].cast(pl.Utf8).str.strip_chars().to_list(),
            dec_df[col2].cast(pl.Utf8).str.strip_chars().to_list(),
        )
    )
    # Always allow (empty, empty)
    valid_pairs.add(("", ""))

    anchor_original = _resolve_col(spec["anchor"], csv_cols)
    if anchor_original is None:
        return  # anchor column not in this file

    for target_name in spec["targets"]:
        target_original = _resolve_col(target_name, csv_cols)
        if target_original is None:
            continue

        results["columns_checked"] += 1

        pairs_in_csv = set(
            zip(
                _stripped_values(df, anchor_original),
                _stripped_values(df, target_original),
            )
        )

        invalid_pairs = sorted(
            (a or "", b or "")
            for a, b in pairs_in_csv
            if (a or "", b or "") not in valid_pairs
        )
        _add_column_result(
            results,
            f"{anchor_original} + {target_original}",
            dec_file,
            [f"({a}, {b})" for a, b in invalid_pairs],
        )


def validate_with_dec_files(
    main_csv_path: str | Path,
    dec_csv_dir: str | Path,
    mapping: dict[str, dict[str, Any]],
) -> tuple[bool, dict[str, Any]]:
    """
    Validate columns in a main CSV against valid codes from DEC CSV files.

    Args:
        main_csv_path: Path to the converted main CSV (semicolon-separated, UTF-8).
        dec_csv_dir: Directory containing converted DEC CSV files.
        mapping: Output of parse_dec_mapping().

    Returns:
        Tuple of (success, results) with per-column outcomes.
    """
    results: dict[str, Any] = {
        "columns_checked": 0,
        "columns_failed": 0,
        "column_results": [],
        "total_issues": 0,
    }

    try:
        df = pl.read_csv(
            main_csv_path, separator=";", encoding="utf-8", infer_schema_length=0
        )
    except (OSError, ValueError, pl.exceptions.PolarsError) as e:
        # A CSV read error can quote cell values: the run log gets the type only.
        log_failed(
            logger,
            "dec_validation",
            e,
            file=str(main_csv_path),
            detail=f"DEC validatie: {Path(main_csv_path).name} niet leesbaar",
        )
        results["load_error"] = str(e)
        results["total_issues"] += 1
        return False, results

    # Build lookup: snake_case column name -> original column name
    csv_cols = {normalize_name(c): c for c in df.columns}

    dec_csv_dir = Path(dec_csv_dir)

    for dec_name, spec in mapping.items():
        dec_csv = _find_dec_csv(dec_csv_dir, dec_name)
        if dec_csv is None:
            continue
        dec_df = _read_dec_table(dec_csv, main_csv_path)
        if dec_df is None:
            continue

        if spec["type"] == "simple":
            _check_simple(df, dec_df, spec, csv_cols, dec_csv.name, results)
        elif spec["type"] == "composite":
            _check_composite(df, dec_df, spec, csv_cols, dec_csv.name, results)

    success = results["total_issues"] == 0
    return success, results


def validate_with_dec_files_folder(
    output_dir: str | Path,
    dec_txt_path: str | Path,
) -> dict[str, Any]:
    """
    Run DEC validation on all non-decoded, non-enriched CSV files in output_dir.

    Returns a summary dict keyed by filename.
    """
    output_dir = Path(output_dir)
    mapping = parse_dec_mapping(dec_txt_path)

    summary: dict[str, Any] = {}

    main_csvs = [
        f
        for f in output_dir.glob("*.csv")
        if not f.name.startswith("Dec_")
        and not f.name.endswith(DECODED_SUFFIX)
        and not f.name.endswith(ENRICHED_SUFFIX)
    ]

    for csv_file in main_csvs:
        success, results = validate_with_dec_files(csv_file, output_dir, mapping)
        summary[csv_file.name] = {"success": success, "results": results}

    return summary


def read_dec_validation_log(log_path: str | Path) -> list[dict[str, Any]]:
    """
    Read the dec_validation_log JSON and return a flat list of failing columns.

    Returns list of dicts with keys: file, column, dec_file, invalid_values.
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
                        "dec_file": col.get("dec_file", ""),
                        "invalid_values": col["invalid_values"],
                    }
                )
    return failures
