# -----------------------------------------------------------------------------
# Organization: CEDA
# Original Author: Ash Sewnandan
# Contributors: -
# License: MIT
# -----------------------------------------------------------------------------
"""
Extractor module for 1cijferho data. Extracts field tables from DUO bestandsbeschrijving
text files and converts them to JSON and Excel formats.

Public API:
    extract_tables_from_txt(txt_file, json_output_folder)
        Extracts tables from a .txt/.asc file and saves them as JSON.
    process_txt_folder(input_folder, json_output_folder)
        Processes all Bestandsbeschrijving*.txt and *.asc files in a folder.
    extract_excel_from_json(json_file, excel_output_folder)
        Converts a JSON metadata file to one Excel file per table.
    process_json_folder(json_input_folder, excel_output_folder)
        Converts all JSON files in a folder to Excel files.
    write_variable_metadata(input_dir, json_folder)
        Writes a consolidated variable_metadata.json from all input text files.
"""

import datetime
import json
import logging
import os
import re
from typing import Any

import polars as pl
import xlsxwriter
from rich.console import Console

from eencijferho.config import FIELD_WIDTH_HEADER, START_POSITION_HEADER
from eencijferho.io.decorators import with_storage
from eencijferho.io.text_encoding import DescriptionEncodingError, read_description_text
from eencijferho.utils.run_log import log_failed, log_unexpected

from .dec_layouts import (
    INFERRED_LAYOUT_NOTE,
    SUPPLEMENTARY_LAYOUT_FILENAME,
    supplementary_tables,
)

_console = Console()
logger = logging.getLogger(__name__)

# Constants for table extraction
MAX_LOOKAHEAD_LINES_FOR_DECODING_SECTION = (
    20  # Lines to search for "Ten behoeve van de decodering" section
)
MAX_LOOKAHEAD_LINES_FOR_VARIABLE_LIST = 50  # Lines to search for bullet-pointed variable list (longer because list can be extended)


def _extract_decoding_variables(lines: list[str], start_index: int) -> list[str]:
    """
    Extracts decoding variables from lines starting at start_index.

    Looks for the "Ten behoeve van de decodering" or "Ten behoeve van de vertaling" section and extracts bullet-pointed variables.

    Args:
        lines (list[str]): List of text lines to search.
        start_index (int): Index to start searching from.

    Returns:
        list[str]: List of decoding variable names.

    Edge Cases:
        - Stops at section dividers or unrelated content.
        - Handles empty lines and notes.

    Example:
        >>> _extract_decoding_variables(lines, 10)
    """
    decoding_variables = []
    j = start_index

    while j < len(lines) and j < start_index + MAX_LOOKAHEAD_LINES_FOR_DECODING_SECTION:
        current_line = lines[j].strip().lower()

        if ("ten behoeve van de decodering" in current_line) or (
            "ten behoeve van de vertaling" in current_line
        ):
            j += 1
            while (
                j < len(lines)
                and j < start_index + MAX_LOOKAHEAD_LINES_FOR_VARIABLE_LIST
            ):
                var_line = lines[j].strip()
                if var_line.startswith("*"):
                    var_name = var_line[1:].strip()
                    if var_name:
                        decoding_variables.append(var_name)
                    j += 1
                elif not var_line:
                    j += 1
                elif (
                    var_line.startswith("NB:")
                    or var_line.startswith("Opmerking:")
                    or var_line.startswith("Mogelijke")
                ):
                    break
                else:
                    break
            break

        if current_line.startswith("==") or "startpositie" in current_line:
            break

        j += 1

    return decoding_variables


# ---------------------------------------------------------------------------
# Private helpers for extract_tables_from_txt
# ---------------------------------------------------------------------------


@with_storage
def _read_description(storage, path: str) -> str | None:
    """Read a file description via the shared reader. Returns None on IO errors.

    A DescriptionEncodingError (U+FFFD in the decoded text) is not an IO error:
    it propagates so the caller stops instead of reporting "no tables found".
    """
    try:
        return read_description_text(storage, path)
    except DescriptionEncodingError:
        raise
    except (
        Exception
    ) as e:  # catch-all: any storage backend error; the file yields no tables
        log_failed(
            logger,
            "description_read",
            e,
            file=path,
            show_message=True,
            detail=f"Error reading {path}",
        )
        return None


def _find_title_above(lines: list[str], header_index: int) -> str:
    """Look backwards from header_index for a title above a '==' divider line."""
    for j in range(header_index - 1, max(0, header_index - 10), -1):
        if lines[j].strip().startswith("=="):
            if j > 0 and lines[j - 1].strip():
                return lines[j - 1].strip()
            break
    return ""


def _parse_tables(lines: list[str]) -> list[dict]:
    """Parse all tables from a list of lines from a bestandsbeschrijving file."""
    found = False
    table_title = ""
    table_content: list[str] = []
    table_start_idx = 0
    tables_found = 0
    all_tables: list[dict] = []

    for i, line in enumerate(lines):
        if "startpositie" in line.lower() and not found:
            found = True
            tables_found += 1
            table_start_idx = i
            table_content = [line]
            title = _find_title_above(lines, i)
            table_title = title if title else f"untitled_table_{tables_found}"
        elif found:
            if not line.strip():
                found = False
                decoding_variables = _extract_decoding_variables(lines, i + 1)
                all_tables.append(
                    {
                        "table_number": tables_found,
                        "table_title": table_title,
                        "content": table_content,
                        "decoding_variables": decoding_variables,
                    }
                )
                table_content = []
                continue
            table_content.append(line)

    if found and table_content:
        decoding_variables = _extract_decoding_variables(
            lines, table_start_idx + len(table_content)
        )
        all_tables.append(
            {
                "table_number": tables_found,
                "table_title": table_title,
                "content": table_content,
                "decoding_variables": decoding_variables,
            }
        )

    return all_tables


@with_storage
def _save_tables_json(
    storage, all_tables: list[dict], txt_file: str, json_output_folder: str
) -> str:
    """Write all_tables to a JSON file named after txt_file via storage. Returns the path."""
    base_filename = os.path.splitext(os.path.basename(txt_file))[0]
    json_path = os.path.join(json_output_folder, f"{base_filename}.json")
    storage.write_json({"filename": base_filename, "tables": all_tables}, json_path)
    return json_path


def extract_tables_from_txt(txt_file: str, json_output_folder: str) -> str | None:
    """
    Extracts tables from a .txt or .asc file and saves them as JSON.

    Args:
        txt_file (str): Path to the .txt or .asc file.
        json_output_folder (str): Folder to save the output JSON.

    Returns:
        str | None: Path to the saved JSON file, or None if extraction failed.

    Raises:
        DescriptionEncodingError: When the decoded file contains U+FFFD
            replacement characters (see eencijferho.io.text_encoding).

    Edge Cases:
        - Handles file read errors gracefully.
        - Creates output folder if missing.

    Example:
        >>> extract_tables_from_txt('Bestandsbeschrijving_1cyferho_2023_v1.1_DEMO.txt', 'data/00-metadata/json')
    """
    text = _read_description(txt_file)
    if text is None:
        return None
    all_tables = _parse_tables(text.split("\n"))
    if not all_tables:
        return None
    return _save_tables_json(all_tables, txt_file, json_output_folder)


_DEC_TITLE_RE = re.compile(r"Dec_[\w-]+\.asc", re.IGNORECASE)


@with_storage
def _described_dec_files(storage, json_files: list[str]) -> set[str]:
    """Lower-cased ``Dec_X.asc`` names that a table title in json_files describes."""
    described: set[str] = set()
    for json_file in json_files:
        try:
            data = storage.read_json(json_file)
        except (OSError, ValueError) as e:
            print(f"Error reading {json_file}: {e}")
            continue
        for table in data.get("tables", []):
            m = _DEC_TITLE_RE.search(table.get("table_title", ""))
            if m:
                described.add(m.group(0).lower())
    return described


@with_storage
def _write_supplementary_layouts(
    storage,
    input_files: list[str],
    extracted_files: list[str],
    json_output_folder: str,
    log_data: dict,
) -> str | None:
    """Write the inferred Dec layouts (see ``dec_layouts``) as an extra JSON.

    Only for Dec files that are in the input folder and that no DUO
    bestandsbeschrijving describes: a layout from DUO always wins. Each layout
    is logged in ``log_data`` with a note that it is inferred, not from DUO.

    Returns the JSON path, or None when no layout was needed.
    """
    present = {os.path.basename(f).lower(): os.path.basename(f) for f in input_files}
    described = _described_dec_files(extracted_files)
    tables = []
    for title, table in supplementary_tables().items():
        if title.lower() not in present or title.lower() in described:
            continue
        tables.append({"table_number": len(tables) + 1, **table})
        file_name = present[title.lower()]
        file_log = next(
            (e for e in log_data["processed_files"] if e.get("file") == file_name), None
        )
        if file_log is None:
            file_log = {"file": file_name, "status": "no_tables_found", "output": None}
            log_data["processed_files"].append(file_log)
        file_log["layout"] = f"{SUPPLEMENTARY_LAYOUT_FILENAME}.json"
        file_log["layout_note"] = INFERRED_LAYOUT_NOTE
        _console.print(f"[yellow]{file_name}: {INFERRED_LAYOUT_NOTE}")

    if not tables:
        return None
    json_path = os.path.join(
        json_output_folder, f"{SUPPLEMENTARY_LAYOUT_FILENAME}.json"
    )
    storage.write_json(
        {"filename": SUPPLEMENTARY_LAYOUT_FILENAME, "tables": tables}, json_path
    )
    return json_path


@with_storage
def process_txt_folder(
    storage, input_folder: str, json_output_folder: str = "data/00-metadata/json"
) -> list[str]:
    """
    Finds all .txt files containing 'Bestandsbeschrijving' in the root directory and extracts tables from them.
    Also processes all .asc files in the root directory.

    Args:
        input_folder (str): Folder to search for .txt and .asc files.
        json_output_folder (str, optional): Output folder for JSON files. Defaults to 'data/00-metadata/json'.

    Returns:
        list[str]: Paths to all extracted JSON files.

    Raises:
        DescriptionEncodingError: When a file description contains U+FFFD
            replacement characters; processing stops at that file.

    Edge Cases:
        - Removes any existing JSON files in the output folder.
        - Handles missing input folder gracefully.

    Example:
        >>> process_txt_folder('data/01-input')
    """
    for f in storage.list_files(f"{json_output_folder}/*.json"):
        storage.delete(f)

    # Setup logging — log folder is a sibling of json_output_folder
    log_folder = os.path.join(os.path.dirname(json_output_folder), "logs")

    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    timestamped_log_file = os.path.join(
        log_folder, f"json_processing_log_{timestamp}.json"
    )
    latest_log_file = os.path.join(log_folder, "(1)_json_processing_log_latest.json")

    log_data = {
        "timestamp": timestamp,
        "input_folder": input_folder,
        "output_folder": json_output_folder,
        "status": "started",
        "processed_files": [],
        "total_files_processed": 0,
        "total_files_extracted": 0,
        "no_tables_found_count": 0,
        "no_tables_found_files": [],
    }

    filter_keyword = "Bestandsbeschrijving"
    extracted_files = []
    total_processed = 0

    all_files = storage.list_files(f"{input_folder}/*")
    for filepath in all_files:
        filename = os.path.basename(filepath)
        file_is_txt = filename.endswith(".txt") and filter_keyword in filename
        file_is_asc = filename.endswith(".asc")

        if file_is_txt or file_is_asc:
            file_log = {"file": filename, "status": "processing", "output": None}
            json_path = extract_tables_from_txt(filepath, json_output_folder)
            total_processed += 1
            if not json_path:
                # Data files and Dec_*.asc carry no tables: count them, do not list
                # them as findings, so real errors stand out in the log.
                log_data["no_tables_found_files"].append(filename)
                continue
            extracted_files.append(json_path)
            file_log["status"] = "success"
            file_log["output"] = os.path.basename(json_path)
            log_data["processed_files"].append(file_log)

    supplementary_json = _write_supplementary_layouts(
        all_files, extracted_files, json_output_folder, log_data
    )
    if supplementary_json:
        extracted_files.append(supplementary_json)

    log_data["status"] = "completed"
    log_data["total_files_processed"] = total_processed
    log_data["total_files_extracted"] = len(extracted_files)
    log_data["no_tables_found_count"] = len(log_data["no_tables_found_files"])

    storage.write_json(log_data, timestamped_log_file)
    storage.write_json(log_data, latest_log_file)

    _console.print(f"[green]Processed {log_data['total_files_processed']} text files")
    _console.print(
        f"[green]Extracted tables to {log_data['total_files_extracted']} JSON files"
    )
    _console.print(
        f"[green]No tables found in {log_data['no_tables_found_count']} files "
        f"(data and Dec files; listed in the log)"
    )
    _console.print(
        f"[blue]Log saved to: {os.path.basename(latest_log_file)} and {os.path.basename(timestamped_log_file)} in {log_folder}"
    )

    return extracted_files


@with_storage
def write_variable_metadata(
    storage,
    input_dir: str = "data/01-input",
    json_folder: str = "data/00-metadata/json",
    output_filename: str = "variable_metadata.json",
) -> None:
    """
    Scans all Bestandsbeschrijving*.txt files (recursively) from input_dir and writes a consolidated variable metadata JSON.

    Args:
        input_dir (str, optional): Folder to search for input text files. Defaults to 'data/01-input'.
        json_folder (str, optional): Output folder for JSON file. Defaults to 'data/00-metadata/json'.
        output_filename (str, optional): Name for output file. Defaults to 'variable_metadata.json'.

    Returns:
        None

    Raises:
        DescriptionEncodingError: When a file description contains U+FFFD
            replacement characters (other parser errors are only printed).

    Edge Cases:
        - Handles missing input files or parser errors gracefully.
        - Avoids duplicate variables by name across all files.

    Example:
        >>> write_variable_metadata()
    """
    output_path = os.path.join(json_folder, output_filename)

    try:
        from .parse_metadata import parse_metadata_file
    except ImportError:
        _console.print("[red]Error importing canonical parser for variable metadata")
        return

    txt_files = storage.list_files(f"{input_dir}/**/Bestandsbeschrijving*.txt")
    if not txt_files:
        _console.print(
            f"[yellow]No Bestandsbeschrijving*.txt files found in {input_dir}"
        )
        return

    all_vars = []
    seen_names = set()
    for txt_file in txt_files:
        try:
            vars_out = parse_metadata_file(txt_file)
            for variable in vars_out:
                name = variable.get("name")
                if name and name not in seen_names:
                    all_vars.append(variable)
                    seen_names.add(name)
        except DescriptionEncodingError:
            raise
        except (
            Exception
        ) as e:  # catch-all: one unparsable description must not stop the others
            log_failed(
                logger,
                "variable_metadata_parse",
                e,
                file=txt_file,
                show_message=True,
                detail=f"Parser failed for {txt_file}",
            )

    if all_vars:
        storage.write_json(all_vars, output_path)
        _console.print(
            f"[blue]Consolidated {len(all_vars)} variables from {len(txt_files)} files into {output_path}"
        )
    else:
        _console.print("[yellow]No variables found in any file! Did parsing fail?")
    return


# ---------------------------------------------------------------------------
# Private helpers for extract_excel_from_json
# ---------------------------------------------------------------------------


def _sanitize_filename(filename: str) -> str:
    """Remove or replace characters that are invalid in filenames."""
    return re.sub(r'[\\/*?:"<>|]', "_", filename)


def _parse_data_line(
    line: str, start_pos_index: int, aantal_pos_index: int
) -> tuple[str, int, int, str] | None:
    """Parse one content line into (field_name, start_pos, aantal_pos, comment).

    Returns None when the line cannot produce a valid row.
    Handles two cases:
      1. Line contains both 'Startpositie' and 'Aantal posities' keywords (repeated header).
      2. Normal data line parsed by character position.
    """
    # Case 1: line repeats both header keywords
    if START_POSITION_HEADER in line and FIELD_WIDTH_HEADER in line:
        modified = line.replace(START_POSITION_HEADER, f"|{START_POSITION_HEADER}")
        modified = modified.replace(FIELD_WIDTH_HEADER, f"|{FIELD_WIDTH_HEADER}|")
        parts = modified.split("|")
        if len(parts) >= 3:
            field_name = parts[0].strip()
            start_str = parts[1].replace(START_POSITION_HEADER, "").strip()
            aantal_str = parts[2].replace(FIELD_WIDTH_HEADER, "").strip()
            comment = parts[3].strip() if len(parts) > 3 else ""
            if field_name and start_str.isdigit() and aantal_str.isdigit():
                return field_name, int(start_str), int(aantal_str), comment
        return None

    # Case 2: normal data line
    if len(line) <= start_pos_index:
        return None

    # Field name: everything before the first digit at/after start_pos_index
    pos_start = next(
        (j for j in range(start_pos_index, len(line)) if line[j].isdigit()), None
    )
    field_name = (
        line[:pos_start].rstrip()
        if pos_start is not None
        else line[:start_pos_index].rstrip()
    )

    # Start position digits
    i = start_pos_index
    while i < len(line) and not line[i].isdigit():
        i += 1
    start_digits = ""
    while i < len(line) and line[i].isdigit():
        start_digits += line[i]
        i += 1
    if not start_digits:
        return None

    # Aantal posities digits
    if len(line) <= aantal_pos_index:
        return None
    i = aantal_pos_index
    while i < len(line) and not line[i].isdigit():
        i += 1
    aantal_digits = ""
    while i < len(line) and line[i].isdigit():
        aantal_digits += line[i]
        i += 1
    if not aantal_digits:
        return None

    # Optional comment after aantal posities
    while i < len(line) and line[i].isspace():
        i += 1
    comment = line[i:].strip() if i < len(line) else ""

    if not field_name:
        return None
    return field_name, int(start_digits), int(aantal_digits), comment


def _build_table_rows(
    content_array: list[str], start_pos_index: int, aantal_pos_index: int
) -> tuple[list[list[Any]], int]:
    """Build Excel row data from a table's content_array.

    Returns (rows, valid_content_lines) where rows[0] is the header row
    and valid_content_lines counts successfully parsed data rows.
    """
    rows: list[list[Any]] = [
        ["ID", "Naam", START_POSITION_HEADER, FIELD_WIDTH_HEADER, "Opmerking"]
    ]
    valid_content_lines = 0
    row_id = 1

    for line in content_array[1:]:
        if not line.strip():
            continue
        parsed = _parse_data_line(line, start_pos_index, aantal_pos_index)
        if parsed is None:
            _console.print(f"[yellow]Skipping row: could not parse line: {line[:80]!r}")
            continue
        field_name, start_pos, aantal_pos, comment = parsed
        rows.append([row_id, field_name, start_pos, aantal_pos, comment])
        row_id += 1
        valid_content_lines += 1

    return rows, valid_content_lines


def _write_table_excel(
    rows: list[list[Any]],
    decoding_variables: list[str],
    output_path: str,
    storage=None,
) -> int:
    """Write rows (and optional decoding variables) to an Excel file.

    When *storage* is provided the file is written via the storage backend
    (BytesIO buffer), otherwise it falls back to direct disk I/O.

    Returns the number of data rows written. Raises on write failure.
    """
    from io import BytesIO

    main_rows = [row for row in rows if isinstance(row[0], int)]
    columns = rows[0]
    df_main = pl.DataFrame(
        {col: [row[i] for row in main_rows] for i, col in enumerate(columns)}
    )

    if storage is not None:
        buf = BytesIO()
        if decoding_variables:
            df_dec = pl.DataFrame({"DecodingVariables": decoding_variables})
            workbook = xlsxwriter.Workbook(buf)
            df_main.write_excel(workbook, worksheet="Table")
            df_dec.write_excel(workbook, worksheet="DecodingVariables")
            workbook.close()
        else:
            df_main.write_excel(buf)
        storage.write_bytes(buf.getvalue(), output_path)
    else:
        if decoding_variables:
            df_dec = pl.DataFrame({"DecodingVariables": decoding_variables})
            workbook = xlsxwriter.Workbook(output_path)
            df_main.write_excel(workbook, worksheet="Table")
            df_dec.write_excel(workbook, worksheet="DecodingVariables")
            workbook.close()
        else:
            df_main.write_excel(output_path)

    return len(df_main)


@with_storage
def extract_excel_from_json(
    storage, json_file: str, excel_output_folder: str
) -> tuple[list[dict[str, Any]], int, int]:
    """
    Extracts tables from a JSON file and saves them as Excel files.

    Includes ID column and a column for comments (Opmerkingen) after Aantal posities.
    Also extracts and stores decoding variables information in a separate sheet.
    Sets specific data types for Excel columns: ID (int), Naam (str), Startpositie (int),
    Aantal posities (int), Opmerking (str).

    Args:
        json_file (str): Path to the JSON file.
        excel_output_folder (str): Folder to save the Excel files.

    Returns:
        tuple[list[dict[str, Any]], int, int]: Processing results for table reporting.

    Edge Cases:
        - Handles missing or corrupt JSON files gracefully.
        - Ensures output folder exists.

    Example:
        >>> extract_excel_from_json('Bestandsbeschrijving_1cyferho_2023_v1.1_DEMO.json', 'data/00-metadata')
    """
    os.makedirs(excel_output_folder, exist_ok=True)
    results: list[dict[str, Any]] = []

    try:
        data = storage.read_json(json_file)
    except json.JSONDecodeError as e:
        log_failed(
            logger,
            "json_load",
            e,
            file=json_file,
            show_message=True,
            detail=f"Error decoding JSON {json_file}",
        )
        return [], 0, 0
    except (
        Exception
    ) as e:  # catch-all: any storage backend error; the file yields no Excel files
        log_failed(
            logger,
            "json_load",
            e,
            file=json_file,
            show_message=True,
            detail=f"Error opening file {json_file}",
        )
        return [], 0, 0

    base_filename = data.get(
        "filename", os.path.splitext(os.path.basename(json_file))[0]
    )
    tables = data.get("tables", [])
    total_tables = len(tables)

    if total_tables == 0:
        _console.print("[yellow]Warning: No tables found in the JSON file.")
        return [], 0, 0

    files_created = 0

    try:
        for idx, table in enumerate(tables):
            table_number = table.get("table_number", idx + 1)
            table_title = table.get("table_title", f"Table_{table_number}")
            content_array = table.get("content", [])

            table_result: dict[str, Any] = {
                "table_number": table_number,
                "table_title": table_title,
                "status": "Processed",
                "rows": 0,
                "output_file": "",
                "notes": "",
            }

            if not content_array:
                table_result["status"] = "Skipped"
                table_result["notes"] = "Empty content"
                results.append(table_result)
                continue

            output_filename = (
                f"{base_filename}_{table_number}_{_sanitize_filename(table_title)}.xlsx"
            )
            output_path = os.path.join(excel_output_folder, output_filename)
            table_result["output_file"] = output_filename

            header = content_array[0]
            if START_POSITION_HEADER not in header or FIELD_WIDTH_HEADER not in header:
                table_result["status"] = "Skipped"
                table_result["notes"] = "Missing required headers"
                results.append(table_result)
                continue

            start_pos_index = header.find(START_POSITION_HEADER)
            aantal_pos_index = header.find(FIELD_WIDTH_HEADER)
            if start_pos_index == -1 or aantal_pos_index == -1:
                table_result["status"] = "Skipped"
                table_result["notes"] = "Could not locate positions for header columns"
                results.append(table_result)
                continue

            rows, valid_content_lines = _build_table_rows(
                content_array, start_pos_index, aantal_pos_index
            )

            if len(rows) <= 1:
                table_result["status"] = "Skipped"
                table_result["notes"] = "No data rows found"
                results.append(table_result)
                continue

            table_result["rows"] = len(rows) - 1

            decoding_variables = table.get("decoding_variables", [])
            if decoding_variables:
                table_result["decoding_variables"] = decoding_variables
                table_result["notes"] += (
                    f" Includes {len(decoding_variables)} decoding variable(s)."
                )

            try:
                df_row_count = _write_table_excel(
                    rows, decoding_variables, output_path, storage=storage
                )
                if df_row_count != valid_content_lines:
                    _console.print(
                        f"[yellow]Warning: Row count mismatch for table {table_title}."
                    )
                    _console.print(
                        f"[yellow]Expected {valid_content_lines} rows, "
                        f"got {df_row_count} rows in DataFrame."
                    )
                    table_result["notes"] += (
                        f" Row count mismatch: {valid_content_lines} valid content "
                        f"lines vs {df_row_count} DataFrame rows."
                    )
                files_created += 1
                results.append(table_result)
            except PermissionError:
                table_result["status"] = "Error"
                table_result["notes"] = (
                    "File may be open in another program (e.g. Excel)"
                )
                results.append(table_result)
            except Exception as e:  # catch-all: one table that cannot be written must not stop the others
                log_failed(
                    logger,
                    "excel_write",
                    e,
                    file=output_filename,
                    show_message=True,
                    detail=f"Error writing table {table_title}",
                )
                table_result["status"] = "Error"
                table_result["notes"] = f"Error: {e!s}"
                results.append(table_result)

    except Exception as e:  # catch-all: keep the tables written so far and report them
        log_unexpected(
            logger,
            "excel_extract",
            e,
            file=json_file,
            show_message=True,
            detail=f"Error during processing of {json_file}",
        )
        return results, files_created, total_tables

    return results, files_created, total_tables


def get_fwf_params(txt_file: str, table_index: int = 0) -> dict:
    """Extract field names and column specs from a DUO bestandsbeschrijving .txt file.

    Returns a dict that can be passed directly to ``pandas.read_fwf()`` as
    keyword arguments, so no manual parsing of the fixed-width metadata is
    needed::

        import pandas as pd
        from eencijferho import get_fwf_params

        params = get_fwf_params("Bestandsbeschrijving_1cyferho_2023_v1.1.txt")
        df = pd.read_fwf("1cyferho_2023.asc", encoding="latin-1", header=None, **params)

    The ``colspecs`` values follow the pandas convention: 0-based, half-open
    intervals ``[start, end)``.  ``Startpositie`` from DUO is 1-based, so
    ``start = Startpositie - 1`` and ``end = Startpositie - 1 + Aantal posities``.

    Args:
        txt_file: Path to the DUO bestandsbeschrijving ``.txt`` (or ``.asc``) file.
        table_index: Which table to use when the file contains multiple tables.
            Defaults to 0 (the first / main table).

    Returns:
        ``{"names": list[str], "colspecs": list[tuple[int, int]]}``

    Raises:
        ValueError: When the file cannot be parsed, no tables are found, or
            ``table_index`` is out of range.
        DescriptionEncodingError: (a ValueError) When the file contains U+FFFD
            replacement characters.

    Example::

        >>> params = get_fwf_params("Bestandsbeschrijving_1cyferho_2023_v1.1.txt")
        >>> params["names"][:3]
        ['Onderwijstype HO', 'BRIN-nummer', 'Opleidingscode (CROHO)']
        >>> params["colspecs"][:3]
        [(0, 3), (3, 7), (7, 12)]
    """
    text = _read_description(txt_file)
    if text is None:
        raise ValueError(f"Kan bestand niet lezen: {txt_file}")

    tables = _parse_tables(text.split("\n"))
    if not tables:
        raise ValueError(f"Geen tabellen gevonden in {txt_file}")
    if table_index >= len(tables):
        raise ValueError(
            f"table_index {table_index} buiten bereik — bestand heeft {len(tables)} tabel(len)"
        )

    table = tables[table_index]
    content = table.get("content", [])
    if not content:
        raise ValueError(f"Tabel {table_index} heeft geen inhoud in {txt_file}")

    header = content[0]
    if START_POSITION_HEADER not in header or FIELD_WIDTH_HEADER not in header:
        raise ValueError(
            f"Tabel {table_index} mist de verwachte kolomkoppen "
            f"'Startpositie' / 'Aantal posities' in {txt_file}"
        )

    start_pos_index = header.find(START_POSITION_HEADER)
    aantal_pos_index = header.find(FIELD_WIDTH_HEADER)

    names: list[str] = []
    colspecs: list[tuple[int, int]] = []

    for line in content[1:]:
        if not line.strip():
            continue
        parsed = _parse_data_line(line, start_pos_index, aantal_pos_index)
        if parsed is None:
            continue
        field_name, start_pos, aantal_pos, _comment = parsed
        # DUO positions are 1-based; pandas.read_fwf expects 0-based half-open [start, end)
        names.append(field_name)
        colspecs.append((start_pos - 1, start_pos - 1 + aantal_pos))

    if not names:
        raise ValueError(f"Geen velden gevonden in tabel {table_index} van {txt_file}")

    return {"names": names, "colspecs": colspecs}


def list_fwf_tables(txt_file: str) -> list[str]:
    """List the table names found in a DUO bestandsbeschrijving .txt file.

    Useful for discovering which tables are available before calling
    :func:`get_fwf_params` with a specific ``table_index``::

        >>> list_fwf_tables("Bestandsbeschrijving_1cyferho_2023_v1.1.txt")
        ['1CijferHO 2023']

    Args:
        txt_file: Path to the DUO bestandsbeschrijving ``.txt`` (or ``.asc``) file.

    Returns:
        List of table titles, in order.  Returns an empty list when the file
        cannot be read or contains no tables.

    Raises:
        DescriptionEncodingError: When the file contains U+FFFD replacement
            characters.
    """
    text = _read_description(txt_file)
    if text is None:
        return []
    tables = _parse_tables(text.split("\n"))
    return [t.get("table_title", f"untitled_table_{i}") for i, t in enumerate(tables)]


@with_storage
def process_json_folder(
    storage,
    json_input_folder: str = "data/00-metadata/json",
    excel_output_folder: str = "data/00-metadata",
) -> None:
    """
    Processes all JSON files in a folder, converting tables to Excel files.

    Args:
        json_input_folder (str, optional): Folder containing JSON files. Defaults to 'data/00-metadata/json'.
        excel_output_folder (str, optional): Output folder for Excel files. Defaults to 'data/00-metadata'.

    Returns:
        None

    Edge Cases:
        - Removes any existing Excel files in the output folder.
        - Handles missing or empty input folder gracefully.

    Example:
        >>> process_json_folder('data/00-metadata/json', 'data/00-metadata')
    """
    os.makedirs(excel_output_folder, exist_ok=True)

    for f in storage.list_files(f"{excel_output_folder}/*.xlsx"):
        storage.delete(f)

    log_folder = os.path.join(excel_output_folder, "logs")

    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    timestamped_log_file = os.path.join(
        log_folder, f"xlsx_processing_log_{timestamp}.json"
    )
    latest_log_file = os.path.join(log_folder, "(2)_xlsx_processing_log_latest.json")

    log_data = {
        "timestamp": timestamp,
        "input_folder": json_input_folder,
        "output_folder": excel_output_folder,
        "status": "started",
        "processed_files": [],
        "total_files_processed": 0,
        "total_files_extracted": 0,
        "row_count_mismatches": 0,
    }

    # Find all JSON files in the folder, but ignore the generated variable metadata
    json_files = [
        f
        for f in storage.list_files(f"{json_input_folder}/**/*.json")
        if not f.endswith("variable_metadata.json")
    ]

    total_json_files = len(json_files)
    if total_json_files == 0:
        log_data["status"] = "completed"
        log_data["message"] = "No JSON files found"
        storage.write_json(log_data, timestamped_log_file)
        storage.write_json(log_data, latest_log_file)
        return

    total_excel_files = 0
    processed_json_files = 0
    total_row_mismatches = 0

    for json_file in json_files:
        file_name = os.path.basename(json_file)

        file_log = {"file": file_name, "status": "processing", "tables": []}

        table_results, files_created, tables_found = extract_excel_from_json(
            json_file, excel_output_folder
        )

        file_has_mismatch = False
        for table_result in table_results:
            if "Row count mismatch" in table_result.get("notes", ""):
                file_has_mismatch = True
                total_row_mismatches += 1

            file_log["tables"].append(table_result)

        file_log["status"] = "success" if files_created > 0 else "no_tables_extracted"
        file_log["tables_found"] = tables_found
        file_log["files_created"] = files_created
        file_log["has_row_mismatch"] = file_has_mismatch

        log_data["processed_files"].append(file_log)

        total_excel_files += files_created
        if files_created > 0:
            processed_json_files += 1

    log_data["status"] = "completed"
    log_data["total_files_processed"] = total_json_files
    log_data["total_files_extracted"] = processed_json_files
    log_data["row_count_mismatches"] = total_row_mismatches

    storage.write_json(log_data, timestamped_log_file)
    storage.write_json(log_data, latest_log_file)

    _console.print(f"[green]Processed {total_json_files} JSON files")
    _console.print(
        f"[green]Created {total_excel_files} Excel files from {processed_json_files} JSON files"
    )

    if total_row_mismatches > 0:
        _console.print(
            f"[yellow]Warning: {total_row_mismatches} tables had row count mismatches. Check logs for details."
        )
    else:
        _console.print("[green]All tables passed row count verification")

    _console.print(
        f"[blue]Log saved to: {os.path.basename(latest_log_file)} and {os.path.basename(timestamped_log_file)} in {log_folder}"
    )

    return
