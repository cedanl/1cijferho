# -----------------------------------------------------------------------------
# Organization: CEDA
# Original Author: Ash Sewnandan
# Contributors: -
# License: MIT
# -----------------------------------------------------------------------------
"""
CLI entrypoint for the eencijferho package.

All commands require --input (source data directory) and --output (destination
directory).  Metadata (JSON, Excel files, logs) is always written to a
``metadata/`` subdirectory inside --output, so the full directory layout after
a complete pipeline run looks like:

    <output>/
        metadata/
            json/     ← extracted JSON from .txt files
            logs/     ← processing logs
            *.xlsx    ← Excel bestandsbeschrijvingen
        *.csv / *.parquet  ← converted data files

Usage:
    eencijferho extract          --input data/01-input  --output data/02-output
    eencijferho validate         --input data/01-input  --output data/02-output
    eencijferho convert          --input data/01-input  --output data/02-output
    eencijferho pipeline         --input data/01-input  --output data/02-output
    eencijferho validate-output  --input data/01-input  --output data/02-output

Every command writes a run log, ``<output>/metadata/logs/(8)_run_log_latest.log``
(local disk only), with what was skipped, what failed and what was unexpected.
``--debug`` adds full tracebacks to the console and to that log.
"""

import argparse
import datetime
import logging
import os
import sys

import polars as pl
from rich.console import Console
from rich.markup import escape
from rich.panel import Panel

from eencijferho.config import validate_safe_path as _check_safe_path


def _validate_safe_path(path: str, base_dir: str = ".") -> None:
    """Validate that path is within base_dir to prevent path traversal."""
    try:
        _check_safe_path(path, base_dir)
    except ValueError as e:
        _console.print(f"[red]Error: {e}[/red]")
        sys.exit(1)


import eencijferho.utils.dec_validation as dv
import eencijferho.utils.value_validation as vv
from eencijferho.config import DECODED_SUFFIX, ENRICHED_SUFFIX, OutputConfig
from eencijferho.core.converter import MatchLogNotCompletedError
from eencijferho.core.decode_report import DecodeReport
from eencijferho.core.extractor import (
    process_json_folder,
    process_txt_folder,
    write_variable_metadata,
)
from eencijferho.core.pipeline import _is_main_csv_file, run_turbo_convert_pipeline
from eencijferho.io import get_backend
from eencijferho.io.backends.disk import DiskBackend
from eencijferho.io.decorators import with_storage
from eencijferho.io.text_encoding import DescriptionEncodingError
from eencijferho.presets import PRESET_CONFIGS
from eencijferho.utils import run_log
from eencijferho.utils.converter_headers import (
    normalize_name,
    normalize_polars_columns,
)
from eencijferho.utils.converter_match import LayoutMatchError, match_files
from eencijferho.utils.extractor_validation import validate_metadata_folder

_console = Console()
_logger = logging.getLogger(__name__)


def _resolve_dirs(output_dir: str) -> tuple[str, str, str]:
    """Return (metadata_dir, json_dir, logs_dir) derived from output_dir."""
    metadata_dir = os.path.join(output_dir, "metadata")
    json_dir = os.path.join(metadata_dir, "json")
    logs_dir = os.path.join(metadata_dir, "logs")
    return metadata_dir, json_dir, logs_dir


def _disk_output_dir(output_dir: str) -> str | None:
    """The output folder as the local disk backend resolves it, else None."""
    backend = get_backend()
    if not isinstance(backend, DiskBackend):
        return None
    # os.path.join keeps an absolute output_dir as it is.
    return os.path.normpath(os.path.join(str(backend.base_path), output_dir))


def _run_log_dir(output_dir: str) -> str | None:
    """Folder for the run log: ``<output>/metadata/logs`` on local disk, else None.

    A non-local storage backend has no local file to append to; the run then
    logs to the console only.
    """
    disk_output_dir = _disk_output_dir(output_dir)
    if disk_output_dir is None:
        return None
    _, _, logs_dir = _resolve_dirs(disk_output_dir)
    return logs_dir


def _setup_run_log(args: argparse.Namespace) -> None:
    """Attach the run log handlers for this command (after the path checks)."""
    _validate_safe_path(args.input)
    _validate_safe_path(args.output)
    debug = getattr(args, "debug", False)
    try:
        path = run_log.setup_logging(
            _run_log_dir(args.output),
            debug=debug,
            allowed_root=_disk_output_dir(args.output) or ".",
        )
    except ValueError as e:
        _console.print(f"[red]Error: {escape(str(e))}[/red]")
        sys.exit(1)
    _logger.info("eencijferho %s gestart (debug=%s)", args.command, debug)
    if path is not None:
        print(f"[eencijferho] Run log: {path}")


def cmd_extract(args: argparse.Namespace) -> None:
    """Extract metadata from input files into <output>/metadata/."""
    _validate_safe_path(args.input)
    _validate_safe_path(args.output)
    metadata_dir, json_dir, _ = _resolve_dirs(args.output)
    print(f"[eencijferho] Extracting metadata from: {args.input}")
    print(f"[eencijferho] Writing metadata to:      {metadata_dir}")
    process_txt_folder(args.input, json_output_folder=json_dir)
    write_variable_metadata(input_dir=args.input, json_folder=json_dir)
    process_json_folder(json_input_folder=json_dir, excel_output_folder=metadata_dir)
    print("[eencijferho] Extraction complete.")


def _fail(message: str) -> None:
    """Stop the run: one line on stderr and exit code 1, no traceback."""
    print(f"[eencijferho] Fout: {message}", file=sys.stderr)
    sys.exit(1)


@with_storage
def _require_description_files(storage, input_dir: str) -> None:
    """Exit 1 with one line when the input folder has no Bestandsbeschrijving*.txt.

    Uses the same rule as ``process_txt_folder``: a ``.txt`` file in the folder
    itself whose name contains ``Bestandsbeschrijving``.
    """
    found = [
        f
        for f in storage.list_files(f"{input_dir}/*")
        if os.path.basename(f).endswith(".txt")
        and "Bestandsbeschrijving" in os.path.basename(f)
    ]
    if not found:
        _fail(
            f"geen Bestandsbeschrijving*.txt gevonden in de invoermap '{input_dir}'. "
            "Zet de bestandsbeschrijving van DUO naast de databestanden en probeer opnieuw."
        )


@with_storage
def _require_validation_log(storage, validation_log: str) -> None:
    """Exit 1 with one line when ``validate`` has no validation log to work from."""
    if not storage.exists(validation_log):
        _fail(
            f"geen validatielog gevonden ({validation_log}). "
            "Draai eerst 'eencijferho extract' of 'eencijferho pipeline' "
            "met dezelfde --output."
        )


def _match_files_or_exit(args: argparse.Namespace, validation_log: str) -> None:
    """Match input files to layouts; exit 1 with the reason on stderr on a layout error."""
    _require_validation_log(validation_log)
    try:
        match_files(
            args.input,
            log_path=validation_log,
            layout_year=getattr(args, "layout_year", None),
        )
    except LayoutMatchError as e:
        print(f"[eencijferho] Fout: {e}", file=sys.stderr)
        sys.exit(1)


def cmd_validate(args: argparse.Namespace) -> None:
    """Validate extracted metadata and match input files."""
    _validate_safe_path(args.input)
    _validate_safe_path(args.output)
    metadata_dir, _, logs_dir = _resolve_dirs(args.output)
    validation_log = os.path.join(logs_dir, "(3)_xlsx_validation_log_latest.json")
    print(f"[eencijferho] Validating metadata in: {metadata_dir}")
    validate_metadata_folder(metadata_folder=metadata_dir)
    _match_files_or_exit(args, validation_log)
    print("[eencijferho] Validation complete.")


@with_storage
def cmd_validate_output(storage, args: argparse.Namespace) -> None:
    """Validate converted output files: column values and DEC decoder files."""
    _validate_safe_path(args.input)
    _validate_safe_path(args.output)
    metadata_dir, json_dir, logs_dir = _resolve_dirs(args.output)

    print(f"[eencijferho] Validating output files in: {args.output}")

    # --- 1. Value validation (variable_metadata.json) ---
    variable_metadata_path = os.path.join(json_dir, "variable_metadata.json")
    if not storage.exists(variable_metadata_path):
        print(
            "[eencijferho] variable_metadata.json niet gevonden, kolomwaarden validatie overgeslagen."
        )
    else:
        val_summary = vv.validate_column_values_folder(
            args.output, variable_metadata_path
        )
        failed_cols = [
            (fname, col["column"], col["invalid_values"])
            for fname, res in val_summary.items()
            for col in res["results"].get("column_results", [])
            if col["status"] == "failed"
        ]
        val_log = {
            "timestamp": datetime.datetime.now().strftime("%Y%m%d_%H%M%S"),
            "status": "completed",
            "total_files_checked": len(val_summary),
            "total_failed_columns": len(failed_cols),
            "details": {
                fname: res["results"]
                for fname, res in val_summary.items()
                if res["results"].get("columns_checked", 0) > 0
            },
        }
        val_log_path = os.path.join(logs_dir, "(5b)_value_validation_log_latest.json")
        storage.write_json(val_log, val_log_path)
        print(f"[eencijferho] Kolomwaarden validatie log opgeslagen: {val_log_path}")

        val_failures = vv.read_value_validation_log(val_log_path)
        if not val_failures:
            _console.print("[green]Kolomwaarden validatie: alle kolommen OK[/green]")
        else:
            lines = ["[bold]Kolomwaarden: ongeldige waarden gevonden:[/bold]"]
            for f in val_failures:
                vals = ", ".join(str(v) for v in f["invalid_values"][:5])
                if len(f["invalid_values"]) > 5:
                    vals += f" ... (+{len(f['invalid_values']) - 5} meer)"
                lines.append(
                    f"  • [bold]{f['file']}[/bold] → kolom [yellow]{f['column']}[/yellow]: {vals}"
                )
            _console.print(
                Panel(
                    "\n".join(lines),
                    title="⚠️  Kolomwaarden validatie",
                    border_style="yellow",
                )
            )

    # --- 2. DEC validation (Bestandsbeschrijving_Dec-bestanden) ---
    dec_txt_candidates = [
        f for f in storage.list_files(f"{args.input}/Bestandsbeschrijving_Dec*.txt")
    ]

    if not dec_txt_candidates:
        print(
            "[eencijferho] Geen Bestandsbeschrijving_Dec*.txt gevonden, DEC validatie overgeslagen."
        )
    else:
        dec_txt_path = dec_txt_candidates[0]
        dec_summary = dv.validate_with_dec_files_folder(args.output, dec_txt_path)
        dec_failed = [
            (fname, col["column"], col["dec_file"], col["invalid_values"])
            for fname, res in dec_summary.items()
            for col in res["results"].get("column_results", [])
            if col["status"] == "failed"
        ]
        dec_log = {
            "timestamp": datetime.datetime.now().strftime("%Y%m%d_%H%M%S"),
            "status": "completed",
            "total_files_checked": len(dec_summary),
            "total_failed_columns": len(dec_failed),
            "details": {
                fname: res["results"]
                for fname, res in dec_summary.items()
                if res["results"].get("columns_checked", 0) > 0
            },
        }
        dec_log_path = os.path.join(logs_dir, "(5c)_dec_validation_log_latest.json")
        storage.write_json(dec_log, dec_log_path)
        print(f"[eencijferho] DEC validatie log opgeslagen: {dec_log_path}")

        dec_failures = dv.read_dec_validation_log(dec_log_path)
        if not dec_failures:
            _console.print("[green]DEC validatie: alle kolommen OK[/green]")
        else:
            lines = ["[bold]DEC: ongeldige waarden gevonden:[/bold]"]
            for f in dec_failures:
                vals = ", ".join(str(v) for v in f["invalid_values"][:5])
                if len(f["invalid_values"]) > 5:
                    vals += f" ... (+{len(f['invalid_values']) - 5} meer)"
                lines.append(
                    f"  • [bold]{f['file']}[/bold] → kolom [yellow]{f['column']}[/yellow]"
                    f" (via {f['dec_file']}): {vals}"
                )
            _console.print(
                Panel("\n".join(lines), title="⚠️  DEC validatie", border_style="yellow")
            )


def _match_source_casing(
    source_df: pl.DataFrame, result_df: pl.DataFrame
) -> pl.DataFrame:
    """Name the decoder's result the way the pipeline would have.

    The decoder adds columns as ``{var}__{col}``. The pipeline's snake_case
    step (``convert_csv_headers_to_snake_case``) collapses those to
    ``{var}_{col}``. When the source file already carries snake_case headers
    (output of a default ``pipeline`` run), apply that same renaming, so a
    second run over pipeline output gives the same header row. Source files
    with original headers (``--skip-snake-case``) keep the decoder's names.
    A rename that would produce duplicate names raises, as in the pipeline.
    """
    if all(normalize_name(c) == c for c in source_df.columns):
        return normalize_polars_columns(result_df)
    return result_df


@with_storage
def cmd_decode(storage, args: argparse.Namespace) -> None:
    _validate_safe_path(args.input)
    _validate_safe_path(args.output)
    """Decode CSV files using Dec_* lookup tables (Dec-only, no label substitution)."""
    from eencijferho.core.decoder import (
        decode_fields_dec_only,
        find_vakken_metadata_json,
        load_dec_tables_from_metadata,
    )

    _, json_dir, _ = _resolve_dirs(args.output)
    dec_json_matches = storage.list_files(
        f"{json_dir}/Bestandsbeschrijving_Dec-bestanden*.json"
    )
    if not dec_json_matches:
        print(
            "[eencijferho] Geen Bestandsbeschrijving_Dec-bestanden JSON gevonden. Eerst 'extract' uitvoeren."
        )
        return

    dec_metadata_json = dec_json_matches[0]
    vakken_metadata_json = find_vakken_metadata_json(json_dir)
    dec_tables = load_dec_tables_from_metadata(
        dec_metadata_json,
        args.output,
        vakken_metadata_json=vakken_metadata_json,
    )

    count = 0
    for filepath in storage.list_files(f"{args.output}/*.csv"):
        fname = os.path.basename(filepath)
        # Same rule as the pipeline: never decode a _decoded or _enriched file.
        if not _is_main_csv_file(fname):
            continue
        df = storage.read_dataframe(filepath, format="csv", infer_schema_length=0)
        decoded_df = decode_fields_dec_only(
            df,
            dec_metadata_json,
            dec_tables,
            vakken_metadata_json=vakken_metadata_json,
        )
        decoded_df = _match_source_casing(df, decoded_df)
        out_path = filepath.replace(".csv", DECODED_SUFFIX)
        storage.write_text(decoded_df.write_csv(separator=";"), out_path)
        print(f"[eencijferho] Gedecodeerd: {fname} → {os.path.basename(out_path)}")
        count += 1
    print(f"[eencijferho] {count} bestand(en) gedecodeerd.")


@with_storage
def cmd_enrich(storage, args: argparse.Namespace) -> None:
    _validate_safe_path(args.input)
    _validate_safe_path(args.output)
    """Apply variable_metadata label substitution to decoded CSV files.

    Skips decode_fields entirely when no variable_metadata mappings apply to
    the columns of a given file (avoids unnecessary computation on large files).
    """
    from eencijferho.core.decoder import (
        decode_fields,
        find_vakken_metadata_json,
        load_dec_tables_from_metadata,
        load_variable_mappings,
    )
    from eencijferho.utils.converter_headers import clean_header_name, normalize_name

    _, json_dir, _ = _resolve_dirs(args.output)
    dec_json_matches = storage.list_files(
        f"{json_dir}/Bestandsbeschrijving_Dec-bestanden*.json"
    )
    if not dec_json_matches:
        print(
            "[eencijferho] Geen Bestandsbeschrijving_Dec-bestanden JSON gevonden. Eerst 'extract' uitvoeren."
        )
        return

    dec_metadata_json = dec_json_matches[0]
    vakken_metadata_json = find_vakken_metadata_json(json_dir)
    dec_tables = load_dec_tables_from_metadata(
        dec_metadata_json,
        args.output,
        vakken_metadata_json=vakken_metadata_json,
    )
    variable_metadata_json = os.path.join(json_dir, "variable_metadata.json")
    var_maps = load_variable_mappings(variable_metadata_json)

    written = skipped = 0
    for filepath in storage.list_files(f"{args.output}/*{DECODED_SUFFIX}"):
        fname = os.path.basename(filepath)
        base = filepath.replace(DECODED_SUFFIX, ".csv")
        # Only X_decoded.csv of a main file X.csv (not e.g. X_enriched_decoded.csv).
        if not _is_main_csv_file(os.path.basename(base)) or not storage.exists(base):
            continue
        main_df = storage.read_dataframe(base, format="csv", infer_schema_length=0)
        normalized_cols = {
            normalize_name(clean_header_name(c)) for c in main_df.columns
        }
        if not (var_maps and normalized_cols & set(var_maps.keys())):
            print(f"[eencijferho] Overgeslagen (geen mappings): {fname}")
            skipped += 1
            continue
        decoded_df = storage.read_dataframe(
            filepath, format="csv", infer_schema_length=0
        )
        enriched_df = decode_fields(
            main_df,
            dec_metadata_json,
            dec_tables,
            variable_metadata_path=variable_metadata_json,
            vakken_metadata_json=vakken_metadata_json,
        )
        # The decoded file on disk is the reference form of the names.
        enriched_df = _match_source_casing(main_df, enriched_df)
        if enriched_df.equals(decoded_df):
            print(f"[eencijferho] Overgeslagen (identiek aan decoded): {fname}")
            skipped += 1
            continue
        out_path = filepath.replace(DECODED_SUFFIX, ENRICHED_SUFFIX)
        storage.write_text(enriched_df.write_csv(separator=";"), out_path)
        print(f"[eencijferho] Verrijkt: {fname} → {os.path.basename(out_path)}")
        written += 1
    print(f"[eencijferho] {written} verrijkt, {skipped} overgeslagen.")


def _build_output_config(args: argparse.Namespace) -> OutputConfig:
    """Build an OutputConfig from CLI flags, with optional preset override."""
    preset_name = getattr(args, "preset", None)
    if preset_name:
        cfg = PRESET_CONFIGS.get(preset_name)
        if cfg is None:
            available = [
                k for k, v in PRESET_CONFIGS.items() if v["available"] and k != "custom"
            ]
            raise SystemExit(
                f"Onbekende preset '{preset_name}'. Beschikbaar: {', '.join(available)}"
            )
        if not cfg["available"]:
            raise SystemExit(f"Preset '{preset_name}' is nog niet beschikbaar.")
        s = cfg["settings"]
        variants = []
        if s["opt_decoded"]:
            variants.append("decoded")
            if s["opt_enriched"]:
                variants.append("enriched")
        return OutputConfig(
            variants=variants,
            formats=["parquet"] if s["opt_parquet"] else [],
            column_casing="snake_case" if s["opt_snake_case"] else "none",
            convert_ev=s["opt_convert_ev"],
            convert_vakhavw=s["opt_convert_vakhavw"],
            decode_columns=s["decode_columns"],
            enrich_variables=s["enrich_variables"],
            bsn_mapping_file=args.bsn_mapping_file,
        )

    variants = []
    if not args.skip_decode:
        variants.append("decoded")
        if not args.skip_enrich:
            variants.append("enriched")
    formats = [] if args.skip_parquet else ["parquet"]
    return OutputConfig(
        variants=variants,
        formats=formats,
        column_casing="none" if args.skip_snake_case else "snake_case",
        convert_ev=not args.skip_ev,
        convert_vakhavw=not args.skip_vakhavw,
        decode_columns=args.decode_columns or None,
        enrich_variables=args.enrich_variables or None,
        bsn_mapping_file=getattr(args, "bsn_mapping_file", None),
    )


def _enforce_strict(args: argparse.Namespace, report: DecodeReport) -> None:
    """With --strict, exit 1 when the decode log holds findings.

    Runs after the pipeline, so the log and the output files exist.
    """
    if not getattr(args, "strict", False):
        return
    violations = report.summary()["strict_violations"]
    if not violations:
        print("[eencijferho] --strict: geen bevindingen in het decodeerlog.")
        return
    print(
        f"[eencijferho] --strict: run afgekeurd: {'; '.join(violations)}. "
        f"Zie {report.log_path or '(7)_decoding_log_latest.json'}",
        file=sys.stderr,
    )
    sys.exit(1)


def cmd_convert(args: argparse.Namespace) -> None:
    _validate_safe_path(args.input)
    _validate_safe_path(args.output)
    """Run the full turbo convert pipeline."""
    metadata_dir, _, _ = _resolve_dirs(args.output)
    print(f"[eencijferho] Running turbo convert pipeline: {args.input} → {args.output}")
    report = DecodeReport()
    try:
        log, output_files = run_turbo_convert_pipeline(
            input_dir=args.input,
            output_dir=args.output,
            metadata_dir=metadata_dir,
            output_config=_build_output_config(args),
            decode_report=report,
        )
    except MatchLogNotCompletedError as e:
        print(f"[eencijferho] Fout: {e}", file=sys.stderr)
        sys.exit(1)
    print(log)
    print(f"[eencijferho] Output files: {len(output_files)}")
    for f in output_files:
        print(f"  - {f['name']} ({f['size_formatted']})")

    if getattr(args, "fail_on_empty_output", False) and len(output_files) == 0:
        sys.exit(1)
    _enforce_strict(args, report)


def cmd_pipeline(args: argparse.Namespace) -> None:
    _validate_safe_path(args.input)
    _validate_safe_path(args.output)
    """Run the complete end-to-end pipeline (extract → validate → convert)."""
    metadata_dir, json_dir, logs_dir = _resolve_dirs(args.output)
    validation_log = os.path.join(logs_dir, "(3)_xlsx_validation_log_latest.json")

    _require_description_files(args.input)

    print(f"[eencijferho] Running full pipeline: {args.input} → {args.output}")
    print(f"[eencijferho] Metadata dir: {metadata_dir}")

    # Step 1: Extract
    print("[eencijferho] Step 1/3: Extracting metadata...")
    process_txt_folder(args.input, json_output_folder=json_dir)
    write_variable_metadata(input_dir=args.input, json_folder=json_dir)
    process_json_folder(json_input_folder=json_dir, excel_output_folder=metadata_dir)

    # Step 2: Validate
    print("[eencijferho] Step 2/3: Validating metadata...")
    validate_metadata_folder(metadata_folder=metadata_dir)
    _match_files_or_exit(args, validation_log)

    # Step 3: Convert
    print("[eencijferho] Step 3/3: Converting files...")
    report = DecodeReport()
    log, output_files = run_turbo_convert_pipeline(
        input_dir=args.input,
        output_dir=args.output,
        metadata_dir=metadata_dir,
        output_config=_build_output_config(args),
        decode_report=report,
    )
    print(log)
    print(f"[eencijferho] Pipeline complete. Output files: {len(output_files)}")

    if getattr(args, "fail_on_empty_output", False) and len(output_files) == 0:
        sys.exit(1)
    _enforce_strict(args, report)


def main() -> None:
    """Main CLI entrypoint."""
    reconfigure = getattr(sys.stdout, "reconfigure", None)
    if callable(reconfigure):
        reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(
        prog="eencijferho",
        description="eencijferho - 1CijferHO backend processing toolkit",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    _common = argparse.ArgumentParser(add_help=False)
    _common.add_argument("--input", required=True, help="Path to input directory")
    _common.add_argument("--output", required=True, help="Path to output directory")
    _common.add_argument(
        "--debug",
        action="store_true",
        help="Toon de volledige traceback van afgevangen fouten (console en "
        "metadata/logs/(8)_run_log_latest.log). Standaard: één leesbare regel per probleem.",
    )

    _output_opts = argparse.ArgumentParser(add_help=False)
    _output_opts.add_argument(
        "--skip-decode",
        action="store_true",
        help="Do not create _decoded CSV variants",
    )
    _output_opts.add_argument(
        "--skip-enrich",
        action="store_true",
        help="Do not create _enriched CSV variants",
    )
    _output_opts.add_argument(
        "--skip-parquet",
        action="store_true",
        help="Do not compress output to Parquet",
    )
    _output_opts.add_argument(
        "--skip-snake-case",
        action="store_true",
        help="Keep original column names (do not convert to snake_case)",
    )
    _output_opts.add_argument(
        "--skip-ev",
        action="store_true",
        help="Do not convert EV main data files",
    )
    _output_opts.add_argument(
        "--skip-vakhavw",
        action="store_true",
        help="Do not convert VAKHAVW main data files",
    )
    _output_opts.add_argument(
        "--decode-columns",
        nargs="*",
        metavar="KOLOM",
        default=None,
        help="Alleen deze kolommen decoderen via Dec_*-opzoekbestanden (standaard: alle). "
        "Gebruik get_available_decode_columns() om geldige namen te achterhalen.",
    )
    _output_opts.add_argument(
        "--enrich-variables",
        nargs="*",
        metavar="VARIABELE",
        default=None,
        help="Alleen deze variabelen verrijken via variable_metadata (standaard: alle). "
        "Gebruik get_available_enrich_variables() om geldige namen te achterhalen.",
    )
    _output_opts.add_argument(
        "--bsn-mapping-file",
        metavar="PAD",
        default=None,
        help=(
            "Koppelbestand (CSV of Parquet) met burgerservicenummer → studentnummer. "
            "Verwacht kolommen 'burgerservicenummer' en 'studentnummer' (standaard). "
            "Voor afwijkende kolomnamen: gebruik de Python API (OutputConfig)."
        ),
    )
    available_presets = [
        k for k, v in PRESET_CONFIGS.items() if v["available"] and k != "custom"
    ]
    _output_opts.add_argument(
        "--preset",
        metavar="NAAM",
        default=None,
        choices=available_presets,
        help=f"Laad een vooraf gedefinieerde configuratie. Overschrijft alle andere uitvoeropties. "
        f"Beschikbaar: {', '.join(available_presets)}.",
    )
    _output_opts.add_argument(
        "--fail-on-empty-output",
        action="store_true",
        help="Exit met code 1 als geen outputs worden geleverd (standaard: exit 0)",
    )
    _output_opts.add_argument(
        "--strict",
        action="store_true",
        help="Exit met code 1 als het decodeerlog (metadata/logs/(7)_decoding_log_latest.json) "
        "niet-geladen Dec-tabellen of niet-gematchte Dec-codes bevat. Log en "
        "outputbestanden worden eerst geschreven (standaard: exit 0)",
    )

    _layout_opts = argparse.ArgumentParser(add_help=False)
    _layout_opts.add_argument(
        "--layout-year",
        type=int,
        metavar="JJJJ",
        default=None,
        help="Gebruik voor EV- en VAKHAVW-bestanden de bestandsbeschrijving van dit jaar, "
        "ongeacht het jaar in de bestandsnaam (standaard: jaar uit de bestandsnaam).",
    )

    subparsers.add_parser(
        "extract",
        parents=[_common],
        help="Extract metadata from input files (writes to <output>/metadata/)",
    )
    subparsers.add_parser(
        "validate",
        parents=[_common, _layout_opts],
        help="Validate extracted metadata and match input files",
    )
    subparsers.add_parser(
        "decode",
        parents=[_common],
        help="Decode output CSV files using Dec_* lookup tables (run after convert)",
    )
    subparsers.add_parser(
        "enrich",
        parents=[_common],
        help="Apply variable_metadata labels to decoded files; skips if identical to _decoded",
    )
    subparsers.add_parser(
        "convert",
        parents=[_common, _output_opts],
        help="Run turbo convert pipeline (requires prior extract+validate)",
    )
    subparsers.add_parser(
        "pipeline",
        parents=[_common, _output_opts, _layout_opts],
        help="Run complete end-to-end pipeline (extract → validate → convert)",
    )
    subparsers.add_parser(
        "validate-output",
        parents=[_common],
        help="Validate converted output: column values + DEC decoder files (run after pipeline)",
    )

    args = parser.parse_args()

    dispatch = {
        "extract": cmd_extract,
        "validate": cmd_validate,
        "decode": cmd_decode,
        "enrich": cmd_enrich,
        "convert": cmd_convert,
        "pipeline": cmd_pipeline,
        "validate-output": cmd_validate_output,
    }
    _setup_run_log(args)
    try:
        dispatch[args.command](args)
    except DescriptionEncodingError as e:
        # A broken file description must stop the run with a clear message,
        # not a traceback (the message says how to repair the file).
        _console.print(f"[red]Fout: {escape(str(e))}[/red]", soft_wrap=True)
        sys.exit(1)
    finally:
        run_log.teardown_logging()


if __name__ == "__main__":
    main()
