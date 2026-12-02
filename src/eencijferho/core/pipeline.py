"""
Modular pipeline orchestrator: conversion → decoding → validation → BSN translation (opt.) → header normalization → compression.
"""

import logging
import os
from collections.abc import Callable
from typing import Any

import polars as pl

import eencijferho.utils.compressor as co
import eencijferho.utils.converter_headers as ch
import eencijferho.utils.converter_validation as cv
import eencijferho.utils.translator as tr
from eencijferho.config import DECODED_SUFFIX, ENRICHED_SUFFIX, OutputConfig
from eencijferho.core import converter, decoder
from eencijferho.core.decode_report import DecodeReport
from eencijferho.io.decorators import with_storage
from eencijferho.utils.run_log import log_failed

logger = logging.getLogger(__name__)


def _is_main_csv_file(filename: str) -> bool:
    """Check if filename is a main CSV file (not already decoded/enriched)."""
    is_main_type = filename.startswith("EV") or filename.startswith("VAKHAVW")
    is_csv = filename.endswith(".csv")
    not_processed = not (
        filename.endswith(DECODED_SUFFIX) or filename.endswith(ENRICHED_SUFFIX)
    )
    return is_main_type and is_csv and not_processed


def _process_enriched_file(
    storage,
    main_df: pl.DataFrame,
    filepath: str,
    filename: str,
    log: str,
    dec_metadata_json: str,
    dec_tables: dict,
    variable_metadata_json: str,
    var_maps: dict,
    output_config: OutputConfig,
    dec_only_df: pl.DataFrame | None,
    vakken_metadata_json: str | None = None,
    report: DecodeReport | None = None,
) -> str:
    """Process and write enriched file; return updated log."""
    normalized_cols = {
        ch.normalize_name(ch.clean_header_name(c)) for c in main_df.columns
    }

    if not (var_maps and normalized_cols & set(var_maps.keys())):
        log += f"[pipeline] {filename}: geen variable_metadata mappings, _enriched overgeslagen.\n"
        if report is not None:
            report.set_file_status(enriched="skipped_no_mappings")
        return log

    enriched_df = decoder.decode_fields(
        main_df,
        dec_metadata_json,
        dec_tables,
        variable_metadata_path=variable_metadata_json,
        decode_columns=output_config.decode_columns,
        enrich_variables=output_config.enrich_variables,
        vakken_metadata_json=vakken_metadata_json,
        report=report,
    )

    if dec_only_df is None or not enriched_df.equals(dec_only_df):
        enriched_file = filepath.replace(".csv", ENRICHED_SUFFIX)
        storage.write_text(enriched_df.write_csv(separator=";"), enriched_file)
        status = "written"
    else:
        log += (
            f"[pipeline] {filename}: _enriched identiek aan _decoded, overgeslagen.\n"
        )
        status = "skipped_identical_to_decoded"
    if report is not None:
        report.set_file_status(enriched=status)

    return log


def _collect_output_files(storage, output_dir: str) -> list[dict[str, Any]]:
    """Collect and format output file information."""
    output_files = []
    all_output = storage.list_files(f"{output_dir}/*")

    for filepath in all_output:
        filename = os.path.basename(filepath)
        try:
            size = len(storage.read_bytes(filepath))
        except (
            Exception
        ) as e:  # catch-all: any storage backend error; the file is listed with size 0
            log_failed(
                logger,
                "output_size",
                e,
                file=filename,
                detail=f"[pipeline] Grootte van {filename} niet te bepalen, 0 KB getoond",
            )
            size = 0

        output_files.append(
            {
                "name": filename,
                "size": size,
                "size_formatted": f"{size / 1024:.1f} KB",
            }
        )

    return output_files


def _notify_status(status_callback: Callable[[str], None] | None, message: str) -> None:
    """Send a status message when a callback is set."""
    if status_callback:
        status_callback(message)


def _notify_progress(
    progress_callback: Callable[[int], None] | None, percent: int
) -> None:
    """Report progress when a callback is set."""
    if progress_callback:
        progress_callback(percent)


def _find_dec_metadata_json(storage, metadata_dir: str) -> str | None:
    """Return the first Bestandsbeschrijving_Dec-bestanden JSON in *metadata_dir*, if any."""
    json_dir = os.path.join(metadata_dir, "json")
    matches = storage.list_files(f"{json_dir}/Bestandsbeschrijving_Dec-bestanden*.json")
    return matches[0] if matches else None


def _convert_step(
    input_dir: str,
    metadata_dir: str,
    output_dir: str,
    logs_dir: str,
    output_config: OutputConfig,
) -> str:
    """Step 1: convert the fixed-width files and the Dec files; return the log lines."""
    log = "[pipeline] Bestanden omzetten...\n"
    match_log_file = os.path.join(logs_dir, "(4)_file_matching_log_latest.json")
    skip_prefixes = []
    if not output_config.convert_ev:
        skip_prefixes.append("EV")
        log += "[pipeline] EV-omzetting overgeslagen.\n"
    if not output_config.convert_vakhavw:
        skip_prefixes.append("VAKHAVW")
        log += "[pipeline] VAKHAVW-omzetting overgeslagen.\n"
    summary = converter.run_conversions_from_matches(
        input_dir,
        metadata_folder=metadata_dir,
        match_log_file=match_log_file,
        output_folder=output_dir,
        skip_prefixes=skip_prefixes or None,
    )
    # A match log with layout errors must stop the run, not yield output without EV files.
    if (
        isinstance(summary, dict)
        and summary.get("match_log_status", "completed") != "completed"
    ):
        raise converter.MatchLogNotCompletedError(summary["reason"])
    for item in (
        summary.get("unsupported_files", []) if isinstance(summary, dict) else []
    ):
        log += f"[pipeline] {item['input_file']}: {item['reason']}\n"
    converter.convert_dec_files(
        input_dir, metadata_folder=metadata_dir, output_folder=output_dir
    )
    log += "[pipeline] Omzetting voltooid.\n"
    return log


def _decode_main_file(
    storage,
    filepath: str,
    log: str,
    dec_metadata_json: str,
    dec_tables: dict,
    variable_metadata_json: str,
    var_maps: dict,
    output_config: OutputConfig,
    vakken_metadata_json: str | None,
    report: DecodeReport,
) -> str:
    """Write the _decoded and/or _enriched variant of one main CSV file; return the log."""
    do_decode = "decoded" in output_config.variants
    do_enrich = "enriched" in output_config.variants
    filename = os.path.basename(filepath)
    main_df = storage.read_dataframe(filepath, format="csv", infer_schema_length=0)
    report.begin_file(filename, main_df.columns)
    report.set_file_status(
        decoded="written" if do_decode else "not_requested",
        enriched="not_requested",
    )

    dec_only_df = None
    if do_decode:
        dec_only_df = decoder.decode_fields_dec_only(
            main_df,
            dec_metadata_json,
            dec_tables,
            decode_columns=output_config.decode_columns,
            vakken_metadata_json=vakken_metadata_json,
            report=report,
        )
        dec_only_file = filepath.replace(".csv", DECODED_SUFFIX)
        storage.write_text(dec_only_df.write_csv(separator=";"), dec_only_file)

    if do_enrich:
        log = _process_enriched_file(
            storage,
            main_df,
            filepath,
            filename,
            log,
            dec_metadata_json,
            dec_tables,
            variable_metadata_json,
            var_maps,
            output_config,
            dec_only_df,
            vakken_metadata_json=vakken_metadata_json,
            report=report,
        )
    return log


def _decode_step(
    storage,
    dec_dir: str,
    dec_metadata_json: str | None,
    variable_metadata_json: str,
    vakken_metadata_json: str | None,
    output_config: OutputConfig,
    report: DecodeReport,
) -> str:
    """Step 2: decode the main files into _decoded/_enriched variants; return the log."""
    do_decode = "decoded" in output_config.variants
    do_enrich = "enriched" in output_config.variants
    report.decode_enabled = do_decode
    report.enrich_enabled = do_enrich
    report.dec_metadata_file = (
        os.path.basename(dec_metadata_json) if dec_metadata_json else None
    )
    # Only a run that decodes reports its Dec tables and mappings.
    step_report = report if (do_decode or do_enrich) else None

    # Load dec_tables and variable_mappings once — shared across all files
    dec_tables = decoder.load_dec_tables_from_metadata(
        dec_metadata_json,
        dec_dir,
        vakken_metadata_json=vakken_metadata_json,
        report=step_report,
    )
    var_maps = decoder.load_variable_mappings(
        variable_metadata_json, report=step_report
    )

    if not (do_decode or do_enrich):
        return ""
    if dec_metadata_json is None:
        # Not reached: load_dec_tables_from_metadata above already fails
        # without it (a TypeError from the disk backend).
        raise TypeError("Geen Bestandsbeschrijving_Dec-bestanden JSON gevonden")
    log = ""
    decoded_count = 0
    for filepath in storage.list_files(f"{dec_dir}/*.csv"):
        if not _is_main_csv_file(os.path.basename(filepath)):
            continue
        log = _decode_main_file(
            storage,
            filepath,
            log,
            dec_metadata_json,
            dec_tables,
            variable_metadata_json,
            var_maps,
            output_config,
            vakken_metadata_json,
            report,
        )
        decoded_count += 1
    log += f"[pipeline] {decoded_count} bestand(en) gedecodeerd.\n"
    return log


def _translate_bsn_step(
    output_dir: str,
    output_config: OutputConfig,
    status_callback: Callable[[str], None] | None,
    progress_callback: Callable[[int], None] | None,
) -> str:
    """Step 3.5 (optional): link BSN to the local student ID; return the log."""
    if not output_config.bsn_mapping_file:
        return ""
    _notify_status(status_callback, "🔗 Studentnummers koppelen...")
    log = "[pipeline] Studentnummers koppelen...\n"
    log += tr.translate_bsn_to_local_id(
        output_dir=output_dir,
        mapping_file=output_config.bsn_mapping_file,
        mapping_bsn_col=output_config.bsn_mapping_right_on,
        mapping_id_col=output_config.bsn_mapping_id_col,
    )
    log += "[pipeline] Koppeling voltooid.\n"
    _notify_progress(progress_callback, 55)
    return log


def _finalize_step(
    output_dir: str,
    output_config: OutputConfig,
    status_callback: Callable[[str], None] | None,
    progress_callback: Callable[[int], None] | None,
) -> str:
    """Steps 5 and 6: normalize headers, then compress to Parquet; return the log."""
    log = ""
    if output_config.column_casing == "snake_case":
        _notify_status(status_callback, "🔨 Kolomnamen standaardiseren...")
        log += "[pipeline] Kolomnamen standaardiseren...\n"
        ch.convert_csv_headers_to_snake_case(output_dir)
        log += "[pipeline] Kolomnamen gestandaardiseerd.\n"
    _notify_progress(progress_callback, 90)
    # After step 5, so the parquet carries the same column names as the CSV.
    if "parquet" in output_config.formats:
        _notify_status(status_callback, "🗜️ Bestanden comprimeren...")
        log += "[pipeline] Bestanden comprimeren...\n"
        co.convert_csv_to_parquet(output_dir)
        log += "[pipeline] Compressie voltooid.\n"
    return log


@with_storage
def run_turbo_convert_pipeline(
    storage,
    input_dir: str = "data/01-input",
    dec_metadata_json: str | None = None,
    output_dir: str = "data/02-output",
    metadata_dir: str | None = None,
    progress_callback: Callable[[int], None] | None = None,
    status_callback: Callable[[str], None] | None = None,
    output_config: OutputConfig | None = None,
    decode_report: DecodeReport | None = None,
) -> tuple[str, list[dict[str, Any]]]:
    """Run the full turbo-convert pipeline.

    Args:
        input_dir: Folder containing input fixed-width / CSV files.
        dec_metadata_json: Path to the DEC bestandsbeschrijving JSON.  When
            *None* it is derived automatically from *metadata_dir*.
        output_dir: Folder where converted files are written.
        metadata_dir: Folder used for metadata (JSON, Excel, logs).  When
            *None* it defaults to ``data/00-metadata`` (legacy behaviour).
        progress_callback: Optional callable(int) for progress 0-100.
        status_callback: Optional callable(str) for status messages.
        output_config: Controls which output variants are produced.  When
            *None* the defaults from :class:`OutputConfig` are used
            (decoded + enriched + parquet + snake_case).
        decode_report: Collector for the decode log
            ``<metadata_dir>/logs/(7)_decoding_log_latest.json``.  When *None*
            the pipeline uses its own; pass one to read the findings after
            the run (e.g. for ``--strict``).
    """
    if output_config is None:
        output_config = OutputConfig()
    if metadata_dir is None:
        from eencijferho.config import METADATA_DIR

        metadata_dir = METADATA_DIR
    if dec_metadata_json is None:
        dec_metadata_json = _find_dec_metadata_json(storage, metadata_dir)
    logs_dir = os.path.join(metadata_dir, "logs")
    # The Vakkenbestanden JSON sits next to the Dec JSON (both from the extract step).
    vakken_metadata_json = decoder.find_vakken_metadata_json(
        os.path.dirname(dec_metadata_json)
        if dec_metadata_json
        else os.path.join(metadata_dir, "json")
    )

    variable_metadata_json = os.path.join(
        metadata_dir, "json", "variable_metadata.json"
    )
    # Step 1: Convert files
    _notify_status(status_callback, "⚡ Bestanden omzetten...")
    log = _convert_step(input_dir, metadata_dir, output_dir, logs_dir, output_config)
    _notify_progress(progress_callback, 30)
    # Step 2: Decode main files
    if "decoded" in output_config.variants or "enriched" in output_config.variants:
        _notify_status(status_callback, "🔤 Gedecodeerde bestanden aanmaken...")
        log += "[pipeline] Gedecodeerde bestanden aanmaken...\n"
    report = decode_report if decode_report is not None else DecodeReport()
    log += _decode_step(
        storage,
        output_dir,
        dec_metadata_json,
        variable_metadata_json,
        vakken_metadata_json,
        output_config,
        report,
    )
    decode_log_file = report.write(storage, logs_dir)
    log += f"[pipeline] Decodeerlog opgeslagen: {decode_log_file}\n"
    _notify_progress(progress_callback, 40)
    # Step 3: Validate conversion
    _notify_status(status_callback, "🔍 Conversie controleren...")
    log += "[pipeline] Conversie controleren...\n"
    cv.converter_validation(
        conversion_log_path=os.path.join(logs_dir, "(5)_conversion_log_latest.json"),
        matching_log_path=os.path.join(logs_dir, "(4)_file_matching_log_latest.json"),
        output_log_path=os.path.join(
            logs_dir, "(6)_conversion_validation_log_latest.json"
        ),
    )
    log += "[pipeline] Controle voltooid.\n"
    _notify_progress(progress_callback, 50)
    # Step 3.5: link BSN to the local student ID (optional)
    log += _translate_bsn_step(
        output_dir, output_config, status_callback, progress_callback
    )
    _notify_progress(progress_callback, 75)
    # Steps 5 and 6: header normalization, then Parquet
    log += _finalize_step(output_dir, output_config, status_callback, progress_callback)
    _notify_progress(progress_callback, 100)

    output_files = _collect_output_files(storage, output_dir)
    return log, output_files
