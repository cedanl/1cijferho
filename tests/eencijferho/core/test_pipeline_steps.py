"""Order of status, progress and log lines of run_turbo_convert_pipeline (#175).

The pipeline was split into one helper per step. These tests pin what a user
sees (status messages, progress marks, the returned log) with every step
stubbed out, so a reordering in the split shows up as a failure.
"""

import os
from unittest.mock import patch

import pytest

from eencijferho.config import OutputConfig
from eencijferho.core.pipeline import run_turbo_convert_pipeline


@pytest.fixture
def stubbed_steps():
    """Stub conversion, decoding, validation, BSN, header and Parquet steps."""
    with (
        patch("eencijferho.core.pipeline.converter") as converter,
        patch("eencijferho.core.pipeline.decoder") as decoder,
        patch("eencijferho.core.pipeline.cv") as cv,
        patch("eencijferho.core.pipeline.tr") as tr,
        patch("eencijferho.core.pipeline.ch") as ch,
        patch("eencijferho.core.pipeline.co") as co,
    ):
        decoder.load_dec_tables_from_metadata.return_value = {}
        decoder.load_variable_mappings.return_value = {}
        decoder.find_vakken_metadata_json.return_value = None
        tr.translate_bsn_to_local_id.return_value = "[translator] gekoppeld\n"
        yield {"converter": converter, "ch": ch, "co": co, "tr": tr}


def _run(tmp_path, output_config, dec_metadata_json=None):
    out = tmp_path / "out"
    out.mkdir()
    events: list = []
    log, _ = run_turbo_convert_pipeline(
        input_dir=str(tmp_path / "in"),
        dec_metadata_json=dec_metadata_json,
        output_dir=str(out),
        metadata_dir=str(tmp_path / "metadata"),
        progress_callback=events.append,
        status_callback=events.append,
        output_config=output_config,
    )
    return log, events


def test_every_step_on_reports_in_order(tmp_path, stubbed_steps):
    config = OutputConfig(
        variants=["decoded", "enriched"],
        formats=["parquet"],
        column_casing="snake_case",
        convert_ev=False,
        convert_vakhavw=False,
        bsn_mapping_file="koppeling.csv",
    )

    log, events = _run(tmp_path, config, dec_metadata_json="Dec.json")

    assert events == [
        "⚡ Bestanden omzetten...",
        30,
        "🔤 Gedecodeerde bestanden aanmaken...",
        40,
        "🔍 Conversie controleren...",
        50,
        "🔗 Studentnummers koppelen...",
        55,
        75,
        "🔨 Kolomnamen standaardiseren...",
        90,
        "🗜️ Bestanden comprimeren...",
        100,
    ]
    decode_log = os.path.join(
        str(tmp_path / "metadata"), "logs", "(7)_decoding_log_latest.json"
    )
    assert log.splitlines() == [
        "[pipeline] Bestanden omzetten...",
        "[pipeline] EV-omzetting overgeslagen.",
        "[pipeline] VAKHAVW-omzetting overgeslagen.",
        "[pipeline] Omzetting voltooid.",
        "[pipeline] Gedecodeerde bestanden aanmaken...",
        "[pipeline] 0 bestand(en) gedecodeerd.",
        f"[pipeline] Decodeerlog opgeslagen: {decode_log}",
        "[pipeline] Conversie controleren...",
        "[pipeline] Controle voltooid.",
        "[pipeline] Studentnummers koppelen...",
        "[translator] gekoppeld",
        "[pipeline] Koppeling voltooid.",
        "[pipeline] Kolomnamen standaardiseren...",
        "[pipeline] Kolomnamen gestandaardiseerd.",
        "[pipeline] Bestanden comprimeren...",
        "[pipeline] Compressie voltooid.",
    ]
    kwargs = stubbed_steps["converter"].run_conversions_from_matches.call_args.kwargs
    assert kwargs["skip_prefixes"] == ["EV", "VAKHAVW"]


def test_optional_steps_off_report_only_the_fixed_marks(tmp_path, stubbed_steps):
    config = OutputConfig(variants=[], formats=[], column_casing="none")

    log, events = _run(tmp_path, config)

    assert events == [
        "⚡ Bestanden omzetten...",
        30,
        40,
        "🔍 Conversie controleren...",
        50,
        75,
        90,
        100,
    ]
    assert "gedecodeerd" not in log
    assert "Studentnummers" not in log
    kwargs = stubbed_steps["converter"].run_conversions_from_matches.call_args.kwargs
    assert kwargs["skip_prefixes"] is None
    stubbed_steps["ch"].convert_csv_headers_to_snake_case.assert_not_called()
    stubbed_steps["co"].convert_csv_to_parquet.assert_not_called()
    stubbed_steps["tr"].translate_bsn_to_local_id.assert_not_called()


def test_unsupported_files_are_logged_before_conversion_is_done(
    tmp_path, stubbed_steps
):
    stubbed_steps["converter"].run_conversions_from_matches.return_value = {
        "match_log_status": "completed",
        "unsupported_files": [{"input_file": "EV2099.asc", "reason": "geen lay-out"}],
    }

    log, _ = _run(tmp_path, OutputConfig(variants=[], formats=[], column_casing="none"))

    lines = log.splitlines()
    assert lines[:3] == [
        "[pipeline] Bestanden omzetten...",
        "[pipeline] EV2099.asc: geen lay-out",
        "[pipeline] Omzetting voltooid.",
    ]
