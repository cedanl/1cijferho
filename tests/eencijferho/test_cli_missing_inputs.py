"""pipeline en validate melden ontbrekende invoer als één regel, zonder traceback (#285)."""

import sys

import pytest

from eencijferho import cli


@pytest.fixture
def leeg_werkdir(monkeypatch, tmp_path):
    """Werkmap met een invoermap die alleen een databestand bevat."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "EV299XX24_DEMO.asc").write_text("x", encoding="utf-8")
    return tmp_path


def _run(monkeypatch, *argv):
    monkeypatch.setattr(sys, "argv", ["eencijferho", *argv])
    with pytest.raises(SystemExit) as exc:
        cli.main()
    return exc.value.code


def test_pipeline_zonder_bestandsbeschrijving_stopt_met_melding(monkeypatch, capsys, leeg_werkdir):
    def mag_niet_draaien(*a, **k):
        raise AssertionError("extractie mag niet starten zonder bestandsbeschrijving")

    monkeypatch.setattr(cli, "process_txt_folder", mag_niet_draaien)

    code = _run(monkeypatch, "pipeline", "--input", "in", "--output", "out")

    assert code == 1
    err = capsys.readouterr().err
    assert err.count("\n") == 1
    assert "Bestandsbeschrijving*.txt" in err
    assert "'in'" in err
    assert "Traceback" not in err


def test_pipeline_met_bestandsbeschrijving_start_wel(monkeypatch, leeg_werkdir):
    (leeg_werkdir / "in" / "Bestandsbeschrijving_X.txt").write_text("x", encoding="utf-8")
    gestart = []

    def valideer(**k):
        logs = leeg_werkdir / "out" / "metadata" / "logs"
        logs.mkdir(parents=True, exist_ok=True)
        (logs / "(3)_xlsx_validation_log_latest.json").write_text("{}", encoding="utf-8")

    monkeypatch.setattr(cli, "process_txt_folder", lambda *a, **k: gestart.append(True))
    monkeypatch.setattr(cli, "write_variable_metadata", lambda *a, **k: None)
    monkeypatch.setattr(cli, "process_json_folder", lambda *a, **k: None)
    monkeypatch.setattr(cli, "validate_metadata_folder", valideer)
    monkeypatch.setattr(cli, "match_files", lambda *a, **k: None)
    monkeypatch.setattr(cli, "run_turbo_convert_pipeline", lambda **k: ("", []))
    monkeypatch.setattr(sys, "argv", ["eencijferho", "pipeline", "--input", "in", "--output", "out"])

    cli.main()

    assert gestart == [True]


def test_validate_zonder_extract_noemt_extract_of_pipeline(monkeypatch, capsys, leeg_werkdir):
    # Geen xlsx in de metadata: validate_metadata_folder schrijft dan geen validatielog.
    code = _run(monkeypatch, "validate", "--input", "in", "--output", "out")

    assert code == 1
    err = capsys.readouterr().err
    assert err.count("\n") == 1
    assert "validatielog" in err
    assert "extract" in err and "pipeline" in err
    assert "Traceback" not in err


def test_validate_met_validatielog_gaat_door(monkeypatch, leeg_werkdir):
    logs = leeg_werkdir / "out" / "metadata" / "logs"
    logs.mkdir(parents=True)
    (logs / "(3)_xlsx_validation_log_latest.json").write_text("{}", encoding="utf-8")
    gezien = []
    monkeypatch.setattr(cli, "validate_metadata_folder", lambda **k: None)
    monkeypatch.setattr(cli, "match_files", lambda *a, **k: gezien.append(True))
    monkeypatch.setattr(sys, "argv", ["eencijferho", "validate", "--input", "in", "--output", "out"])

    cli.main()

    assert gezien == [True]
