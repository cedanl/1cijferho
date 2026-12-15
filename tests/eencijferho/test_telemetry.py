"""Opt-in, data-free error reporting to GlitchTip (#297).

Every test uses a fake DSN and a fake transport (or a closed local port): nothing
leaves the machine.
"""

import json
import socket
import sys
import time
from importlib.metadata import version
from pathlib import Path

import pytest

from eencijferho import cli, telemetry, telemetry_context
from eencijferho.core import pipeline
from eencijferho.io.backends.disk import DiskBackend
from eencijferho.io.text_encoding import read_description_text

sentry_sdk = pytest.importorskip("sentry_sdk")
Transport = pytest.importorskip("sentry_sdk.transport").Transport

FAKE_DSN = "https://key@glitchtip.invalid/1"
SECRET = "GEHEIM_TESTWAARDE_123"
FAKE_USER = "jdevries_fakeuser"
REPO = Path(__file__).resolve().parents[2]


class FakeTransport(Transport):
    """Keeps every envelope in memory instead of sending it."""

    def __init__(self, options=None):
        super().__init__(options)
        self.envelopes = []

    def capture_envelope(self, envelope):
        self.envelopes.append(envelope)

    @property
    def events(self):
        return [e.get_event() for e in self.envelopes if e.get_event() is not None]


@pytest.fixture(autouse=True)
def clean_state(monkeypatch):
    for name in (telemetry.DSN_ENV, telemetry.DISABLE_ENV, telemetry.ENVIRONMENT_ENV):
        monkeypatch.delenv(name, raising=False)
    # The SDK prints set-up hints when it sees a coding agent; not part of the test.
    monkeypatch.setenv("SENTRY_AGENT_HINTS", "0")
    hook = sys.excepthook
    telemetry._reset_for_tests()
    yield
    telemetry._reset_for_tests()
    sys.excepthook = hook


def _raise_and_capture(exc):
    try:
        raise exc
    except type(exc) as caught:
        telemetry.capture_exception(caught)
    sentry_sdk.flush(timeout=2)


def _handle_and_reraise(exc):
    """What the Streamlit entry point does: report, then let the error go on."""
    try:
        raise exc
    except type(exc) as caught:
        telemetry.capture_exception(caught)
        raise


# --- criterion 1: off without a DSN, or when switched off -------------------------


@pytest.mark.parametrize(
    "env",
    [{}, {"GLITCHTIP_DSN": ""}, {"GLITCHTIP_DSN": FAKE_DSN, "GLITCHTIP_DISABLE": "1"}],
    ids=["no-dsn", "empty-dsn", "disabled"],
)
def test_off_sends_nothing(monkeypatch, env):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    transport = FakeTransport()
    hook = sys.excepthook

    assert telemetry.init_error_reporting(transport=transport) is False

    assert telemetry.is_active() is False
    assert sentry_sdk.get_client().is_active() is False
    assert sys.excepthook is hook
    with pytest.raises(ValueError, match="as before"):
        _handle_and_reraise(ValueError("as before"))
    assert transport.envelopes == []


def test_missing_sdk_means_no_reporting(monkeypatch):
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    monkeypatch.setitem(sys.modules, "sentry_sdk", None)

    assert telemetry.init_error_reporting() is False


def test_failing_init_never_raises(monkeypatch, caplog):
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)

    def broken_init(**options):
        raise RuntimeError("broken")

    monkeypatch.setattr(sentry_sdk, "init", broken_init)

    assert telemetry.init_error_reporting() is False
    assert "could not start" in caplog.text


# --- criterion 2: one event with type, release and environment ---------------------


def test_error_gives_one_event_with_release_and_environment(monkeypatch):
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    transport = FakeTransport()

    assert telemetry.init_error_reporting(transport=transport) is True
    _raise_and_capture(KeyError("x"))

    [event] = transport.events
    assert event["exception"]["values"][-1]["type"] == "KeyError"
    assert event["release"] == "1cijferho@" + version("eencijferho")
    assert event["release"].removeprefix("1cijferho@") == (
        REPO / "VERSION"
    ).read_text().strip().removeprefix("v")
    assert event["environment"] == "lokaal"


@pytest.mark.parametrize(
    "value, expected",
    [("test", "test"), ("productie", "productie"), ("iets", "lokaal")],
)
def test_environment_from_env(monkeypatch, value, expected):
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    monkeypatch.setenv(telemetry.ENVIRONMENT_ENV, value)
    transport = FakeTransport()

    telemetry.init_error_reporting(transport=transport)
    _raise_and_capture(ValueError("x"))

    [event] = transport.events
    assert event["environment"] == expected
    assert event["environment"] in telemetry.ENVIRONMENTS


def test_init_is_idempotent(monkeypatch):
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    calls = []
    real_init = sentry_sdk.init
    monkeypatch.setattr(
        sentry_sdk, "init", lambda **o: calls.append(o) or real_init(**o)
    )

    assert telemetry.init_error_reporting(transport=FakeTransport()) is True
    assert telemetry.init_error_reporting(transport=FakeTransport()) is True
    assert len(calls) == 1


# --- criterion 3: client options -------------------------------------------------


def test_client_options(monkeypatch):
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    telemetry.init_error_reporting(transport=FakeTransport())

    options = sentry_sdk.get_client().options
    assert options["send_default_pii"] is False
    assert options["include_local_variables"] is False
    assert options["include_source_context"] is False
    assert options["max_breadcrumbs"] == 0
    assert options["max_request_body_size"] == "never"
    assert options["traces_sample_rate"] == 0
    assert options["server_name"] == ""
    assert options["shutdown_timeout"] == telemetry.SHUTDOWN_TIMEOUT
    assert options["before_send"] is telemetry.sanitize_event
    integrations = {
        type(i).__name__ for i in sentry_sdk.get_client().integrations.values()
    }
    assert "LoggingIntegration" not in integrations
    assert "ExcepthookIntegration" in integrations


def test_http_transport_uses_the_short_timeout():
    transport_class = telemetry._short_timeout_transport()
    assert transport_class.TIMEOUT == telemetry.HTTP_TIMEOUT


# --- criterion 4: the event carries no data ----------------------------------------


def test_parser_crash_leaks_no_value_and_no_path(monkeypatch, tmp_path):
    """A description file with a secret in a field value, under a fake user's home."""
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    transport = FakeTransport()
    telemetry.init_error_reporting(transport=transport)
    folder = tmp_path / "home" / FAKE_USER / "duo"
    folder.mkdir(parents=True)
    description = folder / f"Bestandsbeschrijving_{SECRET}.txt"
    description.write_text(f"Kop\nVeld {SECRET} v\ufffd\ufffdr\n", encoding="utf-8")

    with pytest.raises(ValueError) as raised:
        read_description_text(DiskBackend(), str(description))
    # The parser's own message holds both: that is what must not leave the machine.
    assert SECRET in str(raised.value) and FAKE_USER in str(raised.value)
    telemetry.capture_exception(raised.value)
    sentry_sdk.flush(timeout=2)

    [event] = transport.events
    serialised = json.dumps(event)
    assert SECRET not in serialised
    assert FAKE_USER not in serialised
    assert str(tmp_path) not in serialised
    assert str(Path.home()) not in serialised
    [value] = event["exception"]["values"]
    assert value["type"] == "DescriptionEncodingError"
    assert value["value"].startswith("Bestandsbeschrijving <…> bevat vervangingstekens")
    frames = value["stacktrace"]["frames"]
    assert any(f["filename"] == "eencijferho/io/text_encoding.py" for f in frames)
    for frame in frames:
        assert "vars" not in frame
        assert "abs_path" not in frame
        assert "context_line" not in frame and "pre_context" not in frame
        assert not frame["filename"].startswith("/")
    # #299: next to os and runtime only the allowlisted context groups.
    assert {"os", "runtime"} <= set(event["contexts"])
    assert set(event["contexts"]) <= {
        "os",
        "runtime",
        *telemetry_context.CONTEXT_GROUPS,
    }
    for key in ("server_name", "user", "request", "extra", "modules"):
        assert key not in event


def test_sanitize_event_strips_everything_but_the_safe_fields():
    home = f"/home/{FAKE_USER}"
    event = {
        "event_id": "abc",
        "level": "error",
        "release": "0.1.8",
        "environment": "lokaal",
        "server_name": "laptop-jdevries",
        "user": {"username": FAKE_USER},
        "request": {"url": "http://x"},
        "extra": {"sys.argv": [f"{home}/{SECRET}.asc"]},
        "tags": {"t": SECRET},
        "breadcrumbs": {"values": [{"message": SECRET}]},
        "modules": {"polars": "1"},
        "threads": {"values": [{"stacktrace": {"frames": [{"vars": {"x": SECRET}}]}}]},
        "contexts": {
            "runtime": {"name": "CPython", "version": "3.13.1", "build": home},
            "trace": {"trace_id": "t"},
            "device": {"name": FAKE_USER},
        },
        "logentry": {
            "message": "Bestand %s mislukt",
            "params": [SECRET],
            "formatted": SECRET,
        },
        "exception": {
            "values": [
                {
                    "type": "ValueError",
                    "module": "builtins",
                    "value": f"could not parse {SECRET} in '{home}/data file.asc'",
                    "mechanism": {
                        "type": "excepthook",
                        "handled": False,
                        "data": SECRET,
                    },
                    "stacktrace": {
                        "frames": [
                            {
                                "filename": f"{home}/1cijferho/src/eencijferho/core/x.py",
                                "abs_path": f"{home}/1cijferho/src/eencijferho/core/x.py",
                                "function": "parse",
                                "module": "eencijferho.core.x",
                                "lineno": 12,
                                "context_line": f"value = '{SECRET}'",
                                "pre_context": [SECRET],
                                "post_context": [SECRET],
                                "vars": {"value": SECRET},
                            },
                            {
                                "abs_path": f"{home}/.venv/lib/python3.13/site-packages/polars/io.py",
                                "function": "read",
                                "lineno": 3,
                            },
                            {"abs_path": f"{home}/1cijferho/src/frontend/Modules/a.py"},
                            {"abs_path": f"C:\\Users\\{FAKE_USER}\\scripts\\run.py"},
                        ]
                    },
                }
            ]
        },
    }

    clean = telemetry.sanitize_event(event, {})

    serialised = json.dumps(clean)
    assert SECRET not in serialised
    assert FAKE_USER not in serialised
    assert "laptop" not in serialised
    assert set(clean) == {
        "event_id",
        "level",
        "release",
        "environment",
        "contexts",
        "logentry",
        "exception",
        "tags",
        "fingerprint",
    }
    assert clean["logentry"] == {"message": "Bestand %s mislukt"}
    # #299: the tag "t" is not allowlisted; only what the exception itself gives.
    assert clean["tags"] == {"exception_chain": "ValueError", "error_code": "internal"}
    assert set(clean["contexts"]) == {"os", "runtime", "where"}
    assert clean["contexts"]["runtime"] == {"name": "CPython", "version": "3.13.1"}
    assert set(clean["contexts"]["os"]) == {"name", "version"}
    [value] = clean["exception"]["values"]
    assert value["value"] == "could not parse <…> in <…>"
    assert value["mechanism"] == {"type": "excepthook", "handled": False}
    files = [f["filename"] for f in value["stacktrace"]["frames"]]
    assert files == [
        "eencijferho/core/x.py",
        "polars/io.py",
        "frontend/Modules/a.py",
        "run.py",
    ]
    first = value["stacktrace"]["frames"][0]
    assert first == {
        "filename": "eencijferho/core/x.py",
        "function": "parse",
        "module": "eencijferho.core.x",
        "lineno": 12,
    }


@pytest.mark.parametrize(
    "message, template",
    [
        (
            "invalid literal for int() with base 10: 'GEHEIM'",
            "invalid literal for int() with base <…>",
        ),
        ("Geen tabellen gevonden in /tmp/x/data.txt", "Geen tabellen gevonden in <…>"),
        ("Kolom 'jan de vries' onbekend", "Kolom <…> onbekend"),
        ("value [a, b] at row 12345", "value <…> at row <…>"),
        ("JANSEN failed", "<…> failed"),
    ],
)
def test_message_template(message, template):
    assert telemetry.message_template(message) == template


def test_unclean_event_is_dropped():
    assert telemetry.sanitize_event({"exception": "not a dict"}) is None


# --- criterion 5: an unreachable host costs at most two seconds --------------------

# The bound of criterion 5. The waits of the module (SHUTDOWN_TIMEOUT, HTTP_TIMEOUT)
# stay well below it, so a slow runner (Windows retries a refused connection for
# about 2 seconds) still has margin.
MAX_DELAY = 2.0


def test_waits_leave_margin_below_two_seconds():
    assert telemetry.SHUTDOWN_TIMEOUT <= MAX_DELAY / 2
    assert telemetry.HTTP_TIMEOUT <= MAX_DELAY / 2


def _crash_and_exit() -> float:
    """Seconds for init, one reported error and the flush at exit (atexit's close)."""
    start = time.monotonic()
    assert telemetry.init_error_reporting() is True
    try:
        raise RuntimeError("crash")
    except RuntimeError as e:
        telemetry.capture_exception(e)
    sentry_sdk.get_client().close()  # what the atexit hook does on exit
    return time.monotonic() - start


def _closed_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_unreachable_host_adds_at_most_two_seconds(monkeypatch):
    monkeypatch.setenv(telemetry.DSN_ENV, f"http://key@127.0.0.1:{_closed_port()}/1")

    elapsed = _crash_and_exit()

    assert elapsed < MAX_DELAY, f"init + capture + close took {elapsed:.2f}s"


def test_hanging_host_adds_at_most_two_seconds(monkeypatch):
    """A host that accepts the connection but never answers: the waits cut it off.

    On every OS this costs the full wait, like a refused connection on Windows.
    """
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        port = server.getsockname()[1]
        monkeypatch.setenv(telemetry.DSN_ENV, f"http://key@127.0.0.1:{port}/1")

        elapsed = _crash_and_exit()

    assert elapsed < MAX_DELAY, f"init + capture + close took {elapsed:.2f}s"


# --- entry points -------------------------------------------------------------------


def _run_cli(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "in").mkdir()
    monkeypatch.setattr(
        sys, "argv", ["eencijferho", "extract", "--input", "in", "--output", "out"]
    )
    monkeypatch.setattr(cli, "cmd_extract", lambda args: None)
    cli.main()


def test_cli_prints_notice_when_active(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(
        telemetry, "init_error_reporting", lambda environment=None: True
    )

    _run_cli(monkeypatch, tmp_path)

    err = capsys.readouterr().err
    assert telemetry.NOTICE in err
    assert "GLITCHTIP_DISABLE=1" in err


def test_cli_is_silent_without_dsn(monkeypatch, tmp_path, capsys):
    _run_cli(monkeypatch, tmp_path)

    assert "Foutmeldingen" not in capsys.readouterr().err
    assert telemetry.is_active() is False


def test_streamlit_entry_points_report(monkeypatch):
    main = (REPO / "src" / "main.py").read_text(encoding="utf-8")
    assert "telemetry.init_error_reporting()" in main
    assert "telemetry.capture_exception(e)" in main
    for page in ("Extract_Metadata", "Validate_Metadata", "Turbo_Convert"):
        source = (REPO / "src" / "frontend" / "Modules" / f"{page}.py").read_text(
            encoding="utf-8"
        )
        assert "telemetry.capture_exception(e)" in source, page
        # #299: the page names itself, so a report says where it failed.
        assert f'telemetry.start_run(page="{page.lower()}"' in source, page


# --- #299: structural debug context ---------------------------------------------------

DEMO = REPO / "data" / "01-input" / "DEMO"
EMAIL = "jan.devries@example.invalid"
CELL = "CELWAARDE_9876543"
QUESTION = "Wat is uw geboortedatum"
CANARIES = (SECRET, FAKE_USER, EMAIL, CELL, QUESTION)


def _fake_transport_init(monkeypatch, transport):
    """Let the CLI's own init use the fake transport."""
    real_init = telemetry.init_error_reporting
    monkeypatch.setattr(
        telemetry,
        "init_error_reporting",
        lambda environment=None: real_init(environment, transport=transport),
    )


def _synthetic_input(tmp_path) -> Path:
    """An input folder under a fake user's home, with canaries in names and contents."""
    folder = tmp_path / "home" / FAKE_USER / f"duo_{SECRET}" / "in"
    folder.mkdir(parents=True)
    for name in (
        "Bestandsbeschrijving_Dec-bestanden.txt",
        "Dec_actuele_instelling.asc",
        "Dec_landcode.asc",
    ):
        (folder / name).write_bytes((DEMO / name).read_bytes())
    (folder / f"Bestandsbeschrijving_{SECRET}_2024.txt").write_text(
        f"Vraag: {QUESTION}\nContact: {EMAIL}\n", encoding="utf-8"
    )
    (folder / f"notities_{SECRET}.asc").write_text(f"{CELL}\n", encoding="latin-1")
    return folder


def _parquet_crash(output_dir):
    """Stands in for a crash in the last pipeline step, with a cause chain."""
    try:
        raise KeyError(CELL)
    except KeyError as cause:
        raise ValueError(
            f"cel {CELL} van {EMAIL} in {output_dir} bij vraag '{QUESTION}'"
        ) from cause


def _failing_pipeline_run(monkeypatch, tmp_path, *extra_args):
    """`eencijferho pipeline` that crashes in its last step; the sent events, the crash."""
    folder = _synthetic_input(tmp_path)
    monkeypatch.chdir(folder.parent)
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    monkeypatch.setenv("USER", FAKE_USER)
    monkeypatch.setenv("USERNAME", FAKE_USER)
    monkeypatch.setenv("HOME", str(tmp_path / "home" / FAKE_USER))
    monkeypatch.setenv("EENCIJFERHO_CANARY", f"{SECRET} {EMAIL}")
    transport = FakeTransport()
    _fake_transport_init(monkeypatch, transport)
    monkeypatch.setattr(pipeline.co, "convert_csv_to_parquet", _parquet_crash)
    monkeypatch.setattr(
        sys,
        "argv",
        ["eencijferho", "pipeline", "--input", "in", "--output", "out", *extra_args],
    )
    with pytest.raises(ValueError) as raised:
        cli.main()
    # The SDK's excepthook reports an uncaught error the same way; it is installed
    # once per process, so the test reports the crash directly.
    telemetry.capture_exception(raised.value)
    sentry_sdk.flush(timeout=2)
    return transport.events, raised.value


def test_failing_cli_run_carries_the_structural_context(monkeypatch, tmp_path, capsys):
    """Criterion 1: where, environment, input shape, progress and commit."""
    monkeypatch.setenv("GIT_COMMIT", "0123456789abcdef0123456789abcdef01234567")

    [event], _ = _failing_pipeline_run(monkeypatch, tmp_path, "--strict")

    tags = event["tags"]
    # Where
    assert tags["command"] == "pipeline"
    assert tags["step"] == "finalize"
    assert tags["exception_chain"] == "ValueError < KeyError"
    assert tags["error_code"] == "internal"
    assert tags["line"].isdigit()
    # Environment
    assert tags["python"] == sys.version.split()[0]
    assert tags["os"] in telemetry_context.OS_NAMES
    assert tags["os_version"]
    assert tags["arch"] in telemetry_context.ARCHITECTURES
    assert tags["lib.polars"] == version("polars")
    assert tags["lib.sentry-sdk"] == version("sentry-sdk")
    assert tags["install"] in telemetry_context.INSTALL_METHODS
    assert tags["cpu"] in telemetry_context.CPU_CLASSES
    assert tags["language"]
    if sys.platform != "win32":
        assert tags["memory"].endswith(("MB", "GB", "TB"))
        assert tags["peak_memory"].endswith(("MB", "GB", "TB"))
    # Input shape
    assert tags["files.description"] == "2"
    assert tags["files.dec"] == "2"
    assert tags["files.asc"] == "1"
    assert tags["input_size"] == "10^4"
    assert tags["rows"].startswith("10^")
    assert tags["columns"].startswith("10^")
    assert tags["encoding"] in telemetry_context.ENCODINGS
    assert tags["layout_year"] == "2024"
    assert tags["flag.strict"] == "on"
    assert tags["flag.skip_parquet"] == "off"
    assert tags["flag.bsn_mapping_file"] == "off"
    # Progress
    assert tags["duration.convert"] in telemetry_context.DURATIONS
    assert tags["duration.finalize"] in telemetry_context.DURATIONS
    assert tags["attempts"] == "1"
    # Release and commit
    assert tags["commit"] == "0123456789abcdef0123456789abcdef01234567"
    assert event["release"] == "1cijferho@" + version("eencijferho")
    # The same fields as contexts, grouped.
    contexts = event["contexts"]
    assert contexts["where"]["command"] == "pipeline"
    assert contexts["setup"]["lib.polars"] == tags["lib.polars"]
    assert contexts["input"]["files.dec"] == "2"
    assert contexts["progress"]["attempts"] == "1"
    assert contexts["build"]["commit"] == tags["commit"]
    grouped = {
        k: v
        for group in telemetry_context.CONTEXT_GROUPS
        for k, v in contexts[group].items()
    }
    assert grouped == tags
    # Breadcrumbs: the step names, in order, nothing else.
    crumbs = event["breadcrumbs"]["values"]
    assert [c["message"] for c in crumbs] == [
        "extract",
        "validate",
        "match",
        "convert",
        "decode",
        "check",
        "translate_bsn",
        "finalize",
    ]
    assert all(set(c) == {"type", "category", "level", "message"} for c in crumbs)


def test_failing_cli_run_leaks_no_canary(monkeypatch, tmp_path, capsys):
    """Criterion 2: canaries in file names, path, env, contents and message."""
    [event], crash = _failing_pipeline_run(monkeypatch, tmp_path)

    serialised = json.dumps(event)
    for canary in CANARIES:
        assert canary not in serialised, canary
    assert str(tmp_path) not in serialised
    assert "notities" not in serialised
    assert "Bestandsbeschrijving_" not in serialised
    # The crash itself did carry them.
    assert CELL in str(crash) and EMAIL in str(crash) and QUESTION in str(crash)


def test_unknown_keys_and_free_text_do_not_get_through():
    """Criterion 2: only allowlisted keys with a valid value shape pass."""
    event = {
        "event_id": "abc",
        "tags": {
            "command": "pipeline",
            "unknown": "x",
            "step": SECRET,
            "rows": "123456",
            "encoding": "cp1252",
            "layout_year": "1234",
            "lib.polars": f"1.0 {FAKE_USER}",
            "flag.strict": "maybe",
            "flag.input": "on",
            "files.ev": "3",
        },
        "contexts": {
            "where": {"page": "turbo_convert", "secret": SECRET, "step": "convert"},
            "input": {"command": "decode"},
            "device": {"name": FAKE_USER},
            "unknown": {"command": "pipeline"},
        },
        "extra": {"note": SECRET},
        "fingerprint": [SECRET],
        "breadcrumbs": {
            "values": [
                {"category": "step", "message": "convert", "data": {"path": SECRET}},
                {"category": "step", "message": SECRET},
                {"category": "log", "message": "extract"},
            ]
        },
    }

    clean = telemetry.sanitize_event(event, {})

    serialised = json.dumps(clean)
    assert SECRET not in serialised
    assert FAKE_USER not in serialised
    assert "extra" not in clean
    assert "fingerprint" not in clean
    assert clean["tags"] == {
        "command": "pipeline",
        "files.ev": "3",
        "page": "turbo_convert",
        "step": "convert",
    }
    assert clean["contexts"]["where"] == {
        "command": "pipeline",
        "page": "turbo_convert",
        "step": "convert",
    }
    assert set(clean["contexts"]) == {"os", "runtime", "where", "input"}
    assert clean["breadcrumbs"] == {
        "values": [
            {
                "type": "default",
                "category": "step",
                "level": "info",
                "message": "convert",
            }
        ]
    }


@pytest.mark.parametrize(
    "key, value",
    [
        ("step", "convert"),
        ("rows", "10^5"),
        ("memory", "8-16GB"),
        ("peak_memory", "<64MB"),
        ("duration.convert", "1-10min"),
        ("layout_year", "2024"),
        ("commit", "abc1234"),
        ("exception_chain", "ValueError < KeyError"),
    ],
)
def test_allowlist_accepts_the_known_shapes(key, value):
    assert telemetry_context.allowed(key, value) == value


@pytest.mark.parametrize(
    "key, value",
    [
        ("step", "stap"),
        ("rows", "123456"),
        ("memory", "16384"),
        ("duration.convert", "12.5s"),
        ("layout_year", "3024"),
        ("commit", "jdevries"),
        ("exception_chain", "Error: geheim"),
        ("language", "nederlands"),
        ("os_version", "a b"),
        ("attempts", True),
        ("files.ev", ["3"]),
        ("path", "x"),
    ],
)
def test_allowlist_rejects_other_shapes(key, value):
    assert telemetry_context.allowed(key, value) is None


def test_exact_numbers_become_class_labels(monkeypatch):
    """Criterion 3: 123456 rows, 54321 columns and big sizes appear only as classes."""
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    transport = FakeTransport()
    telemetry.init_error_reporting(transport=transport)
    telemetry.start_run("convert")
    telemetry.set_step("convert")
    telemetry.note_table_shape(123456, 54321)
    telemetry.note_table_shape(1200, 7)  # a smaller file does not lower the class
    monkeypatch.setattr(telemetry_context, "peak_memory", lambda: 987_654_321)
    monkeypatch.setattr(telemetry_context, "_total_memory", lambda: 17_179_869_184)

    _raise_and_capture(RuntimeError("x"))

    [event] = transport.events
    assert event["tags"]["rows"] == "10^5"
    assert event["tags"]["columns"] == "10^4"
    assert event["tags"]["peak_memory"] == "512-1024MB"
    assert event["tags"]["memory"] == "16-32GB"
    assert event["tags"]["duration.convert"] == "<1s"
    serialised = json.dumps(event)
    for exact in ("123456", "54321", "987654321", "17179869184"):
        assert exact not in serialised


@pytest.mark.parametrize(
    "n, label",
    [(0, "0"), (1, "10^0"), (9, "10^0"), (10, "10^1"), (123456, "10^5")],
)
def test_size_class(n, label):
    assert telemetry_context.size_class(n) == label


@pytest.mark.parametrize(
    "seconds, label",
    [
        (0.2, "<1s"),
        (5, "1-10s"),
        (59, "10-60s"),
        (61, "1-10min"),
        (900, "10-60min"),
        (4000, ">=1h"),
    ],
)
def test_duration_class(seconds, label):
    assert telemetry_context.duration_class(seconds) == label


@pytest.mark.parametrize(
    "n_bytes, label",
    [
        (10 * 2**20, "<64MB"),
        (300 * 2**20, "256-512MB"),
        (16 * 2**30, "16-32GB"),
        (2**41, ">=1TB"),
    ],
)
def test_memory_class(n_bytes, label):
    assert telemetry_context.memory_class(n_bytes) == label


@pytest.mark.parametrize("n, label", [(1, "1"), (4, "3-4"), (12, "9-16"), (64, "33+")])
def test_cpu_class(n, label):
    assert telemetry_context.cpu_class(n) == label


def _fail_in_parser(message):
    raise ValueError(message)


def _fail_in_writer(message):
    raise ValueError(message)


def test_fingerprint_groups_by_type_and_location_not_message(monkeypatch):
    """Criterion 4."""
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    transport = FakeTransport()
    telemetry.init_error_reporting(transport=transport)

    for fail, message in (
        (_fail_in_parser, "regel 12 kapot"),
        (_fail_in_parser, f"bestand {SECRET} kapot"),
        (_fail_in_writer, "regel 12 kapot"),
    ):
        try:
            fail(message)
        except ValueError as e:
            telemetry.capture_exception(e)
    sentry_sdk.flush(timeout=2)

    first, second, other = (e["fingerprint"] for e in transport.events)
    assert first == second
    assert first[0] == "ValueError"
    assert first[1].endswith("test_telemetry.py:_fail_in_parser")
    assert other != first
    assert SECRET not in json.dumps(first)


@pytest.mark.parametrize(
    "env",
    [{}, {"GLITCHTIP_DSN": FAKE_DSN, "GLITCHTIP_DISABLE": "1"}],
    ids=["no-dsn", "disabled"],
)
def test_off_collects_no_context(monkeypatch, tmp_path, env):
    """Criterion 5: no collection and no event while reporting is off."""
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    calls = []

    def spy(*args, **kwargs):
        calls.append(args)
        raise AssertionError("context collected while reporting is off")

    for name in (
        "collect",
        "environment_fields",
        "input_fields",
        "peak_memory",
        "flags",
    ):
        monkeypatch.setattr(telemetry_context, name, spy)
    transport = FakeTransport()
    real_init = telemetry.init_error_reporting
    monkeypatch.setattr(
        telemetry,
        "init_error_reporting",
        lambda environment=None: real_init(environment, transport=transport),
    )
    folder = _synthetic_input(tmp_path)
    monkeypatch.chdir(folder.parent)
    monkeypatch.setattr(pipeline.co, "convert_csv_to_parquet", _parquet_crash)
    monkeypatch.setattr(
        sys, "argv", ["eencijferho", "pipeline", "--input", "in", "--output", "out"]
    )

    with pytest.raises(ValueError):
        cli.main()
    telemetry.capture_exception(ValueError("x"))

    assert telemetry.is_active() is False
    assert calls == []
    assert telemetry._run == {}
    assert transport.envelopes == []


def test_context_module_is_not_imported_at_start():
    """Criterion 5: the collector is lazy, never imported with the tool."""
    import subprocess

    code = (
        "import sys, eencijferho.cli, eencijferho.core.pipeline;"
        "print('eencijferho.telemetry_context' in sys.modules)"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip() == "False"


def test_notice_still_says_what_is_not_sent():
    """Criterion 7."""
    for words in ("zonder data", "bestandsnamen", "paden", "gebruikersnaam", "klassen"):
        assert words in telemetry.NOTICE, words
    assert f"{telemetry.DISABLE_ENV}=1" in telemetry.NOTICE


def test_explicit_error_code_and_typed_category(monkeypatch):
    """An own error code set by the code wins over the category from the type."""
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    transport = FakeTransport()
    telemetry.init_error_reporting(transport=transport)

    _raise_and_capture(FileNotFoundError("x"))
    telemetry.set_error_code("config")
    _raise_and_capture(FileNotFoundError("x"))

    typed, explicit = (e["tags"]["error_code"] for e in transport.events)
    assert typed == "io"
    assert explicit == "config"


def test_failing_collection_still_sends_the_report(monkeypatch, caplog):
    monkeypatch.setenv(telemetry.DSN_ENV, FAKE_DSN)
    transport = FakeTransport()
    telemetry.init_error_reporting(transport=transport)

    def broken(run):
        raise RuntimeError(SECRET)

    monkeypatch.setattr(telemetry_context, "collect", broken)
    _raise_and_capture(KeyError("x"))

    [event] = transport.events
    assert event["tags"]["exception_chain"] == "KeyError"
    assert "context left out: RuntimeError" in caplog.text
    assert SECRET not in caplog.text


def test_client_options_release_is_product_at_version():
    from importlib.metadata import version

    assert telemetry._client_options(None)["release"] == "1cijferho@" + version(
        "eencijferho"
    )


def test_client_options_release_unknown_without_package(monkeypatch):
    from importlib import metadata

    def missing(_name):
        raise metadata.PackageNotFoundError

    monkeypatch.setattr(metadata, "version", missing)
    assert telemetry._client_options(None)["release"] == "1cijferho@unknown"
