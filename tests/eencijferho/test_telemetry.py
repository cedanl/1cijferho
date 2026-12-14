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

from eencijferho import cli, telemetry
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
    assert event["release"] == version("eencijferho")
    assert event["release"] == (REPO / "VERSION").read_text().strip().removeprefix("v")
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
    assert set(event["contexts"]) == {"os", "runtime"}
    for key in (
        "server_name",
        "user",
        "request",
        "extra",
        "tags",
        "breadcrumbs",
        "modules",
    ):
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
    }
    assert clean["logentry"] == {"message": "Bestand %s mislukt"}
    assert set(clean["contexts"]) == {"os", "runtime"}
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
