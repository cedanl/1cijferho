# -----------------------------------------------------------------------------
# Organization: CEDA
# Original Author: CEDA
# Contributors: -
# License: MIT
# -----------------------------------------------------------------------------
"""Opt-in, data-free error reporting to GlitchTip (Sentry-compatible), #297.

Off unless the environment variable ``GLITCHTIP_DSN`` is set; ``GLITCHTIP_DISABLE=1``
turns it off again. ``GLITCHTIP_ENVIRONMENT`` (one of ``ENVIRONMENTS``, default
``DEFAULT_ENVIRONMENT``) names the environment. The optional package ``sentry-sdk`` (extra
``errors``) does the sending; without it nothing is reported.

An event carries only: the exception type, a message template (every quoted value,
number, path or code in the message is replaced by ``<…>``), the stack trace as
package-relative file names, function names and line numbers (no variables, no source
lines), the version, the environment and the OS and Python version, a fingerprint
(exception type, file and function), and the structural context of #299 as tags and
contexts: where (command or page, step, own error code, chain of exception types,
line number), setup (Python, OS, architecture, library versions, install method, CPU
and memory class, language), input shape (files per type, size, row and column
classes, encoding, layout year, options on/off), progress (duration class per step,
peak memory class, attempts) and the commit sha. Breadcrumbs are step names only.
:mod:`eencijferho.telemetry_context` holds the allowlist: every key and value shape
is fixed, everything else (server name, user, request, extra, other tags, contexts
and breadcrumb fields) is dropped by :func:`sanitize_event` before it leaves the
machine. The context is collected only inside ``before_send``; the hooks below
(:func:`start_run`, :func:`set_step`, …) do nothing while reporting is off.
"""

from __future__ import annotations

import logging
import os
import platform
import re
import sys
import sysconfig
import time
from typing import Any

logger = logging.getLogger(__name__)

DSN_ENV = "GLITCHTIP_DSN"
DISABLE_ENV = "GLITCHTIP_DISABLE"
ENVIRONMENT_ENV = "GLITCHTIP_ENVIRONMENT"
ENVIRONMENTS = ("lokaal", "test", "productie")
DEFAULT_ENVIRONMENT = "lokaal"
# Upper bounds in seconds: flushing pending events at exit, and one HTTP request. An
# unreachable GlitchTip may delay the tool by at most 2 seconds; 1 second each leaves
# margin for a slow machine (Windows retries a refused connection for about 2 seconds).
SHUTDOWN_TIMEOUT = 1
HTTP_TIMEOUT = 1

NOTICE = (
    "Foutmeldingen staan aan: bij een fout stuurt de tool technische foutgegevens "
    "(fouttype, foutsjabloon, stacktrace zonder variabelen, versie, commando en stap, "
    "besturingssysteem, bibliotheekversies, aantal bestanden per soort, opties aan/uit; "
    "groottes, aantallen rijen, geheugen en duur alleen in klassen) naar CEDA, "
    "zonder data, bestandsnamen, paden of gebruikersnaam. "
    f"Uitzetten: {DISABLE_ENV}=1 of {DSN_ENV} leeg laten."
)

MASK = "<…>"

_TRUE = {"1", "true", "yes", "ja", "on"}
# Top-level event keys that may leave the machine; every other key is dropped.
_EVENT_KEYS = {
    "event_id",
    "timestamp",
    "platform",
    "level",
    "logger",
    "release",
    "environment",
    "sdk",
    "exception",
    "logentry",
    "message",
    "contexts",
    "tags",
    "fingerprint",
    "breadcrumbs",
}
_FRAME_KEYS = ("filename", "function", "module", "lineno", "in_app")
_SAFE_IDENTIFIER = re.compile(r"[A-Za-z_][\w.]*\Z")
# A message token is kept only when it is a plain lower-case word (optionally with
# trailing punctuation or call parentheses), or a capitalised first word. Anything else
# (numbers, quoted values, paths, codes, names in capitals) becomes MASK.
_PLAIN_WORD = re.compile(r"[a-z]{1,20}(\(\))?[:,.;!?]?\Z")
_FIRST_WORD = re.compile(r"[A-Z][a-z]{1,20}[:,.;!?]?\Z")
# A logging placeholder (``%s``) is part of the template, not a value.
_PLACEHOLDER = re.compile(r"%[sdrfi][:,.;!?]?\Z")
_SPAN = re.compile(r"'[^']*'|\"[^\"]*\"|`[^`]*`|\[[^\]]*\]|\{[^}]*\}|\([^)]+\)")
_MAX_TEMPLATE_LEN = 300

_state: dict[str, bool | None] = {"result": None}
# Structural context of the current run (#299), filled by the hooks below only while
# reporting is active. Counts and sizes are stored as class labels; the input folder
# path stays in memory (to count files at event time) and is never sent.
_run: dict[str, Any] = {}


def is_enabled() -> bool:
    """True when a DSN is set and reporting is not switched off."""
    if not os.environ.get(DSN_ENV, "").strip():
        return False
    return os.environ.get(DISABLE_ENV, "").strip().lower() not in _TRUE


def is_active() -> bool:
    """True when :func:`init_error_reporting` turned reporting on in this process."""
    return bool(_state["result"])


def _environment(environment: str | None) -> str:
    value = environment or os.environ.get(ENVIRONMENT_ENV, "") or DEFAULT_ENVIRONMENT
    value = value.strip().lower()
    if value not in ENVIRONMENTS:
        logger.warning(
            "Unknown %s %r; using %r.",
            ENVIRONMENT_ENV,
            value,
            DEFAULT_ENVIRONMENT,
        )
        return DEFAULT_ENVIRONMENT
    return value


def _release() -> str:
    from importlib.metadata import PackageNotFoundError, version

    try:
        return f"1cijferho@{version('eencijferho')}"
    except PackageNotFoundError:
        return "1cijferho@unknown"


def _client_options(environment: str | None) -> dict[str, Any]:
    """The ``sentry_sdk.init`` options; separate so a test can assert them."""
    from sentry_sdk.integrations.atexit import AtexitIntegration
    from sentry_sdk.integrations.excepthook import ExcepthookIntegration
    from sentry_sdk.integrations.threading import ThreadingIntegration

    return {
        "dsn": os.environ.get(DSN_ENV, "").strip(),
        "release": _release(),
        "environment": _environment(environment),
        "send_default_pii": False,
        "include_local_variables": False,
        "include_source_context": False,
        "attach_stacktrace": False,
        "max_breadcrumbs": 0,
        "max_request_body_size": "never",
        "traces_sample_rate": 0,
        "server_name": "",
        "send_client_reports": False,
        "auto_session_tracking": False,
        "default_integrations": False,
        "auto_enabling_integrations": False,
        "integrations": [
            ExcepthookIntegration(),
            ThreadingIntegration(),
            # Flush pending events at exit within shutdown_timeout, without the SDK's
            # own "attempting to send" message on stderr.
            AtexitIntegration(callback=lambda pending, timeout: None),
        ],
        "shutdown_timeout": SHUTDOWN_TIMEOUT,
        "before_send": sanitize_event,
        "before_breadcrumb": lambda crumb, hint: None,
        "transport": _short_timeout_transport(),
    }


def _short_timeout_transport():
    """The SDK's HTTP transport with a request timeout of HTTP_TIMEOUT seconds."""
    from sentry_sdk.transport import HttpTransport

    class _ShortTimeoutTransport(HttpTransport):
        TIMEOUT = HTTP_TIMEOUT

    return _ShortTimeoutTransport


def init_error_reporting(
    environment: str | None = None, *, transport: Any = None
) -> bool:
    """Turn on error reporting when ``GLITCHTIP_DSN`` is set; return whether it is on.

    Idempotent: only the first call in a process initialises, later calls return the
    first result. Never raises: a missing ``sentry-sdk`` or a failing init means no
    reporting. ``transport`` replaces the HTTP transport (tests).
    """
    if _state["result"] is not None:
        return bool(_state["result"])
    _state["result"] = False
    if not is_enabled():
        return False
    try:
        import sentry_sdk
    except ImportError:
        logger.info("sentry-sdk is not installed (extra 'errors'); no error reporting.")
        return False
    try:
        options = _client_options(environment)
        if transport is not None:
            options["transport"] = transport
        sentry_sdk.init(**options)
    except Exception as e:  # catch-all: a broken SDK or DSN must never stop the tool
        logger.warning("Error reporting could not start: %s", type(e).__name__)
        return False
    _state["result"] = True
    return True


def capture_exception(exc: BaseException) -> None:
    """Report an exception the caller handles itself (Streamlit pages); never raises."""
    if not is_active():
        return
    try:
        import sentry_sdk

        sentry_sdk.capture_exception(exc)
    except Exception as e:  # catch-all: reporting must never break error handling
        logger.warning("Error report could not be sent: %s", type(e).__name__)


# --- structural context hooks (#299): each is a no-op while reporting is off --------


def start_run(
    command: str | None = None,
    *,
    page: str | None = None,
    options: Any = None,
    input_dir: str | None = None,
) -> None:
    """Start the context of a run: CLI command or Streamlit page, options, input folder.

    ``options`` (e.g. ``vars(args)``) is reduced to on/off per known option; its values
    are not kept. Counts the attempts in this process.
    """
    if not is_active():
        return
    from eencijferho import telemetry_context

    attempts = _run.get("attempts", 0) + 1
    layout_year = (options or {}).get("layout_year")
    _run.clear()
    _run.update(
        attempts=attempts,
        command=command,
        page=page,
        flags=telemetry_context.flags(options),
        layout_year=layout_year if isinstance(layout_year, int) else None,
        input_dir=input_dir,
        steps=[],
        durations={},
    )


def set_step(name: str) -> None:
    """Mark the start of a step; the previous step gets its duration class."""
    if not is_active():
        return
    from eencijferho import telemetry_context

    now = time.monotonic()
    previous, started = _run.get("step"), _run.get("step_start")
    if previous is not None and started is not None:
        _run.setdefault("durations", {})[previous] = telemetry_context.duration_class(
            now - started
        )
    _run["step"], _run["step_start"] = name, now
    _run.setdefault("steps", []).append(name)
    del _run["steps"][: -telemetry_context.MAX_BREADCRUMBS]


def set_error_code(code: str) -> None:
    """Set the own error category of the coming report (one of ``ERROR_CODES``)."""
    if is_active():
        _run["error_code"] = code


def note_encoding(encoding: str) -> None:
    """Remember the encoding a file description was read with."""
    if is_active():
        _run["encoding"] = encoding


def note_table_shape(rows: int, columns: int) -> None:
    """Remember the largest row and column class seen; the exact counts are not kept."""
    if not is_active():
        return
    from eencijferho import telemetry_context

    for key, value in (("rows", rows), ("columns", columns)):
        label = telemetry_context.size_class(value)
        if _run.get(key) is None or _class_rank(label) > _class_rank(_run[key]):
            _run[key] = label


def _class_rank(label: str) -> int:
    return -1 if label == "0" else int(label.removeprefix("10^"))


def message_template(message: str) -> str:
    """Reduce a message to its fixed words; every other token becomes ``<…>``.

    Keeps lower-case words (and a capitalised first word), so ``invalid literal for
    int() with base 10: 'GEHEIM'`` becomes ``invalid literal for int() with base <…>``.
    """
    # A quoted or bracketed span is a value as a whole, also when it holds plain words.
    text = _SPAN.sub(f" {MASK} ", str(message))
    tokens: list[str] = []
    for index, token in enumerate(text.split()):
        keep = (
            _PLAIN_WORD.match(token)
            or _PLACEHOLDER.match(token)
            or (index == 0 and _FIRST_WORD.match(token))
        )
        word = token if keep else MASK
        if word == MASK and tokens and tokens[-1] == MASK:
            continue
        tokens.append(word)
    return " ".join(tokens)[:_MAX_TEMPLATE_LEN]


def _stdlib_dirs() -> list[str]:
    dirs = []
    for key in ("stdlib", "platstdlib"):
        path = sysconfig.get_paths().get(key)
        if path:
            dirs.append(path.replace("\\", "/").rstrip("/") + "/")
    return dirs


def relative_path(path: str) -> str:
    """A frame's file path relative to its package or source root, never absolute.

    ``/home/jan/1cijferho/src/eencijferho/core/x.py`` → ``eencijferho/core/x.py``;
    ``…/site-packages/polars/io.py`` → ``polars/io.py``; ``…/src/frontend/a.py`` →
    ``frontend/a.py``; a stdlib file is relative to the stdlib; anything else keeps
    only its file name.
    """
    norm = str(path).replace("\\", "/")
    if norm.startswith("<"):  # "<string>", "<frozen runpy>"
        return (
            norm
            if _SAFE_IDENTIFIER.match(norm.strip("<>").replace(" ", "_"))
            else "<…>"
        )
    for marker in ("/site-packages/", "/dist-packages/"):
        if marker in norm:
            return norm.rsplit(marker, 1)[1]
    if "/eencijferho/" in norm:
        return "eencijferho/" + norm.rsplit("/eencijferho/", 1)[1]
    if "/src/" in norm:
        return norm.rsplit("/src/", 1)[1]
    for stdlib in _stdlib_dirs():
        if norm.startswith(stdlib):
            return norm[len(stdlib) :]
    return norm.rsplit("/", 1)[-1]


def _clean_frame(frame: dict[str, Any]) -> dict[str, Any]:
    clean = {key: frame[key] for key in _FRAME_KEYS if key in frame}
    source = frame.get("abs_path") or frame.get("filename")
    if source:
        clean["filename"] = relative_path(source)
    module = clean.get("module")
    if module is not None and not _SAFE_IDENTIFIER.match(str(module)):
        del clean["module"]
    function = clean.get("function")
    if function is not None and not _SAFE_IDENTIFIER.match(str(function).strip("<>")):
        clean["function"] = MASK
    return clean


def _clean_stacktrace(stacktrace: Any) -> dict[str, Any] | None:
    if not isinstance(stacktrace, dict):
        return None
    frames = [
        _clean_frame(f) for f in stacktrace.get("frames") or [] if isinstance(f, dict)
    ]
    return {"frames": frames}


def _clean_exception(exception: dict[str, Any]) -> dict[str, Any]:
    values = []
    for value in exception.get("values") or []:
        if not isinstance(value, dict):
            continue
        clean: dict[str, Any] = {}
        for key in ("type", "module"):
            if isinstance(value.get(key), str) and _SAFE_IDENTIFIER.match(value[key]):
                clean[key] = value[key]
        if value.get("value") is not None:
            clean["value"] = message_template(value["value"])
        stacktrace = _clean_stacktrace(value.get("stacktrace"))
        if stacktrace is not None:
            clean["stacktrace"] = stacktrace
        mechanism = value.get("mechanism")
        if isinstance(mechanism, dict):
            clean["mechanism"] = {
                k: mechanism[k] for k in ("type", "handled") if k in mechanism
            }
        values.append(clean)
    return {"values": values}


_RUNTIME_VERSION = re.compile(r"\d{1,2}\.\d{1,3}\.\d{1,3}[\w.+]{0,20}\Z")
_OS_RELEASE = re.compile(r"[\w.+-]{1,40}\Z")


def _clean_contexts(contexts: Any) -> dict[str, Any]:
    """The ``os`` and ``runtime`` contexts, from this machine or validated."""
    runtime = contexts.get("runtime", {}) if isinstance(contexts, dict) else {}
    runtime = runtime if isinstance(runtime, dict) else {}
    name, version = runtime.get("name"), runtime.get("version")
    os_context = {"name": platform.system()}
    if _OS_RELEASE.match(platform.release()):
        os_context["version"] = platform.release()
    return {
        "os": os_context,
        "runtime": {
            "name": name
            if isinstance(name, str) and _SAFE_IDENTIFIER.match(name)
            else platform.python_implementation(),
            "version": version
            if isinstance(version, str) and _RUNTIME_VERSION.match(version)
            else platform.python_version(),
        },
    }


def _add_structural_context(
    clean: dict[str, Any], event: dict[str, Any], hint: Any
) -> None:
    """Tags, contexts, fingerprint and breadcrumbs from the allowlist (#299)."""
    from eencijferho import telemetry_context as tc

    collected: dict[str, Any] = {}
    if is_active():
        try:
            collected = tc.collect(_run)
        except Exception as e:  # catch-all: the report goes out without the context
            logger.warning("Error report context left out: %s", type(e).__name__)
    # Later sources win: an explicit set_error_code over the one from the type.
    fields = tc.filter_fields(
        event.get("tags"),
        tc.incoming_context_fields(event.get("contexts")),
        tc.exception_fields(clean.get("exception"), hint),
        collected,
    )
    if fields:
        clean["tags"] = fields
    else:
        clean.pop("tags", None)
    clean["contexts"] = {
        **_clean_contexts(event.get("contexts")),
        **tc.group_fields(fields),
    }
    group_key = tc.fingerprint(clean.get("exception"))
    if group_key:
        clean["fingerprint"] = group_key
    else:
        clean.pop("fingerprint", None)
    steps = _run.get("steps", []) if is_active() else []
    crumbs = tc.clean_breadcrumbs(event.get("breadcrumbs"), steps)
    if crumbs:
        clean["breadcrumbs"] = {"values": crumbs}
    else:
        clean.pop("breadcrumbs", None)


def sanitize_event(event: dict[str, Any], hint: Any = None) -> dict[str, Any] | None:
    """``before_send``: keep only the data-free fields of an event (see module doc)."""
    try:
        clean = {key: event[key] for key in _EVENT_KEYS if key in event}
        if "exception" in clean:
            clean["exception"] = _clean_exception(clean["exception"])
        logentry = clean.pop("logentry", None)
        if isinstance(logentry, dict) and logentry.get("message"):
            # The template, not the formatted text with its parameters.
            clean["logentry"] = {"message": message_template(logentry["message"])}
        if isinstance(clean.get("message"), str):
            clean["message"] = message_template(clean["message"])
        else:
            clean.pop("message", None)
        _add_structural_context(clean, event, hint)
        return clean
    except (
        Exception
    ) as e:  # catch-all: an event we cannot clean is dropped, never sent raw
        logger.warning(
            "Error report dropped, could not be cleaned: %s", type(e).__name__
        )
        return None


def _reset_for_tests() -> None:
    """Forget the init result and the run context, close the SDK client (tests only)."""
    _state["result"] = None
    _run.clear()
    get_client = getattr(sys.modules.get("sentry_sdk"), "get_client", None)
    if get_client is not None:
        get_client().close()
