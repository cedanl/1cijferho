# -----------------------------------------------------------------------------
# Organization: CEDA
# Original Author: CEDA
# Contributors: -
# License: MIT
# -----------------------------------------------------------------------------
"""Structural debug context for error reports (#299), and its allowlist.

Imported lazily by :mod:`eencijferho.telemetry`, only while error reporting is on:
nothing here runs at import time of the tool or when reporting is off.

Every field that may leave the machine is a fixed key in :data:`FIELDS`, with a
validator for its value: a fixed vocabulary, a class label (``10^3``, ``<1s``,
``2-4GB``) or a narrow pattern (a version, a year, a line number). A value that fails
its validator is dropped, and so is every key that is not in :data:`FIELDS`. Counts,
sizes, memory and durations pass through the class helpers (:func:`size_class`,
:func:`duration_class`, :func:`memory_class`, :func:`cpu_class`) before they are
stored, so an exact number never reaches an event.
"""

from __future__ import annotations

import locale
import math
import os
import platform
import re
import sys
import time
from collections.abc import Callable, Mapping
from typing import Any

# --- vocabularies -------------------------------------------------------------------

COMMANDS = (
    "extract",
    "validate",
    "decode",
    "enrich",
    "convert",
    "pipeline",
    "validate-output",
)
PAGES = ("extract_metadata", "validate_metadata", "turbo_convert")
STEPS = (
    "extract",
    "validate",
    "match",
    "convert",
    "decode",
    "check",
    "translate_bsn",
    "finalize",
    "enrich",
    "validate_output",
)
ERROR_CODES = ("encoding", "layout", "io", "memory", "data", "config", "internal")
# CLI options reported as on/off only (argparse dest names); their values never.
FLAGS = (
    "debug",
    "skip_decode",
    "skip_enrich",
    "skip_parquet",
    "skip_snake_case",
    "skip_ev",
    "skip_vakhavw",
    "decode_columns",
    "enrich_variables",
    "bsn_mapping_file",
    "preset",
    "fail_on_empty_output",
    "strict",
    "layout_year",
)
FILE_TYPES = ("description", "dec", "ev", "vakhavw", "asc", "csv", "parquet", "other")
LIBRARIES = ("polars", "pandas", "streamlit", "sentry-sdk")
INSTALL_METHODS = ("pip", "uv", "docker", "exe", "unknown")
ENCODINGS = ("utf-8", "utf-8-sig", "latin-1")
OS_NAMES = ("Linux", "Windows", "Darwin", "other")
ARCHITECTURES = ("x86_64", "amd64", "arm64", "aarch64", "x86", "i686", "other")
DURATIONS = ("<1s", "1-10s", "10-60s", "1-10min", "10-60min", ">=1h")
CPU_CLASSES = ("1", "2", "3-4", "5-8", "9-16", "17-32", "33+")
ON_OFF = ("on", "off")

# Exception type → own error category; the first match along the chain wins.
_ERROR_CATEGORY = {
    "DescriptionEncodingError": "encoding",
    "UnicodeError": "encoding",
    "UnicodeDecodeError": "encoding",
    "UnicodeEncodeError": "encoding",
    "LayoutMatchError": "layout",
    "MatchLogNotCompletedError": "layout",
    "FileNotFoundError": "io",
    "FileExistsError": "io",
    "PermissionError": "io",
    "IsADirectoryError": "io",
    "NotADirectoryError": "io",
    "OSError": "io",
    "MemoryError": "memory",
    "ComputeError": "data",
    "SchemaError": "data",
    "ShapeError": "data",
    "ColumnNotFoundError": "data",
    "InvalidOperationError": "data",
    "NoDataError": "data",
    "ParserError": "data",
    "EmptyDataError": "data",
}

# --- class helpers --------------------------------------------------------------------


def size_class(n: float) -> str:
    """Power-of-ten class of a count or size: ``0``, ``10^0`` (1-9), ``10^3`` (1000-9999)."""
    if n is None or n <= 0:
        return "0"
    return f"10^{min(int(math.log10(n)), 99)}"


def count_label(n: int) -> str:
    """A small count (files per type): exact up to 99, else ``100+``."""
    return str(n) if 0 <= n < 100 else "100+"


def duration_class(seconds: float) -> str:
    """Duration class: ``<1s``, ``1-10s``, ``10-60s``, ``1-10min``, ``10-60min``, ``>=1h``."""
    for bound, label in ((1, "<1s"), (10, "1-10s"), (60, "10-60s"), (600, "1-10min")):
        if seconds < bound:
            return label
    return "10-60min" if seconds < 3600 else ">=1h"


def memory_class(n_bytes: float) -> str:
    """Memory class in powers of two: ``<64MB``, ``256-512MB``, ``8-16GB``, ``>=1TB``."""
    mb = n_bytes / 2**20
    if mb < 64:
        return "<64MB"
    low = 2 ** int(math.log2(mb))
    if low < 1024:
        return f"{low}-{2 * low}MB"
    if low >= 2**20:
        return ">=1TB"
    return f"{low // 1024}-{2 * low // 1024}GB"


def cpu_class(n: int | None) -> str | None:
    """CPU count class, one of :data:`CPU_CLASSES`."""
    if not n or n < 1:
        return None
    for bound, label in ((1, "1"), (2, "2"), (4, "3-4"), (8, "5-8"), (16, "9-16")):
        if n <= bound:
            return label
    return "17-32" if n <= 32 else "33+"


# --- the allowlist --------------------------------------------------------------------

_SIZE = re.compile(r"(0|10\^\d{1,2})\Z")
_COUNT = re.compile(r"(\d{1,2}|100\+)\Z")
_MEMORY = re.compile(r"(<64MB|\d{2,3}-\d{3,4}MB|\d{1,3}-\d{1,4}GB|>=1TB)\Z")
_VERSION = re.compile(r"\d{1,4}(\.\d{1,4}){0,3}((a|b|rc|\.post|\.dev)\d{1,4})?\Z")
_OS_VERSION = re.compile(r"[\w.+-]{1,40}\Z")
_LINE = re.compile(r"[1-9]\d{0,5}\Z")
_SHA = re.compile(r"([0-9a-f]{7,40}|unknown)\Z")
_LANGUAGE = re.compile(r"([a-z]{2}|unknown)\Z")
_TYPE_NAME = re.compile(r"[A-Za-z_]\w{0,63}\Z")
_ATTEMPTS = re.compile(r"([1-9]|10\+)\Z")
CHAIN_SEPARATOR = " < "
MAX_CHAIN = 5


def _one_of(values: tuple[str, ...]) -> Callable[[str], bool]:
    return lambda value: value in values


def _pattern(regex: re.Pattern[str]) -> Callable[[str], bool]:
    return lambda value: bool(regex.match(value))


def _year(value: str) -> bool:
    return bool(re.fullmatch(r"\d{4}", value)) and 1990 <= int(value) <= 2100


def _chain(value: str) -> bool:
    parts = value.split(CHAIN_SEPARATOR)
    return len(parts) <= MAX_CHAIN and all(_TYPE_NAME.match(p) for p in parts)


# key → (context group, validator). Tags and contexts carry the same keys and values.
FIELDS: dict[str, tuple[str, Callable[[str], bool]]] = {
    # where
    "command": ("where", _one_of(COMMANDS)),
    "page": ("where", _one_of(PAGES)),
    "step": ("where", _one_of(STEPS)),
    "error_code": ("where", _one_of(ERROR_CODES)),
    "exception_chain": ("where", _chain),
    "line": ("where", _pattern(_LINE)),
    # environment
    "python": ("setup", _pattern(_VERSION)),
    "os": ("setup", _one_of(OS_NAMES)),
    "os_version": ("setup", _pattern(_OS_VERSION)),
    "arch": ("setup", _one_of(ARCHITECTURES)),
    **{f"lib.{name}": ("setup", _pattern(_VERSION)) for name in LIBRARIES},
    "install": ("setup", _one_of(INSTALL_METHODS)),
    "cpu": ("setup", _one_of(CPU_CLASSES)),
    "memory": ("setup", _pattern(_MEMORY)),
    "language": ("setup", _pattern(_LANGUAGE)),
    # input shape
    **{f"files.{kind}": ("input", _pattern(_COUNT)) for kind in FILE_TYPES},
    "input_size": ("input", _pattern(_SIZE)),
    "rows": ("input", _pattern(_SIZE)),
    "columns": ("input", _pattern(_SIZE)),
    "encoding": ("input", _one_of(ENCODINGS)),
    "layout_year": ("input", _year),
    **{f"flag.{name}": ("input", _one_of(ON_OFF)) for name in FLAGS},
    # progress
    **{f"duration.{step}": ("progress", _one_of(DURATIONS)) for step in STEPS},
    "peak_memory": ("progress", _pattern(_MEMORY)),
    "attempts": ("progress", _pattern(_ATTEMPTS)),
    # build
    "commit": ("build", _pattern(_SHA)),
}
CONTEXT_GROUPS = ("where", "setup", "input", "progress", "build")


def allowed(key: Any, value: Any) -> str | None:
    """The value as a string when key and value pass the allowlist, else None."""
    if not isinstance(key, str) or key not in FIELDS:
        return None
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        return None
    text = str(value)
    return text if FIELDS[key][1](text) else None


def filter_fields(*sources: Any) -> dict[str, str]:
    """Merge flat key → value mappings, keeping only allowlisted pairs (later wins)."""
    clean: dict[str, str] = {}
    for source in sources:
        if not isinstance(source, Mapping):
            continue
        for key, value in source.items():
            text = allowed(key, value)
            if text is not None:
                clean[key] = text
    return clean


def incoming_context_fields(contexts: Any) -> dict[str, str]:
    """The allowlisted fields already in an event's own context groups."""
    flat: dict[str, Any] = {}
    if isinstance(contexts, Mapping):
        for group in CONTEXT_GROUPS:
            values = contexts.get(group)
            if isinstance(values, Mapping):
                flat.update(
                    {
                        k: v
                        for k, v in values.items()
                        if FIELDS.get(k, ("",))[0] == group
                    }
                )
    return filter_fields(flat)


def group_fields(fields: Mapping[str, str]) -> dict[str, dict[str, str]]:
    """Flat fields as context groups (``where``, ``setup``, ``input``, …)."""
    groups: dict[str, dict[str, str]] = {}
    for key, value in fields.items():
        groups.setdefault(FIELDS[key][0], {})[key] = value
    return groups


# --- breadcrumbs ------------------------------------------------------------------------

MAX_BREADCRUMBS = 20


def step_breadcrumb(step: Any) -> dict[str, str] | None:
    """A breadcrumb for a step: category ``step`` and the step name, nothing else."""
    if step not in STEPS:
        return None
    return {"type": "default", "category": "step", "level": "info", "message": step}


def clean_breadcrumbs(breadcrumbs: Any, steps: list[str]) -> list[dict[str, str]]:
    """Incoming breadcrumbs that are step names, then the run's own steps."""
    incoming = breadcrumbs.get("values") if isinstance(breadcrumbs, Mapping) else None
    names = [
        crumb.get("message")
        for crumb in incoming or []
        if isinstance(crumb, Mapping) and crumb.get("category") == "step"
    ]
    crumbs = [step_breadcrumb(name) for name in [*names, *steps]]
    return [c for c in crumbs if c is not None][-MAX_BREADCRUMBS:]


# --- derived from the exception -----------------------------------------------------------

_APP_PREFIXES = ("eencijferho/", "frontend/")


def _app_frame(value: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """The last frame in the tool's own code, else the last frame."""
    stacktrace = value.get("stacktrace")
    frames = stacktrace.get("frames") if isinstance(stacktrace, Mapping) else None
    frames = [f for f in frames or [] if isinstance(f, Mapping)]
    for frame in reversed(frames):
        filename = str(frame.get("filename", ""))
        if filename.startswith(_APP_PREFIXES) or filename == "main.py":
            return frame
    return frames[-1] if frames else None


def _main_exception(exception: Any) -> Mapping[str, Any] | None:
    values = exception.get("values") if isinstance(exception, Mapping) else None
    values = [v for v in values or [] if isinstance(v, Mapping)]
    return values[-1] if values else None


def fingerprint(exception: Any) -> list[str] | None:
    """Grouping key: exception type and code location (file and function), no message.

    ``exception`` is the already cleaned ``exception`` of an event (package-relative
    file names), so two events with the same cause but other messages group together.
    """
    value = _main_exception(exception)
    if value is None or not value.get("type"):
        return None
    frame = _app_frame(value)
    if frame is None:
        return [str(value["type"])]
    return [
        str(value["type"]),
        f"{frame.get('filename') or '?'}:{frame.get('function') or '?'}",
    ]


def failing_line(exception: Any) -> int | None:
    """Line number of the failing frame in the tool's own code."""
    value = _main_exception(exception)
    frame = _app_frame(value) if value is not None else None
    lineno = frame.get("lineno") if frame is not None else None
    return lineno if isinstance(lineno, int) and not isinstance(lineno, bool) else None


def exception_types(exc: BaseException | None) -> list[str]:
    """Types along ``__cause__``/``__context__``, outermost first; types only."""
    names: list[str] = []
    seen: set[int] = set()
    while exc is not None and len(names) < MAX_CHAIN and id(exc) not in seen:
        seen.add(id(exc))
        names.append(type(exc).__name__)
        exc = exc.__cause__ or (None if exc.__suppress_context__ else exc.__context__)
    return names


def _types_from_event(exception: Any) -> list[str]:
    values = exception.get("values") if isinstance(exception, Mapping) else None
    names = [v.get("type") for v in values or [] if isinstance(v, Mapping)]
    return [str(n) for n in reversed(names) if n][:MAX_CHAIN]


def error_code(types: list[str]) -> str:
    """Own error category of a chain of exception types (first known one wins)."""
    for name in types:
        if name in _ERROR_CATEGORY:
            return _ERROR_CATEGORY[name]
    return "internal"


def exception_fields(exception: Any, hint: Any) -> dict[str, Any]:
    """Chain of types, own error code and failing line, from the exception alone."""
    exc_info = hint.get("exc_info") if isinstance(hint, Mapping) else None
    exc = exc_info[1] if isinstance(exc_info, tuple) and len(exc_info) == 3 else None
    types = exception_types(exc) if isinstance(exc, BaseException) else []
    types = [t for t in types if _TYPE_NAME.match(t)] or _types_from_event(exception)
    fields: dict[str, Any] = {}
    if types:
        fields["exception_chain"] = CHAIN_SEPARATOR.join(types)
        fields["error_code"] = error_code(types)
    line = failing_line(exception)
    if line is not None:
        fields["line"] = line
    return fields


# --- collected at event time, only while reporting is on -----------------------------------


def _library_versions() -> dict[str, str]:
    from importlib.metadata import PackageNotFoundError, version

    versions = {}
    for name in LIBRARIES:
        try:
            versions[f"lib.{name}"] = version(name)
        except PackageNotFoundError:
            continue
    return versions


def install_method() -> str:
    """How the tool was installed: ``exe``, ``docker``, ``uv``, ``pip`` or ``unknown``."""
    if getattr(sys, "frozen", False):
        return "exe"
    if os.path.exists("/.dockerenv") or os.environ.get("container"):
        return "docker"
    from importlib.metadata import PackageNotFoundError, distribution

    try:
        installer = distribution("eencijferho").read_text("INSTALLER") or ""
    except PackageNotFoundError:
        return "unknown"
    installer = installer.strip().lower()
    return installer if installer in ("pip", "uv") else "unknown"


def _architecture() -> str:
    machine = platform.machine().lower()
    if machine in ARCHITECTURES:
        return machine
    return {"i386": "x86", "armv8": "arm64"}.get(machine, "other")


def _os_name() -> str:
    name = platform.system()
    return name if name in OS_NAMES else "other"


def language() -> str:
    """Two-letter language code of the system (``nl``, ``en``), else ``unknown``."""
    candidates = [os.environ.get(k, "") for k in ("LC_ALL", "LC_MESSAGES", "LANG")]
    try:
        candidates.append(locale.getlocale()[0] or "")
    except ValueError:
        pass
    for candidate in candidates:
        match = re.match(r"([a-z]{2})([_.@-]|\Z)", candidate.lower())
        if match:
            return match.group(1)
    return "unknown"


def _total_memory() -> int | None:
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (AttributeError, ValueError, OSError):
        return None  # Windows has no sysconf: the class is left out


def peak_memory() -> int | None:
    """Peak resident memory of this process in bytes (POSIX); None on Windows."""
    try:
        import resource
    except ImportError:
        return None
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak if sys.platform == "darwin" else peak * 1024


def commit_sha() -> str:
    """Commit sha from ``GIT_COMMIT`` or ``COMMIT_SHA``, else ``unknown``."""
    for name in ("GIT_COMMIT", "COMMIT_SHA"):
        value = os.environ.get(name, "").strip().lower()
        if _SHA.match(value):
            return value
    return "unknown"


def environment_fields() -> dict[str, Any]:
    """Python, OS, architecture, library versions, install method, CPU, memory, language."""
    fields: dict[str, Any] = {
        "python": platform.python_version(),
        "os": _os_name(),
        "os_version": platform.release(),
        "arch": _architecture(),
        "install": install_method(),
        "language": language(),
        "commit": commit_sha(),
        **_library_versions(),
    }
    cpu = cpu_class(os.cpu_count())
    if cpu is not None:
        fields["cpu"] = cpu
    total = _total_memory()
    if total:
        fields["memory"] = memory_class(total)
    return fields


def file_type(name: str) -> str:
    """Fixed category of an input file name (the name itself is never kept)."""
    lower = name.lower()
    if lower.startswith("bestandsbeschrijving") and lower.endswith(".txt"):
        return "description"
    if lower.startswith("dec_"):
        return "dec"
    if lower.startswith("ev"):
        return "ev"
    if lower.startswith("vakhavw"):
        return "vakhavw"
    for suffix in ("asc", "csv", "parquet"):
        if lower.endswith(f".{suffix}"):
            return suffix
    return "other"


_MAX_SCANNED = 5000
_YEAR_IN_NAME = re.compile(r"(?<!\d)(\d{4})(?!\d)")


def _resolve_input_dir(input_dir: str) -> str | None:
    """The input folder on local disk (as the disk backend resolves it), else None."""
    from eencijferho.io.config import StorageConfig

    config = StorageConfig.from_env()
    if config.backend != "disk":
        return None
    path = os.path.join(config.disk_base_path, input_dir)
    return path if os.path.isdir(path) else None


def _estimated_rows(path: str, size: int) -> int | None:
    """Rows of a fixed-width file: its size divided by the length of its first line."""
    with open(path, "rb") as handle:
        first = handle.readline(1_000_000)
    return size // len(first) if first else None


def input_fields(input_dir: str | None) -> dict[str, Any]:
    """Counts per file type, size class, layout year and estimated rows of the input."""
    path = _resolve_input_dir(input_dir) if input_dir else None
    if path is None:
        return {}
    counts = dict.fromkeys(FILE_TYPES, 0)
    total = 0
    years: list[int] = []
    largest: tuple[int, str | None] = (0, None)
    with os.scandir(path) as entries:
        for index, entry in enumerate(entries):
            if index >= _MAX_SCANNED:
                break
            if not entry.is_file():
                continue
            kind = file_type(entry.name)
            size = entry.stat().st_size
            counts[kind] += 1
            total += size
            if kind == "description":
                years += [int(y) for y in _YEAR_IN_NAME.findall(entry.name)]
            elif kind in ("ev", "vakhavw", "asc") and size > largest[0]:
                largest = (size, entry.path)
    fields: dict[str, Any] = {
        f"files.{kind}": count_label(n) for kind, n in counts.items() if n
    }
    fields["input_size"] = size_class(total)
    years = [y for y in years if 1990 <= y <= 2100]
    if years:
        fields["layout_year"] = str(max(years))
    if largest[1] is not None:
        rows = _estimated_rows(largest[1], largest[0])
        if rows is not None:
            fields["rows"] = size_class(rows)
    return fields


def run_fields(run: Mapping[str, Any]) -> dict[str, Any]:
    """Fields kept by the hooks of :mod:`eencijferho.telemetry` during the run."""
    fields: dict[str, Any] = {}
    for key in ("command", "page", "step", "encoding", "rows", "columns", "error_code"):
        if run.get(key) is not None:
            fields[key] = run[key]
    for name, on in (run.get("flags") or {}).items():
        fields[f"flag.{name}"] = "on" if on else "off"
    if run.get("layout_year") is not None:
        fields["layout_year"] = str(run["layout_year"])
    attempts = run.get("attempts")
    if attempts:
        fields["attempts"] = str(attempts) if attempts < 10 else "10+"
    for step, label in (run.get("durations") or {}).items():
        fields[f"duration.{step}"] = label
    if run.get("step") is not None and run.get("step_start") is not None:
        elapsed = time.monotonic() - run["step_start"]
        fields[f"duration.{run['step']}"] = duration_class(elapsed)
    return fields


def flags(options: Mapping[str, Any] | None) -> dict[str, bool]:
    """Command options as on/off only: a value that is not None/False counts as on."""
    if not options:
        return {}
    return {
        name: options[name] not in (None, False) for name in FLAGS if name in options
    }


def collect(run: Mapping[str, Any]) -> dict[str, Any]:
    """Everything this module adds to an event, before the allowlist filters it.

    Runs only inside ``before_send`` while reporting is on (see
    :func:`eencijferho.telemetry.sanitize_event`).
    """
    fields = environment_fields()
    try:
        fields.update(input_fields(run.get("input_dir")))
    except OSError:
        pass  # an unreadable input folder only means no input shape
    peak = peak_memory()
    if peak:
        fields["peak_memory"] = memory_class(peak)
    # The run's own values (rows from the converter, an explicit layout year) win.
    fields.update(run_fields(run))
    return fields
