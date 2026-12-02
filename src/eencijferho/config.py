# -----------------------------------------------------------------------------
# Organization: CEDA
# Original Author: Ash Sewnandan
# Contributors: -
# License: MIT
# -----------------------------------------------------------------------------
"""
Standalone configuration for the eencijferho package.
No Streamlit dependency - safe to use in any Python environment.
"""

import os
from dataclasses import dataclass, field


def validate_safe_path(path: str, base_dir: str = ".") -> str:
    """Validate that path is within base_dir to prevent path traversal attacks."""
    real_path = os.path.realpath(path)
    real_base = os.path.realpath(base_dir)

    if not real_path.startswith(real_base + os.sep) and real_path != real_base:
        raise ValueError(f"Path traversal attempt detected: {path}")
    return path


@dataclass
class OutputConfig:
    """Controls which output variants the pipeline produces.

    Attributes:
        variants: Which decoded variants to create. Supported values:
            ``"decoded"`` (Dec-only substitution) and ``"enriched"``
            (Dec + variable_metadata label substitution).
        formats: Extra output formats. ``"parquet"`` compresses each CSV
            to a Parquet file.
        encrypt: Reserved for future use. Currently ignored by the pipeline.
        column_casing: Header style applied to all output CSV/Parquet files.
            ``"snake_case"`` converts headers to snake_case; ``"none"``
            leaves headers unchanged.
        convert_ev: When True (default), EV main data files are converted
            from fixed-width to CSV.
        convert_vakhavw: When True (default), VAKHAVW main data files are
            converted from fixed-width to CSV.
        decode_columns: Column names to decode via Dec_* lookup tables.
            ``None`` decodes all available columns.
        enrich_variables: Variable names to enrich via variable_metadata labels.
            ``None`` enriches all available variables.
        bsn_mapping_file: Local path to a CSV or Parquet file provided by the
            institution, containing a burgerservicenummer → local student ID
            mapping.  When ``None`` (default) the translation step is skipped.
            The file must be a local path regardless of the active storage backend.
        bsn_mapping_right_on: Column name in the mapping file for the
            burgerservicenummer (default: ``"burgerservicenummer"``).
        bsn_mapping_id_col: Column name in the mapping file for the local student
            ID, which is also used as the output column name
            (default: ``"studentnummer"``).

    Example — CSV-only, no header rename::

        OutputConfig(variants=["decoded"], formats=[], column_casing="none")
    """

    variants: list[str] = field(default_factory=lambda: ["decoded", "enriched"])
    formats: list[str] = field(default_factory=lambda: ["parquet"])
    encrypt: bool = False
    column_casing: str = "snake_case"
    convert_ev: bool = True
    convert_vakhavw: bool = True
    decode_columns: list[str] | None = None
    enrich_variables: list[str] | None = None
    bsn_mapping_file: str | None = None
    bsn_mapping_right_on: str = "burgerservicenummer"
    bsn_mapping_id_col: str = "studentnummer"

    def __post_init__(self) -> None:
        valid_variants = frozenset({"decoded", "enriched"})
        valid_formats = frozenset({"parquet"})
        valid_casing = frozenset({"snake_case", "none"})

        invalid_variants = set(self.variants) - valid_variants
        if invalid_variants:
            raise ValueError(
                f"Ongeldige variants: {invalid_variants}. Toegestaan: {valid_variants}"
            )

        if "enriched" in self.variants and "decoded" not in self.variants:
            raise ValueError("'enriched' vereist dat 'decoded' ook in variants staat.")

        invalid_formats = set(self.formats) - valid_formats
        if invalid_formats:
            raise ValueError(
                f"Ongeldige formats: {invalid_formats}. Toegestaan: {valid_formats}"
            )

        if self.column_casing not in valid_casing:
            raise ValueError(
                f"Ongeldige column_casing: '{self.column_casing}'. Toegestaan: {valid_casing}"
            )

        if self.bsn_mapping_file is not None:
            if not self.bsn_mapping_right_on:
                raise ValueError("bsn_mapping_right_on mag niet leeg zijn.")
            if not self.bsn_mapping_id_col:
                raise ValueError("bsn_mapping_id_col mag niet leeg zijn.")


# Output file suffixes (used across multiple modules)
DECODED_SUFFIX: str = "_decoded.csv"
ENRICHED_SUFFIX: str = "_enriched.csv"

# Column headings of a layout table in a DUO bestandsbeschrijving, also the
# column names of the Excel layout files the extractor writes.
START_POSITION_HEADER: str = "Startpositie"
FIELD_WIDTH_HEADER: str = "Aantal posities"

# DUO column names as they appear in raw output files (before snake_case conversion).
# Centralised here so translator and any future code share one source of truth.
DUO_PGN_COLUMN: str = "Persoonsgebonden nummer"
DUO_BSN_COLUMN: str = "Burgerservicenummer"
DUO_ONDERWIJSNUMMER_COLUMN: str = "Onderwijsnummer"

# Default demo mode
DEFAULT_DEMO_MODE: bool = True

# Single source of truth for the data root directory
DATA_DIR: str = "data"

# Directory constants (based on default demo mode)
INPUT_DIR: str = (
    f"{DATA_DIR}/01-input/DEMO" if DEFAULT_DEMO_MODE else f"{DATA_DIR}/01-input"
)
OUTPUT_DIR: str = (
    f"{DATA_DIR}/02-output/DEMO" if DEFAULT_DEMO_MODE else f"{DATA_DIR}/02-output"
)
DECODER_INPUT_DIR: str = f"{DATA_DIR}/01-input"
METADATA_DIR: str = f"{DATA_DIR}/00-metadata"


def get_input_dir(demo_mode: bool = DEFAULT_DEMO_MODE) -> str:
    """Get input directory based on demo mode."""
    return f"{DATA_DIR}/01-input/DEMO" if demo_mode else f"{DATA_DIR}/01-input"


def get_output_dir(demo_mode: bool = DEFAULT_DEMO_MODE) -> str:
    """Get output directory based on demo mode."""
    return f"{DATA_DIR}/02-output/DEMO" if demo_mode else f"{DATA_DIR}/02-output"


def get_decoder_input_dir() -> str:
    """Get decoder input directory (always at root, regardless of demo mode)."""
    return f"{DATA_DIR}/01-input"


def get_metadata_dir(output_dir: str | None = None) -> str:
    """Get metadata directory.

    When called with an explicit output_dir (e.g. from the CLI), metadata is
    stored as a subdirectory of that output directory:  <output_dir>/metadata

    When called without arguments (e.g. from the legacy Streamlit app via
    src/config.py), the classic ``data/00-metadata`` location is returned.
    """
    if output_dir is not None:
        return os.path.join(output_dir, "metadata")
    return METADATA_DIR
