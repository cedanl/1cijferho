import datetime
import glob as _glob
import json
import math
import os
from typing import Any

import streamlit as st

from config import get_input_dir, get_metadata_dir, get_output_dir
from eencijferho.config import DECODED_SUFFIX, ENRICHED_SUFFIX, OutputConfig
from eencijferho.core import pipeline
from eencijferho.core.decoder_info import (
    get_available_decode_columns,
    get_available_enrich_variables,
    get_decode_column_info,
    get_enrich_variable_info,
)
from eencijferho.presets import PRESET_CONFIGS

# -----------------------------------------------------------------------------
# Page Configuration
# -----------------------------------------------------------------------------


# -----------------------------------------------------------------------------
# Helper Functions
# -----------------------------------------------------------------------------
def get_matched_files() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Get all matched files from the validation logs"""
    logs_dir = os.path.join(get_metadata_dir(), "logs")
    if not os.path.exists(logs_dir):
        return [], []

    matching_log_files = _glob.glob(
        os.path.join(logs_dir, "*file_matching_log_latest.json")
    )

    successful_pairs = []
    skipped_pairs = []

    if matching_log_files:
        try:
            with open(matching_log_files[0], "r") as f:
                matching_data = json.load(f)

            for file_info in matching_data.get("processed_files", []):
                if file_info.get("status") == "matched":
                    for match in file_info.get("matches", []):
                        pair_info = {
                            "input_file": file_info["input_file"],
                            "rows": file_info.get("row_count", 0),
                            "metadata_file": match["validation_file"]
                            .replace("Bestandsbeschrijving_", "")
                            .split("_")[0],
                        }

                        if match.get("validation_status") == "success":
                            successful_pairs.append(pair_info)
                        else:
                            skipped_pairs.append(pair_info)
        except (json.JSONDecodeError, FileNotFoundError):
            pass

    return successful_pairs, skipped_pairs


def get_output_files() -> list[dict[str, Any]]:
    """Get all files from the output directory"""
    output_dir = get_output_dir()
    if not os.path.exists(output_dir):
        return []

    files = []
    for file in os.listdir(output_dir):
        if os.path.isfile(os.path.join(output_dir, file)):
            file_path = os.path.join(output_dir, file)
            file_size = os.path.getsize(file_path)
            files.append(
                {
                    "name": file,
                    "size": file_size,
                    "size_formatted": format_file_size(file_size),
                }
            )

    files.sort(key=lambda x: x["name"])
    return files


def format_file_size(size_bytes: int) -> str:
    """Format file size in human readable format"""
    if size_bytes == 0:
        return "0 B"
    size_names = ["B", "KB", "MB", "GB"]
    i = int(math.floor(math.log(size_bytes, 1024)))
    p = math.pow(1024, i)
    s = round(size_bytes / p, 2)
    return f"{s} {size_names[i]}"


def start_conversion() -> None:
    """Callback function to start the conversion process"""
    st.session_state.start_turbo_convert = True


# Schema version for run_config.json — bump when structure changes
_RUN_CONFIG_SCHEMA_VERSION = 1


def write_run_config(
    output_dir: str,
    output_cfg: OutputConfig,
    opt_decode_columns: list | None,
    opt_enrich_variables: list | None,
) -> str:
    """Write run_config.json to output_dir and return the file path."""
    os.makedirs(output_dir, exist_ok=True)
    config_path = os.path.join(output_dir, "run_config.json")
    run_config = {
        "meta": {
            "_schema": _RUN_CONFIG_SCHEMA_VERSION,
            "timestamp": datetime.datetime.now(datetime.UTC).isoformat(),
        },
        "settings": {
            "opt_convert_ev": output_cfg.convert_ev,
            "opt_convert_vakhavw": output_cfg.convert_vakhavw,
            "opt_decoded": "decoded" in output_cfg.variants,
            "opt_enriched": "enriched" in output_cfg.variants,
            "opt_parquet": "parquet" in output_cfg.formats,
            "opt_snake_case": output_cfg.column_casing == "snake_case",
            "opt_decode_columns": opt_decode_columns,
            "opt_enrich_variables": opt_enrich_variables,
            "opt_bsn_mapping_file": output_cfg.bsn_mapping_file,
            "opt_bsn_mapping_right_on": output_cfg.bsn_mapping_right_on,
            "opt_bsn_mapping_id_col": output_cfg.bsn_mapping_id_col,
        },
    }
    with open(config_path, "w", encoding="utf-8") as f:
        json.dump(run_config, f, indent=2, ensure_ascii=False)
    return config_path


# -----------------------------------------------------------------------------
# Kolomselectie dialog
# -----------------------------------------------------------------------------
def _restore_selection(available, prefix, stable_key):
    """Restore widget keys from a stable dict if Streamlit cleared them on dialog close."""
    stable = st.session_state.get(stable_key, {})
    for name in available:
        if f"{prefix}{name}" not in st.session_state and name in stable:
            st.session_state[f"{prefix}{name}"] = stable[name]


def _select_all_buttons(available, prefix, key_on, key_off):
    """Two buttons that turn every checkbox of a section on or off."""
    btn_on, btn_off, _ = st.columns([1, 1, 5])
    with btn_on:
        if st.button("Alles aan", key=key_on):
            for name in available:
                st.session_state[f"{prefix}{name}"] = True
    with btn_off:
        if st.button("Alles uit", key=key_off):
            for name in available:
                st.session_state[f"{prefix}{name}"] = False


def _checkbox_grid(available, prefix, help_texts):
    """Checkboxes in two columns, the first half left."""
    mid = (len(available) + 1) // 2
    left, right = st.columns(2)
    for i, name in enumerate(available):
        with left if i < mid else right:
            st.checkbox(
                name, value=True, key=f"{prefix}{name}", help=help_texts.get(name)
            )


def _decode_section(available_decode, decode_info):
    """Column selection for the Dec decoding."""
    n_selected = sum(
        1 for col in available_decode if st.session_state.get(f"decode_col_{col}", True)
    )
    st.subheader(f"Decoderen — {n_selected} van {len(available_decode)} geselecteerd")
    st.caption(
        "Per geselecteerde kolom wordt een extra omschrijvingskolom toegevoegd vanuit de Dec_\\*-bestanden. "
        "Bijv. `landcode` → `landcode_oms`."
    )
    if not available_decode:
        st.warning("Dec-metadata niet beschikbaar. Voer eerst de extractiestap uit.")
        return
    has_corrupt = any("�" in col or "ï¿½" in col for col in available_decode)
    if has_corrupt:
        st.warning(
            "⚠️ Kolomnamen bevatten onleesbare tekens. Voer de extractiestap opnieuw uit."
        )
    _select_all_buttons(
        available_decode, "decode_col_", "decode_select_all", "decode_deselect_all"
    )
    st.write("")
    help_texts = {}
    for col in available_decode:
        labels = decode_info.get(col, [])
        help_texts[col] = (
            "Toegevoegde kolommen:\n\n" + "\n\n".join(labels) if labels else None
        )
    _checkbox_grid(available_decode, "decode_col_", help_texts)


def _enrich_section(available_enrich, enrich_info):
    """Variable selection for the label enrichment."""
    st.divider()
    n_selected_e = sum(
        1 for var in available_enrich if st.session_state.get(f"enrich_var_{var}", True)
    )
    st.subheader(f"Verrijken — {n_selected_e} van {len(available_enrich)} geselecteerd")
    st.caption(
        "Per geselecteerde variabele worden codes vervangen door leesbare labels. "
        "Bijv. `M` → `man`."
    )
    if not available_enrich:
        st.warning(
            "Variabele-metadata niet beschikbaar. Voer eerst de extractiestap uit."
        )
        return
    _select_all_buttons(
        available_enrich, "enrich_var_", "enrich_select_all", "enrich_deselect_all"
    )
    st.write("")
    help_texts = {}
    for var in available_enrich:
        sample = enrich_info.get(var, {})
        help_texts[var] = (
            "\n\n".join(f"{k} → {v}" for k, v in sample.items()) if sample else None
        )
    _checkbox_grid(available_enrich, "enrich_var_", help_texts)


@st.dialog("Kolomselectie", width="large")
def configure_columns_dialog(
    available_decode,
    available_enrich,
    decode_info,
    enrich_info,
    show_decode,
    show_enrich,
):
    if not show_decode and not show_enrich:
        st.info(
            "Kolomselectie is niet actief. Schakel 'Gedecodeerde variant' in om kolommen te selecteren."
        )
        return

    _restore_selection(available_decode, "decode_col_", "_selected_decode")
    _restore_selection(available_enrich, "enrich_var_", "_selected_enrich")

    if show_decode:
        _decode_section(available_decode, decode_info)
    if show_enrich:
        _enrich_section(available_enrich, enrich_info)

    # Sync widget state to stable dicts on every render so they survive dialog close
    st.session_state["_selected_decode"] = {
        col: st.session_state.get(f"decode_col_{col}", True) for col in available_decode
    }
    st.session_state["_selected_enrich"] = {
        var: st.session_state.get(f"enrich_var_{var}", True) for var in available_enrich
    }

    st.divider()
    if st.button("Klaar", type="primary", use_container_width=True, key="dialog_done"):
        st.rerun()


if "start_turbo_convert" not in st.session_state:
    st.session_state.start_turbo_convert = False

# -----------------------------------------------------------------------------
# Main Content
# -----------------------------------------------------------------------------
st.markdown('<span class="step-badge">Stap 3 van 3</span>', unsafe_allow_html=True)
st.title("Turbo Conversie")
st.markdown(
    """
<div class="page-intro">
    Zet uw vaste-breedte bestanden om naar nette CSV- en Parquet-bestanden met leesbare kolomnamen.
</div>
""",
    unsafe_allow_html=True,
)

with st.expander("Wat doet deze stap precies?"):
    st.markdown("""
- Vaste-breedte data splitsen naar kolommen op basis van de gevalideerde metadata
- Resultaten controleren op fouten
- Parquet-bestanden aanmaken (60–80% kleiner)
- Kolomnamen omzetten naar snake_case
""")


successful_pairs, skipped_pairs = get_matched_files()
total_pairs = len(successful_pairs) + len(skipped_pairs)

if total_pairs == 0:
    st.error(
        "**Geen bestanden klaar voor conversie.** Voer eerst stap 2 uit en zorg dat alle bestanden succesvol zijn gekoppeld."
    )
    if st.button("← Terug naar stap 2", type="secondary"):
        st.switch_page("frontend/Modules/Validate_Metadata.py")
else:
    st.success(
        f"✅ **{len(successful_pairs)} bestanden klaar voor conversie** ({len(skipped_pairs)} niet verwerkt wegens validatiefouten)"
    )

    if successful_pairs or skipped_pairs:
        with st.expander(
            f"Bestanddetails ({len(successful_pairs)} klaar, {len(skipped_pairs)} niet verwerkt)",
            expanded=False,
        ):
            tab1, tab2 = st.tabs(
                [
                    f"✅ Klaar ({len(successful_pairs)})",
                    f"❌ Niet verwerkt ({len(skipped_pairs)})",
                ]
            )

            with tab1:
                if successful_pairs:
                    st.write("**Bestanden klaar voor conversie:**")
                    for pair in successful_pairs:
                        st.write(f"• `{pair['input_file']}` ({pair['rows']:,} rijen)")
                else:
                    st.info("Geen bestanden klaar voor conversie.")

            with tab2:
                if skipped_pairs:
                    st.write(
                        "**Bestanden met validatiefouten — ga terug naar 🛡️ Metadata valideren om dit op te lossen:**"
                    )
                    for pair in skipped_pairs:
                        st.write(f"• `{pair['input_file']}` ({pair['rows']:,} rijen)")
                else:
                    st.info("Geen validatiefouten.")

    # -------------------------------------------------------------------------
    # Output options — two-layer structure
    # Layer 1: 7 base checkboxes in 3 groups (compact, always scannable)
    # Layer 2: column selectors in sub-expanders (only when relevant)
    # -------------------------------------------------------------------------

    # Pre-load column metadata (needed for counts in expander labels)
    metadata_dir = get_metadata_dir()
    json_dir = os.path.join(metadata_dir, "json")
    dec_json_matches = _glob.glob(
        os.path.join(json_dir, "Bestandsbeschrijving_Dec-bestanden*.json")
    )
    variable_metadata_path = os.path.join(json_dir, "variable_metadata.json")
    dec_json = dec_json_matches[0] if dec_json_matches else ""
    vakken_json_matches = sorted(
        _glob.glob(os.path.join(json_dir, "Bestandsbeschrijving_Vakkenbestanden*.json"))
    )
    vakken_json = vakken_json_matches[0] if vakken_json_matches else None
    available_decode = get_available_decode_columns(dec_json, vakken_json)
    available_enrich = get_available_enrich_variables(variable_metadata_path)
    decode_info = get_decode_column_info(dec_json, vakken_json)
    enrich_info = get_enrich_variable_info(variable_metadata_path)

    opt_decode_columns = None
    opt_enrich_variables = None

    if successful_pairs:
        st.divider()
        st.markdown("#### Uitvoeropties")

        # --- Preset selector ---
        st.radio(
            "Instelmodus",
            options=list(PRESET_CONFIGS.keys()),
            format_func=lambda k: (
                PRESET_CONFIGS[k]["label"]
                if PRESET_CONFIGS[k]["available"]
                else f"{PRESET_CONFIGS[k]['label']} (binnenkort beschikbaar)"
            ),
            key="opt_preset",
            horizontal=True,
        )
        active_preset = st.session_state.get("opt_preset", "custom")
        preset_cfg = PRESET_CONFIGS[active_preset]
        is_preset = active_preset != "custom" and preset_cfg["available"]

        if is_preset:
            st.info(preset_cfg["description"])
            s = preset_cfg["settings"]
            for _key in (
                "opt_convert_ev",
                "opt_convert_vakhavw",
                "opt_decoded",
                "opt_enriched",
                "opt_parquet",
                "opt_snake_case",
            ):
                st.session_state[_key] = s[_key]

        if not preset_cfg["available"]:
            st.warning(
                "Deze preset is nog niet beschikbaar. Kies 'Eigen instellingen' om handmatig te configureren."
            )

        st.caption("Standaardinstellingen zijn geschikt voor de meeste gebruikers.")

        # --- Groep 1: Welke bestanden ---
        st.markdown("**Welke bestanden omzetten?**")
        col_ev, col_vak = st.columns(2)
        with col_ev:
            st.checkbox(
                "EV-bestanden",
                value=True,
                key="opt_convert_ev",
                disabled=is_preset,
                help="Zet de EV-hoofdbestanden om van vaste-breedte naar CSV.",
            )
        with col_vak:
            st.checkbox(
                "VAKHAVW-bestanden",
                value=True,
                key="opt_convert_vakhavw",
                disabled=is_preset,
                help="Zet de VAKHAVW-hoofdbestanden om van vaste-breedte naar CSV.",
            )
        no_main_files = not st.session_state.get(
            "opt_convert_ev", True
        ) and not st.session_state.get("opt_convert_vakhavw", True)

        st.divider()

        # --- Groep 2: Uitvoervarianten ---
        st.markdown("**Uitvoervarianten**")
        col_dec, col_enr = st.columns(2)
        with col_dec:
            st.checkbox(
                "Gedecodeerde variant",
                value=True,
                key="opt_decoded",
                disabled=is_preset or no_main_files,
                help="Voegt omschrijvingen toe vanuit Dec_*-bestanden (bijv. `landcode` → `landcode_oms`).",
            )
            st.caption("`_decoded`")
        with col_enr:
            _decoded_on = st.session_state.get("opt_decoded", True)
            st.checkbox(
                "Verrijkte variant",
                value=True,
                key="opt_enriched",
                disabled=is_preset or no_main_files or not _decoded_on,
                help="Vervangt codes door leesbare labels (bijv. `M` → `man`). Vereist gedecodeerde variant.",
            )
            if not _decoded_on or no_main_files:
                st.caption("`_enriched` — vereist decoded")
            else:
                st.caption("`_enriched`")

        # --- Kolomselectie: direct onder uitvoervarianten ---
        show_decode = not no_main_files and st.session_state.get("opt_decoded", True)
        show_enrich = show_decode and st.session_state.get("opt_enriched", True)

        _decode_sel = st.session_state.get("_selected_decode", {})
        _enrich_sel = st.session_state.get("_selected_enrich", {})

        if show_decode:
            if available_decode:
                if is_preset:
                    # None means the preset decodes every available column.
                    preset_columns = preset_cfg["settings"]["decode_columns"]
                    cols_label = (
                        "alle kolommen"
                        if preset_columns is None
                        else ", ".join(preset_columns)
                    )
                    st.button(
                        "Kolomselectie instellen →",
                        key="configure_columns_btn",
                        disabled=True,
                        help=f"Preset selecteert: {cols_label}",
                    )
                else:
                    n_decode_selected = sum(
                        1 for col in available_decode if _decode_sel.get(col, True)
                    )
                    non_default_parts = []
                    if n_decode_selected < len(available_decode):
                        non_default_parts.append(
                            f"{n_decode_selected}/{len(available_decode)} decode"
                        )
                    if show_enrich and available_enrich:
                        n_enrich_selected = sum(
                            1 for var in available_enrich if _enrich_sel.get(var, True)
                        )
                        if n_enrich_selected < len(available_enrich):
                            non_default_parts.append(
                                f"{n_enrich_selected}/{len(available_enrich)} verrijken"
                            )
                    btn_label = "Kolomselectie instellen →"
                    if non_default_parts:
                        btn_label += f" ({' · '.join(non_default_parts)})"
                    if st.button(
                        btn_label,
                        key="configure_columns_btn",
                        help="Kies welke kolommen worden gedecodeerd en verrijkt.",
                    ):
                        configure_columns_dialog(
                            available_decode,
                            available_enrich,
                            decode_info,
                            enrich_info,
                            show_decode,
                            show_enrich,
                        )
            else:
                st.caption("Kolomselectie beschikbaar nadat metadata is geëxtraheerd.")

        st.divider()

        # --- Groep 3: Bestandsopties ---
        st.markdown("**Bestandsopties**")
        col_p, col_s = st.columns(2)
        with col_p:
            st.checkbox(
                "Parquet",
                value=True,
                key="opt_parquet",
                disabled=is_preset,
                help="Slaat elk CSV-bestand ook op als Parquet (60–80% kleiner, sneller te laden).",
            )
        with col_s:
            st.checkbox(
                "snake_case",
                value=True,
                key="opt_snake_case",
                disabled=is_preset,
                help="Converteert kolomnamen naar snake_case (bijv. `Naam Student` → `naam_student`).",
            )

        # --- Groep 4: Studentnummer koppeling (optioneel) ---
        st.divider()
        st.markdown("**Studentnummer koppeling** *(optioneel)*")
        st.caption(
            "Lever een koppelbestand aan (CSV of Parquet) om een lokaal studentnummer toe te voegen "
            "aan elk EV/VAKHAVW-bestand."
        )
        bsn_mapping_file_raw = st.text_input(
            "Pad naar koppelbestand (CSV of Parquet)",
            key="opt_bsn_mapping_file",
            placeholder="bijv. data/koppeling_bsn_studentnummer_VOORBEELD.csv",
            disabled=no_main_files,
            help=(
                "Optioneel. Geef een pad op de server op, relatief aan de projectmap "
                "(bijv. `data/koppeling.csv`) of een absoluut pad. "
                "Verwacht standaard kolommen 'burgerservicenummer' en 'studentnummer'. "
                "Zie data/koppeling_bsn_studentnummer_VOORBEELD.csv voor het verwachte formaat."
            ),
        )
        # Ignore any entered path when there are no main files to translate.
        bsn_mapping_file = None if no_main_files else (bsn_mapping_file_raw or None)

        # Detect columns from the mapping file while it's being configured,
        # so the user can see what column names are available before running.
        _mapping_columns: list[str] | None = None
        if bsn_mapping_file and os.path.exists(bsn_mapping_file):
            try:
                import polars as _pl

                _ext = os.path.splitext(bsn_mapping_file)[1].lower()
                if _ext == ".parquet":
                    _mapping_columns = _pl.read_parquet(
                        bsn_mapping_file, n_rows=0
                    ).columns
                else:
                    _raw = _pl.read_csv(
                        bsn_mapping_file, separator=";", n_rows=0, infer_schema_length=0
                    )
                    if len(_raw.columns) == 1:
                        _raw = _pl.read_csv(
                            bsn_mapping_file,
                            separator=",",
                            n_rows=0,
                            infer_schema_length=0,
                        )
                    _mapping_columns = _raw.columns
                st.caption(
                    f"Gevonden kolommen: {', '.join(f'`{c}`' for c in _mapping_columns)}"
                )
            except Exception:
                pass
        elif bsn_mapping_file and not os.path.exists(bsn_mapping_file):
            st.warning(f"⚠️ Koppelbestand niet gevonden: `{bsn_mapping_file}`")

        # Read advanced settings from session state so they survive preset switches
        # and cases where the expander is not rendered.
        bsn_mapping_right_on = st.session_state.get(
            "opt_bsn_mapping_right_on", "burgerservicenummer"
        )
        bsn_mapping_id_col = st.session_state.get(
            "opt_bsn_mapping_id_col", "studentnummer"
        )
        if bsn_mapping_file:
            with st.expander("Geavanceerde kolominstellingen koppelbestand"):
                if _mapping_columns:
                    st.caption(
                        f"Beschikbare kolommen: {', '.join(f'`{c}`' for c in _mapping_columns)}"
                    )
                bsn_mapping_right_on = st.text_input(
                    "Kolomnaam BSN in koppelbestand",
                    value=bsn_mapping_right_on,
                    key="opt_bsn_mapping_right_on",
                )
                bsn_mapping_id_col = st.text_input(
                    "Kolomnaam lokaal ID in koppelbestand",
                    value=bsn_mapping_id_col,
                    key="opt_bsn_mapping_id_col",
                )

        # Compute opt_decode_columns / opt_enrich_variables from stable dicts
        if is_preset:
            opt_decode_columns = preset_cfg["settings"]["decode_columns"]
            opt_enrich_variables = preset_cfg["settings"]["enrich_variables"]
        else:
            if show_decode and available_decode:
                selected_decode = [
                    col for col in available_decode if _decode_sel.get(col, True)
                ]
                if len(selected_decode) < len(available_decode):
                    opt_decode_columns = selected_decode
            if show_enrich and available_enrich:
                selected_enrich = [
                    var for var in available_enrich if _enrich_sel.get(var, True)
                ]
                if len(selected_enrich) < len(available_enrich):
                    opt_enrich_variables = selected_enrich

    if os.path.exists(get_output_dir()) and any(
        f for f in os.listdir(get_output_dir()) if not f.startswith(".")
    ):
        st.warning(
            "⚠️ Er zijn al eerder geconverteerde bestanden aanwezig. Een nieuwe conversie overschrijft deze."
        )

    # Side-by-side buttons with equal width
    if successful_pairs:
        col1, col2 = st.columns(2)

        with col1:
            # Use callback-based button (recommended Streamlit pattern)
            st.button(
                "⚡ Start Turbo Convert ⚡",
                type="primary",
                use_container_width=True,
                key="turbo_convert_btn",
                on_click=start_conversion,
            )

        with col2:
            output_files = get_output_files()
            next_page_clicked = st.button(
                "➡️ Output valideren (optioneel)",
                type="secondary",
                disabled=len(output_files) == 0,
                use_container_width=True,
                key="next_step_btn",
            )

        if next_page_clicked:
            st.switch_page("frontend/Modules/Validate_Output.py")

        if st.session_state.start_turbo_convert:
            st.session_state.start_turbo_convert = False

            # Pre-flight: koppelbestand moet bestaan als het is opgegeven
            if bsn_mapping_file and not os.path.exists(bsn_mapping_file):
                st.error(
                    f"❌ **Koppelbestand niet gevonden:** `{bsn_mapping_file}`  \n"
                    "Controleer het pad en probeer opnieuw."
                )
                st.stop()

            # Reset console log at the start of each conversion
            st.session_state.convert_console_log = ""

            # Create progress bar and status containers
            progress_bar = st.progress(0)
            status_text = st.empty()
            console_container = st.empty()

            def update_console() -> None:
                """Update the console display"""
                with console_container.container():
                    if st.session_state.convert_console_log:
                        st.code(st.session_state.convert_console_log, language=None)
                    else:
                        st.info("Conversie gestart...")

            try:
                st.session_state.convert_console_log += "Conversie gestart...\n"
                update_console()
                progress_bar.progress(10)

                do_convert_ev = st.session_state.get("opt_convert_ev", True)
                do_convert_vakhavw = st.session_state.get("opt_convert_vakhavw", True)
                any_main = do_convert_ev or do_convert_vakhavw
                variants = []
                if any_main and st.session_state.get("opt_decoded", True):
                    variants.append("decoded")
                    if st.session_state.get("opt_enriched", True):
                        variants.append("enriched")
                output_cfg = OutputConfig(
                    variants=variants,
                    formats=["parquet"]
                    if st.session_state.get("opt_parquet", True)
                    else [],
                    column_casing="snake_case"
                    if st.session_state.get("opt_snake_case", True)
                    else "none",
                    convert_ev=do_convert_ev,
                    convert_vakhavw=do_convert_vakhavw,
                    decode_columns=opt_decode_columns
                    if opt_decode_columns
                    and available_decode
                    and len(opt_decode_columns) < len(available_decode)
                    else None,
                    enrich_variables=opt_enrich_variables
                    if opt_enrich_variables
                    and available_enrich
                    and len(opt_enrich_variables) < len(available_enrich)
                    else None,
                    bsn_mapping_file=bsn_mapping_file or None,
                    bsn_mapping_right_on=bsn_mapping_right_on,
                    bsn_mapping_id_col=bsn_mapping_id_col,
                )

                log, output_files = pipeline.run_turbo_convert_pipeline(
                    input_dir=get_input_dir(),
                    output_dir=get_output_dir(),
                    metadata_dir=get_metadata_dir(),
                    dec_metadata_json=st.session_state.get("dec_metadata_json"),
                    progress_callback=progress_bar.progress,
                    status_callback=status_text.text,
                    output_config=output_cfg,
                )
                st.session_state.convert_console_log += log
                update_console()
                progress_bar.progress(100)

                status_text.text("✅ Verwerking succesvol voltooid!")

                output_dir = get_output_dir()
                st.success(
                    f"✅ **Verwerking voltooid!** Bestanden geconverteerd, gevalideerd en gecomprimeerd. Resultaten staan in `{get_output_dir()}/`."
                )

                # Show converted files
                output_files = get_output_files()
                if output_files:
                    with st.expander(
                        f"Geconverteerde bestanden ({len(output_files)} bestanden)",
                        expanded=True,
                    ):
                        st.write("**Aangemaakte bestanden:**")

                        # Group files by type for better organization
                        csv_files = [
                            f
                            for f in output_files
                            if f["name"].endswith(".csv")
                            and not f["name"].endswith(DECODED_SUFFIX)
                            and not f["name"].endswith(ENRICHED_SUFFIX)
                        ]
                        decoded_files = [
                            f
                            for f in output_files
                            if f["name"].endswith(DECODED_SUFFIX)
                            or f["name"].endswith(ENRICHED_SUFFIX)
                        ]
                        parquet_files = [
                            f for f in output_files if f["name"].endswith(".parquet")
                        ]

                        if csv_files:
                            st.write("**CSV-bestanden:**")
                            for file in csv_files:
                                st.write(
                                    f"• `{file['name']}` ({file['size_formatted']})"
                                )

                        if decoded_files:
                            st.write("**Gedecodeerde bestanden:**")
                            for file in decoded_files:
                                st.write(
                                    f"• `{file['name']}` ({file['size_formatted']})"
                                )

                        if parquet_files:
                            st.write("**Parquet-bestanden (gecomprimeerd):**")
                            for file in parquet_files:
                                st.write(
                                    f"• `{file['name']}` ({file['size_formatted']})"
                                )

                # Write run_config.json for reproducibility and future presets
                try:
                    config_path = write_run_config(
                        output_dir=output_dir,
                        output_cfg=output_cfg,
                        opt_decode_columns=opt_decode_columns
                        if opt_decode_columns is not None
                        else available_decode,
                        opt_enrich_variables=opt_enrich_variables
                        if opt_enrich_variables is not None
                        else available_enrich,
                    )
                    st.session_state.convert_console_log += (
                        f"run_config.json opgeslagen: {config_path}\n"
                    )
                    update_console()
                except Exception as cfg_err:
                    st.session_state.convert_console_log += (
                        f"⚠️ run_config.json kon niet worden opgeslagen: {cfg_err}\n"
                    )
                    update_console()

                # Celebrate with balloons!
                st.balloons()

                progress_bar.empty()
                status_text.empty()
                console_container.empty()

                # Rerun to update any button states
                st.rerun()

            except Exception as e:
                st.session_state.convert_console_log += f"❌ Fout: {e!s}\n"
                update_console()
                progress_bar.progress(0)
                status_text.text("❌ Verwerking mislukt")
                st.error(
                    "❌ **Verwerking mislukt.** Controleer of alle benodigde bestanden aanwezig zijn en probeer het opnieuw. Bekijk het console log hieronder voor meer details."
                )
                with st.expander("Technische foutdetails"):
                    st.code(str(e))
    else:
        st.warning(
            "⚠️ Alle gekoppelde bestanden hebben validatiefouten en kunnen niet worden geconverteerd. Ga terug naar de validatiestap om de fouten te bekijken en te corrigeren."
        )

# Console Log expander — open only when there is log content
_convert_log_has_content = "convert_console_log" in st.session_state and bool(
    st.session_state.convert_console_log
)
with st.expander("Console Log", expanded=_convert_log_has_content):
    st.caption(
        "Sommige technische meldingen zijn onschuldig en horen bij de normale werking van de conversiebibliotheek."
    )
    if _convert_log_has_content:
        st.code(st.session_state.convert_console_log, language=None)
    else:
        st.info(
            "Nog geen conversieproces gestart. Klik op 'Start Turbo Convert' om te beginnen."
        )


# Show existing converted files (if any)
output_files = get_output_files()
if output_files:
    with st.expander(
        f"Geconverteerde bestanden ({len(output_files)} bestanden)", expanded=False
    ):
        st.write("**Bestanden in de uitvoermap:**")

        # Group files by type for better organization
        csv_files = [
            f
            for f in output_files
            if f["name"].endswith(".csv")
            and not f["name"].endswith(DECODED_SUFFIX)
            and not f["name"].endswith(ENRICHED_SUFFIX)
        ]
        decoded_files = [
            f
            for f in output_files
            if f["name"].endswith(DECODED_SUFFIX) or f["name"].endswith(ENRICHED_SUFFIX)
        ]
        parquet_files = [f for f in output_files if f["name"].endswith(".parquet")]

        if csv_files:
            st.write("**CSV-bestanden:**")
            for file in csv_files:
                st.write(f"• `{file['name']}` ({file['size_formatted']})")

        if decoded_files:
            st.write("**Gedecodeerde bestanden:**")
            for file in decoded_files:
                st.write(f"• `{file['name']}` ({file['size_formatted']})")

        if parquet_files:
            st.write("**Parquet-bestanden (gecomprimeerd):**")
            for file in parquet_files:
                st.write(f"• `{file['name']}` ({file['size_formatted']})")
