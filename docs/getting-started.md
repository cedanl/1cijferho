---
icon: lucide/rocket
---

# Aan de slag

## Vereisten

- **Besturingssysteem**: Windows, macOS of Linux
- **Software**: [uv](https://docs.astral.sh/uv/getting-started/installation/) — Python package manager

### uv installeren

=== "Linux / macOS"
    ```bash
    curl -LsSf https://astral.sh/uv/install.sh | sh
    ```

=== "Windows"
    ```powershell
    powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
    ```

Controleer daarna:
```bash
uv self update
```

---

## Optie 1: Streamlit UI (aanbevolen)

Geen programmeerkennis nodig.

```bash
# 1. Download de tool
git clone https://github.com/cedanl/1cijferho.git
cd 1cijferho

# 2. Installeer dependencies
uv sync --extra frontend

# 3. Start de applicatie
uv run streamlit run src/main.py
```

De browser opent automatisch met de interface.

---

## Optie 2: Python-pakket

Voor gebruik als backend-bibliotheek of via de CLI.

=== "pip"
    ```bash
    pip install eencijferho
    ```

=== "uv"
    ```bash
    uv add eencijferho
    ```

=== "poetry"
    ```bash
    poetry add eencijferho
    ```

### Optionele backends

```bash
# MinIO (S3-compatibele opslag)
pip install eencijferho[minio]

# PostgreSQL
pip install eencijferho[postgres]

# Alle backends
pip install eencijferho[all-backends]

# Foutmeldingen naar CEDA (standaard uit, zie Privacy)
pip install eencijferho[errors]
```

De extra `errors` meldt een fout alleen als `GLITCHTIP_DSN` is ingesteld. Wat er wel en niet meegaat en hoe je het uitzet: [Foutmeldingen naar CEDA](privacy.md#foutmeldingen-naar-ceda-optioneel).

---

## Mapstructuur verwacht

```
data/
├── 01-input/
│   ├── EV_2023.asc          # fixed-width databestand
│   ├── EV_2023.txt          # bijbehorende bestandsbeschrijving
│   └── Bestandsbeschrijving_Dec-bestanden.txt   # optioneel: DEC-opzoektabellen
└── 02-output/               # wordt aangemaakt door de tool
```

!!! tip "Demo-modus"
    De repository bevat demo-bestanden in `data/01-input/DEMO/`. Zet in de Streamlit UI de demo-modus aan om de tool daarmee te testen zonder echte data. In de CLI gebruik je `--input data/01-input/DEMO`.

---

## Volledig in één stap

```bash
eencijferho pipeline --input data/01-input --output data/02-output
```

Of stap voor stap — zie de [CLI-referentie](cli.md).

---

## Studentnummer koppeling (optioneel)

Instellingen kunnen een eigen koppelbestand aanleveren om een lokaal studentnummer toe te voegen aan de uitvoerbestanden.

**Bestandsformaat:** CSV (puntkomma-gescheiden) of Parquet, met minimaal twee kolommen:

```csv
burgerservicenummer;studentnummer
123456789;S0001
234567890;S0002
```

Een voorbeeldbestand staat in `data/koppeling_bsn_studentnummer_VOORBEELD.csv`. Het toont alleen het
formaat: de BSN's erin komen niet voor in de DEMO-data. Om de koppeling met de DEMO-data te proberen
gebruik je `data/koppeling_bsn_studentnummer_DEMO.csv`, met een fictief studentnummer voor elk BSN in
de DEMO-bestanden.

=== "Streamlit UI"
    Vul het pad in bij **Studentnummer koppeling** op de Turbo Convert-pagina.
    Gebruik een pad relatief aan de projectmap (bijv. `data/koppeling.csv`) of een absoluut pad.

=== "CLI"
    ```bash
    eencijferho pipeline \
      --input data/01-input \
      --output data/02-output \
      --bsn-mapping-file data/koppeling_bsn_studentnummer.csv
    ```

=== "Python API"
    Geef het koppelbestand mee in `OutputConfig`. Het volledige voorbeeld staat in de [API-referentie](api/index.md).

    ```python
    from eencijferho.config import OutputConfig

    output_config = OutputConfig(
        bsn_mapping_file="data/koppeling_bsn_studentnummer.csv",
    )
    ```

!!! info "Kolomnamen aanpassen"
    Standaard worden de kolommen `burgerservicenummer` en `studentnummer` verwacht.
    Afwijkende kolomnamen zijn configureerbaar via de geavanceerde instellingen in de UI
    of via `OutputConfig(bsn_mapping_right_on=..., bsn_mapping_id_col=...)` in de Python API.
