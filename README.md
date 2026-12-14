![Braille fonts](https://see.fontimg.com/api/rf5/DOeDd/MGE4NTM1Njg3NjZhNDZhZTgwNTE0MjE5YzUxMzA0OTgudHRm/VEVYVCBBTkFMWVNJUw/braille-cc0.png?r=dw&h=81&w=1250&fg=00B17E&bg=000000&s=65)

<div align="center">
  <h1>1CijferHO Tool</h1>

  <p>Maak 1cijferHO-data direct bruikbaar voor analyse en onderzoek</p>

  <p>
    <a href="#"><img src="https://custom-icon-badges.demolab.com/badge/Windows-0078D6?logo=windows11&logoColor=white" alt="Windows"></a>
    <a href="#"><img src="https://img.shields.io/badge/macOS-000000?logo=apple&logoColor=F0F0F0" alt="macOS"></a>
    <a href="#"><img src="https://img.shields.io/badge/Linux-FCC624?logo=linux&logoColor=black" alt="Linux"></a>
    <img src="https://badgen.net/github/last-commit/cedanl/1cijferho" alt="GitHub Last Commit">
    <img src="https://badgen.net/github/contributors/cedanl/1cijferho" alt="Contributors">
    <img src="https://img.shields.io/github/license/cedanl/1cijferho" alt="GitHub License">
    <a href="https://cedanl.github.io/1cijferho/"><img src="https://img.shields.io/badge/docs-zensical-teal" alt="Documentatie"></a>
  </p>

</div>

> Onderdeel van de projectpagina [Sectorale informatievoorziening](https://github.com/cedanl/sectorale-informatievoorziening).

## Wat is het?

De 1CijferHO Tool automatiseert het verwerken van 1cijferHO-data, zoals:
- **ASCII-bestanden** zonder duidelijke scheiding tussen velden.
- **Metadata-bestanden** in ongestructureerde .txt-indeling.

Met deze tool kun je in enkele minuten grote hoeveelheden data verwerken, zonder risico op fouten of verlies van gegevens.

### 🎬 Demo Video

Bekijk hieronder een korte demonstratie van hoe de 1CijferHO Tool werkt:

<video src="https://github.com/user-attachments/assets/a8a60a3f-d746-4c4b-84ea-faa8feb7b5d3" controls width="100%"></video>

### 📑 Congrespresentatie(s)

Tijdens de DAIR-conferentie in 2025 hebben we de 1CijferHO Tool gepresenteerd. Bekijk de slides van de presentatie hieronder:

[📂 Presentatie DAIR 2025](docs/presentatie-DAIR-2025.pdf)


## Waarom is dit belangrijk?

1cijferHO-data is essentieel voor beleidsvorming en onderzoek, maar het handmatig verwerken ervan kost veel tijd en brengt risico’s met zich mee. De 1CijferHO Tool biedt een oplossing die:
- **Tijd bespaart**: Verwerk gigabytes aan data in enkele minuten.
- **Navolgbaar is**: De stappen die bestanden selecteren en omzetten laten een logbestand achter in `metadata/logs/` naast je output, zodat je naderhand kunt nagaan welke bestanden zijn verwerkt en welke zijn overgeslagen.
- **Controleerbaar is**: De omzetting van het vaste-breedteformaat naar CSV is geverifieerd verliesvrij — de ruwe `.asc` en de `.csv` bevatten exact dezelfde waarden. De stappen daarna zijn aanvullingen: decoderen en verrijken kunnen codes wijzigen of ongemapt laten. Vergelijk een `_decoded.csv` daarom met de ruwe `.csv` voordat je die als definitief beschouwt.


## Hoe werkt het?

1. **Start de tool** met één eenvoudige opdracht.
2. **Upload je bestanden** (data en metadata).
3. **Bekijk de resultaten**: Je krijgt een CSV met de ruwe data, en optionaal varianten met gedecodeerde en verrijkte kolommen.


## Aan de slag

### Stap 1: Vereisten
Zorg dat [uv](https://docs.astral.sh/uv/getting-started/installation/) is geïnstalleerd.

### Stap 2: Download de tool
```bash
git clone https://github.com/cedanl/1cijferho.git
cd 1cijferho
```
Of download het [ZIP-bestand](https://github.com/cedanl/1cijferho/archive/refs/heads/main.zip) en pak het uit.

### Stap 3: Installeer dependencies
```bash
uv sync --extra frontend
```

### Stap 4: Start de applicatie
```bash
uv run streamlit run src/main.py
```
De applicatie opent automatisch in je browser.


## Installeren als pakket

Gebruik je `eencijferho` als backend-bibliotheek in een bestaande Python-omgeving? Dan heb je de Streamlit-app niet nodig en kun je het pakket direct installeren:

```bash
# pip
pip install eencijferho

# poetry
poetry add eencijferho
```

Voor gebruik via de CLI na installatie:

```bash
# Volledige pipeline in één stap: van ruwe DUO-bestanden naar analyse-klare CSV/Parquet
eencijferho pipeline --input data/01-input --output data/02-output

# Of stap voor stap:

# Stap 1: Lees de .txt metadata-bestanden uit en sla ze op als JSON en Excel
eencijferho extract          --input data/01-input --output data/02-output

# Stap 2: Controleer of de metadata compleet is en of elk bestand een bijpassend metadata-bestand heeft
eencijferho validate         --input data/01-input --output data/02-output

# Stap 3: Converteer de fixed-width bestanden naar CSV/Parquet op basis van de gevalideerde metadata
eencijferho convert          --input data/01-input --output data/02-output

# Stap 3b: Decodeer outputbestanden met Dec_* opzoektabellen (draai na convert)
eencijferho decode           --input data/01-input --output data/02-output

# Stap 3c: Verrijk gedecodeerde bestanden met variable_metadata labels (draai na decode)
eencijferho enrich           --input data/01-input --output data/02-output

# Stap 4 (optioneel): Valideer de geconverteerde outputbestanden op kolomwaarden en DEC-codes
eencijferho validate-output  --input data/01-input --output data/02-output
```

## Tekencodering van de invoerbestanden

De bestandsbeschrijvingen van DUO (`Bestandsbeschrijving*.txt`, en de `.asc`-bestanden die `extract` als tekst doorzoekt) mogen in **latin-1 (ISO-8859-1)** of in **UTF-8** staan, met of zonder BOM. Alle onderdelen van de tool lezen ze via één gedeelde functie (`eencijferho.io.text_encoding.read_description_text`), zodat dezelfde tekst (bijv. "vóór") overal dezelfde kolomnaam oplevert.

De codering wordt in deze volgorde bepaald:

1. Begint het bestand met een UTF-8-BOM, dan wordt het gelezen als UTF-8 (de BOM valt weg).
2. Anders wordt het als UTF-8 gelezen als dat foutloos lukt (DUO levert `Bestandsbeschrijving_Dec-bestanden.txt` als UTF-8 zonder BOM).
3. Anders wordt het gelezen als latin-1.

Bevat de gelezen tekst vervangingstekens (U+FFFD, `�`), dan stopt `extract` (en `pipeline`) met een foutmelding die het bestand en de regelnummers noemt. Die tekens ontstaan als een bestand ooit met de verkeerde codering is geopend en opgeslagen; de oorspronkelijke letters zijn dan verloren. Herstel de tekst op die regels (bijv. `v��r` → `vóór`) en sla het bestand op als UTF-8 of als ISO-8859-1 zonder vervangingstekens, of gebruik het originele bestand van DUO.

De databestanden zelf (`.asc` met de gegevens) worden nog steeds als latin-1 gelezen. Achtergrond: #203, als afronding van #93, #98 en #99 (zie ook #54 en #208).

> **⚠️ Let op bij Parquet:** een Parquet-bestand bevat alleen tekstkolommen (`String`) en dezelfde kolomnamen als de CSV. Zo blijven voorloopnullen in identifiers zoals het BSN behouden. Lees je de Parquet-output direct in (en niet de CSV), cast numerieke velden dan zelf, en houd identifiers als tekst. Zie de [migratiegids](docs/outputcontract-migratie.md) en [CHANGELOG.md](CHANGELOG.md).

## Foutmeldingen naar CEDA (optioneel)

De tool kan een fout automatisch melden aan CEDA (via GlitchTip), zodat CEDA ziet waar de tool vastloopt. Dat staat standaard uit en gebeurt alleen als de omgevingsvariabele `GLITCHTIP_DSN` is ingesteld; de CLI (op stderr) en de app (in de zijbalk) melden dan bij de start dat het aan staat. Er gaat alleen technische foutinformatie mee: het fouttype, het foutsjabloon (de foutmelding met elke waarde tussen aanhalingstekens of haakjes, elk getal, elk pad en elke code vervangen door `<…>`), de stacktrace zonder variabelen (bestanden van de tool en zijn pakketten, functienamen en regelnummers), de versie en de omgeving (`GLITCHTIP_ENVIRONMENT`: `lokaal`, `test` of `productie`, standaard `lokaal`). Daarbij een vaste lijst technische velden: waar het misging (commando of pagina, stap, eigen foutsoort, keten van fouttypen, regelnummer), de omgeving (Python, besturingssysteem met versie, architectuur, versies van `polars`, `pandas`, `streamlit` en `sentry-sdk`, installatiewijze, processorkernen en werkgeheugen in klassen, taalcode), de vorm van de invoer (aantal bestanden per soort, grootte en aantal rijen en kolommen in klassen, tekencodering, jaar van de bestandsbeschrijving, opties alleen aan of uit), de voortgang (duur per stap en piekgeheugen in klassen, aantal pogingen) en de commit-sha (`GIT_COMMIT` of `COMMIT_SHA`, anders `unknown`). Er gaat níet mee: gegevens uit je bestanden, je bestandsnamen of paden, je gebruikersnaam of computernaam, waarden van opties, exacte aantallen en groottes, en variabelen. Uitzetten: laat `GLITCHTIP_DSN` leeg of zet `GLITCHTIP_DISABLE=1`. Het versturen loopt via het pakket `sentry-sdk` (extra `errors`, onderdeel van `frontend`); zonder dat pakket wordt niets gemeld. Zie ook [Privacy en persoonsgegevens](docs/privacy.md#foutmeldingen-naar-ceda-optioneel).

---

## 🫂 Bijdragers

Dank aan alle mensen die hebben bijgedragen aan de ontwikkeling van de 1CijferHO Tool:

[![](https://github.com/asewnandan.png?size=50)](https://github.com/asewnandan)
[![](https://github.com/tin900.png?size=50)](https://github.com/tin900)
[![](https://github.com/Tomeriko96.png?size=50)](https://github.com/Tomeriko96)
[![](https://github.com/CorneeldH.png?size=50)](https://github.com/CorneeldH)
[![](https://github.com/oinkspook.png?size=50)](https://github.com/oinkspook)

