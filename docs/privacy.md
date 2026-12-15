---
icon: lucide/shield-check
---

# Privacy en persoonsgegevens

Deze pagina is voor de privacyfunctionaris of beheerder van je instelling. Ze zegt wat 1CijferHO met persoonsgegevens doet. Alles hieronder volgt uit de code en de bestaande documentatie. Het is geen juridisch advies: de afspraken over opslag, delen en bewaren maak je binnen je eigen instelling.

## Welke persoonsgegevens staan in de bestanden?

De EV-bestanden van DUO bevatten drie nummers die naar een persoon wijzen:

| Kolom in de uitvoer | Wat het is |
|---|---|
| `burgerservicenummer` | BSN |
| `persoonsgebonden_nummer` | PGN van DUO |
| `onderwijsnummer` | onderwijsnummer |

Je ziet ze terug in `EV*.csv` en in de `_decoded`- en `_enriched`-varianten. Controle: in de DEMO-uitvoer van `EV299XX24_DEMO` staan alle drie de kolommen. Het VAKHAVW-bestand bevat het persoonsgebonden nummer, waarmee je het aan EV koppelt (zie [migratiegids](outputcontract-migratie.md)).

## Wat doet de tool ermee?

- **De tool pseudonimiseert niet.** De pipeline laat BSN, PGN en onderwijsnummer ongewijzigd in de uitvoer staan. Dat staat ook in de [migratiegids](outputcontract-migratie.md): er is geen automatische pseudonimisering toegevoegd.
- **Het decodeerlog toont geen nummers.** Bij niet-gematchte codes noemt het log hooguit 5 voorbeeldcodes en nooit uit een BSN-, PGN- of onderwijsnummerkolom. Zie [CLI-referentie](cli.md#uitvoerstructuur).
- **Het runlog schrijft geen celwaarden.** Bij fouten in een gegevensstap staat alleen het type fout in het log, geen bericht dat een BSN kan bevatten. Alleen `--debug` voegt de volledige foutmelding toe.

## Wat verlaat mijn computer?

De verwerking zelf (de CLI en de Python-functies) doet geen netwerkaanroepen. Dat is gecontroleerd in de broncode van `eencijferho`, buiten de optionele opslag-backends en de optionele [foutmeldingen](#foutmeldingen-naar-ceda-optioneel). De standaardopslag is de lokale schijf (`STORAGE_BACKEND=disk`).

Gegevens gaan alleen weg als je zelf een andere opslag instelt:

| Situatie | Wat gebeurt er |
|---|---|
| `STORAGE_BACKEND=minio`, `s3` of `postgres` | De uitvoer gaat naar die opslag. Zie [opslag-backends](storage-abstraction.md). |
| Streamlit-pagina "Versleutelen & uploaden" | De gekozen kolom wordt in je browser versleuteld. Alleen het versleutelde resultaat gaat naar de server, die het in MinIO en PostgreSQL opslaat. Je browser laadt daarvoor Pyodide van `cdn.jsdelivr.net`; je gegevens gaan niet naar die server. |
| Streamlit-pagina "Persoonsgegevens uploaden" | Gevoelige kolommen worden in je browser versleuteld. De server maakt er een UUID van met een sleutel uit `EENCIJFERHO_ENCRYPT_KEY`. Zonder die sleutel gebruikt de pagina een bekende demo-sleutel en toont ze een waarschuwing. Gebruik dat niet voor echte gegevens. |

| `GLITCHTIP_DSN` ingesteld | Een fout gaat als technische foutmelding, zonder gegevens, naar GlitchTip van CEDA. Zie [Foutmeldingen naar CEDA](#foutmeldingen-naar-ceda-optioneel). |

Streamlit zelf staat zo ingesteld dat het geen gebruiksstatistieken verzamelt (`gatherUsageStats = false`).

## Foutmeldingen naar CEDA (optioneel)

De CLI en de Streamlit-app kunnen een fout melden aan GlitchTip van CEDA, zodat CEDA ziet waar de tool vastloopt. Dat staat standaard uit. Het staat alleen aan als `GLITCHTIP_DSN` is ingesteld; de CLI zet dan bij de start één regel op stderr en de app een melding in de zijbalk.

| Omgevingsvariabele | Betekenis |
|---|---|
| `GLITCHTIP_DSN` | Adres (DSN) van het GlitchTip-project. Leeg of niet gezet: er wordt niets gemeld. |
| `GLITCHTIP_DISABLE` | `1` zet de meldingen uit, ook als `GLITCHTIP_DSN` is ingesteld. |
| `GLITCHTIP_ENVIRONMENT` | `lokaal`, `test` of `productie`. Standaard (en bij een andere waarde): `lokaal`. |
| `GIT_COMMIT` of `COMMIT_SHA` | Commit-sha van de geïnstalleerde code (7 tot 40 hexadecimale tekens), alleen voor de foutmelding. Niet gezet of een andere waarde: `unknown`. |

**Wat gaat er mee:** het fouttype, het foutsjabloon (de foutmelding met elke waarde tussen aanhalingstekens of haakjes, elk getal, elk pad en elke code vervangen door `<…>`), de stacktrace zonder variabelen en zonder broncode (alleen bestanden van de tool en zijn pakketten, zoals `eencijferho/core/extractor.py`, met functienaam en regelnummer), de versie van de tool als release `1cijferho@<versie>` (naamconventie `<product>@<versie>`, `1cijferho@unknown` bij een onbekende versie) en de omgeving. Daarnaast deze vaste lijst technische velden, als tags en als contexts:

| Groep | Velden |
|---|---|
| Waar | commando (`pipeline`, `convert`, …) of pagina (`extract_metadata`, `validate_metadata`, `turbo_convert`), de stap waarin het misging (`extract`, `validate`, `match`, `convert`, `decode`, `check`, `translate_bsn`, `finalize`, `enrich`, `validate_output`), een eigen foutsoort (`encoding`, `layout`, `io`, `memory`, `data`, `config` of `internal`), de keten van fouttypen (alleen de namen, bv. `ValueError < KeyError`) en het regelnummer in de tool |
| Omgeving | Python-versie, besturingssysteem met versie, processorarchitectuur, versies van `polars`, `pandas`, `streamlit` en `sentry-sdk`, installatiewijze (`pip`, `uv`, `docker`, `exe` of `unknown`), aantal processorkernen en werkgeheugen in klassen, de taalcode van het systeem (bv. `nl`) |
| Invoer | aantal bestanden per soort (bestandsbeschrijving, Dec, EV, VAKHAVW, overige `.asc`, `.csv`, `.parquet`, overig), totale grootte, aantal rijen en kolommen in klassen, de tekencodering waarmee de bestandsbeschrijving is gelezen (`utf-8`, `utf-8-sig` of `latin-1`), het jaar van de bestandsbeschrijving en per optie van de CLI alleen aan of uit |
| Voortgang | duur per stap in klassen, piekgeheugen in klassen, het aantal pogingen in dit proces |
| Build | de commit-sha uit `GIT_COMMIT` of `COMMIT_SHA`, anders `unknown` |

Een klasse is een bereik, nooit het exacte getal: groottes en aantallen als macht van tien (`10^5` is 100.000 tot 999.999), geheugen in machten van twee (`8-16GB`), duur als `<1s`, `1-10s`, `10-60s`, `1-10min`, `10-60min` of `>=1h`. Meldingen met hetzelfde fouttype op dezelfde plek in de code (bestand en functie) vallen in GlitchTip in één groep, los van de tekst van de foutmelding. De kruimelspoor-regels (breadcrumbs) bevatten alleen stapnamen.

De tool controleert elk veld tegen deze vaste lijst: een onbekend veld, of een waarde die niet uit een vaste woordenlijst komt of niet de vorm van een klasse, versie, jaar of regelnummer heeft, valt weg. Het verzamelen gebeurt alleen op het moment van een melding, en alleen als de meldingen aan staan.

**Wat gaat er nooit mee:** gegevens uit je bestanden (celwaarden, vraagteksten), je bestandsnamen en paden, je gebruikersnaam en computernaam, e-mailadressen, waarden van opties (alleen aan of uit), exacte aantallen en groottes, variabelen, logregels en gebruikersgegevens.

Het versturen loopt via het pakket `sentry-sdk`, de extra `errors`. Die zit in de extra `frontend` en in het Docker-image; voor alleen de CLI: `pip install eencijferho[errors]`. Zonder dat pakket wordt niets gemeld. Is GlitchTip niet bereikbaar, dan wacht de tool bij het afsluiten hooguit 1 seconde op het versturen.

Zo geef je de variabele mee:

| Start | Voorbeeld |
|---|---|
| CLI of `CEDA-run.sh` (macOS, Linux) | `GLITCHTIP_DSN=<dsn> ./CEDA-run.sh` |
| `CEDA-run.bat` (Windows) | `set GLITCHTIP_DSN=<dsn>` en daarna `CEDA-run.bat` in hetzelfde venster |
| Docker Compose | `GLITCHTIP_DSN=<dsn> docker compose up`; `docker-compose.yml` geeft `GLITCHTIP_DSN`, `GLITCHTIP_DISABLE` en `GLITCHTIP_ENVIRONMENT` door zonder eigen waarde |

Uitzetten: laat `GLITCHTIP_DSN` leeg of zet `GLITCHTIP_DISABLE=1`.

## Het koppelbestand met studentnummers

Je instelling levert zelf een CSV (puntkomma-gescheiden) of Parquet-bestand met `burgerservicenummer` en `studentnummer`. Zie [Aan de slag](getting-started.md#studentnummer-koppeling-optioneel).

- Het koppelbestand moet een lokaal pad zijn. De tool leest het rechtstreeks van schijf.
- De tool voegt het studentnummer toe aan elk `EV*.csv`- en `VAKHAVW*.csv`-bestand. De BSN-kolom blijft staan.
- Heeft het koppelbestand dubbele BSN's, dan verandert het aantal rijen. De tool stopt dan zonder een bestand te wijzigen.
- De tool verwijdert het koppelbestand niet en bepaalt geen bewaartermijn. Dat regel je zelf.

## Wat regel je zelf?

De tool schrijft ongewijzigde nummers naar de uitvoermap. Regel dus zelf:

- waar de invoer- en uitvoermappen staan en wie erbij mag;
- hoe lang je de uitvoer en het koppelbestand bewaart en hoe je ze verwijdert;
- of en hoe je de uitvoer deelt;
- welke afspraken horen bij een opslag-backend die je instelt.

Leg dit voor in je instelling bij de privacyfunctionaris.

## Demo-gegevens

De map `data/01-input/DEMO/` is bedoeld om de tool uit te proberen. Het DEMO-koppelbestand `data/koppeling_bsn_studentnummer_DEMO.csv` bevat een fictief studentnummer voor elk BSN in de DEMO-bestanden. Zie het [voorbeeld met DEMO-gegevens](voorbeeld-demo.md). De bestanden in `data/01-input/DEMO/` zijn fictief.
