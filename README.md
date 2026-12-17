# Caracas Stock Exchange and Central Bank of Venezuela data

[Versión en español](LEEME.md)

A public, free database, updated automatically every business day, covering the Venezuelan stock market and the main macroeconomic series of the Central Bank of Venezuela (BCV). Everything is produced by open-source R code, so anyone can reproduce it.

- **Website:** https://carlosgleons.github.io/datos_bolsa_de_valores-_de-_caracas/
- **Sources:** [Caracas Stock Exchange](https://www.bolsadecaracas.com) (BVC) and [Central Bank of Venezuela](https://www.bcv.org.ve) (BCV)
- **Updates:** Monday to Friday. BVC at 6:00 a.m. and BCV at 6:37 p.m. (Caracas time)
- **License:** MIT

---

## Contents

### Stock market (BVC), since January 2024

Folder `data/`. Wide format: one column per ticker, one row per day.

| File | Contents |
|---|---|
| [`precios_bs.csv`](data/precios_bs.csv) | Closing prices in bolívars, plus indices (IBC, IF, II) and the exchange rate (TC) |
| [`precios_usd.csv`](data/precios_usd.csv) | Closing prices in USD |
| [`operaciones.csv`](data/operaciones.csv) | Number of trades per ticker and day |
| [`cantidades.csv`](data/cantidades.csv) | Shares traded per ticker and day |
| [`volumen_bs.csv`](data/volumen_bs.csv) | Amount traded in bolívars |
| [`volumen_usd.csv`](data/volumen_usd.csv) | Amount traded in USD |
| [`eventos_corporativos.csv`](eventos_corporativos.csv) | Splits, stock dividends and rights issues applied |

### Macroeconomy (BCV)

Folder `data/bcv/`. Long format: `fecha, serie, valor, unidad, provisional, archivo` (date, series, value, unit, provisional, source file).

| File | Contents | Frequency | Since |
|---|---|---|---|
| `tc_historico.csv` | Official exchange rate Bs/US$, bid and ask | daily | 1997 |
| `tc_smc.csv` | Reference exchange rate for 15 currencies (euro included) | daily | 2020 |
| `tasas_informativas.csv` | Bank-reported Bs/US$ rates, by bank | daily | 2019 |
| `inpc.csv` | National CPI, headline and by group | monthly | 2007 (Caracas: 1950) |
| `liquidez.csv` | Money supply: M1, M2 and components | weekly | 1997 |
| `base_monetaria.csv` | Monetary base, sources and uses | weekly | 1997 |
| `reservas_internacionales.csv` | International reserves: BCV, FIEM/FEM and total | daily | 1997 |
| `reservas_excedentes.csv` | Excess bank reserves | daily | 2002 |
| `interbancario.csv` | Overnight interbank market: amount and rates | daily | 1998 |
| `tasas_interes.csv` | Lending and deposit rates of universal banks | monthly | 2004 |
| `diccionario_datos.csv` | Description (Spanish and English), unit, coverage and BCV page for every series | | |
| `web/` | Wide-format extracts of the continuous versions, read by the website | | |

---

## Data principles

1. **Official data only**, stored exactly as the source publishes it: no deflating, interpolation or edits.
2. **Every value keeps its original unit.** An amount from 2007 stays in 2007 bolívars, and the `unidad` column says so (for example `Bs (hasta 2007)`, `Bs.F (2008)`, `Bs.S (2018)`, `Bs (2021)`).
3. **A separate continuous version.** Each BCV file has a `*_continua.csv` with amounts expressed in 2021 bolívars, using only the legal redenomination factors (1e-14, 1e-11, 1e-6). That is the only change made.
4. **Exchange rates by value date**, the date the BCV says the rate applies. The publication date is kept in `fecha_operacion`.
5. **Provisional figures are flagged.** Figures the BCV marks with an asterisk have `provisional = TRUE`.
6. **When in doubt, consistency with the most recent data.** For example, under the 2010 dual regime the main series uses 4.30 Bs/US$, the rate that continued in 2011. The 2.60 rate is kept as a separate series.
7. **Source errors are dropped, not fixed.** When a BCV file has a mistyped date (out of order, from another year, or repeated with different values), that row is dropped and recorded in the run log.
8. **Dated copies of every downloaded file** in `raw/bcv/`, with their hash in `raw/bcv/registro_descargas.csv`, so every figure can be audited.

---

## Using the data

### From any program

Every file has a direct address:

```
https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/data/precios_bs.csv
https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/data/bcv/tc_historico.csv
```

### R

```r
library(readr)
base <- "https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/"
prices <- read_csv(paste0(base, "data/precios_bs.csv"))
fx     <- read_csv(paste0(base, "data/bcv/tc_historico.csv"))
```

### Python

```python
import pandas as pd
base = "https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/"
prices = pd.read_csv(base + "data/precios_bs.csv")
fx = pd.read_csv(base + "data/bcv/tc_historico.csv")
```

### Excel or Google Sheets

Excel: `Data → Get Data → From Web`, then paste the file address. Google Sheets: `=IMPORTDATA("address")`.

---

## Reproducing it

Requirements: R 4.3 or later and, for a few old BCV files, LibreOffice.

1. Clone the repository:

   ```bash
   git clone https://github.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas.git
   ```

2. Install the R packages:

   ```r
   install.packages(c("readr", "dplyr", "stringr", "tidyr", "purrr", "lubridate",
                      "httr", "xml2", "readxl", "digest", "writexl", "testthat"))
   ```

3. Optional: install LibreOffice, needed to read some old BCV `.xls` files. On Debian or Ubuntu:

   ```bash
   sudo apt-get install libreoffice-calc-nogui
   ```

4. Update the stock market data:

   ```bash
   Rscript actualizar_bolsa.R
   ```

5. Update the BCV data:

   ```bash
   Rscript actualizar_bcv.R
   ```

   To reprocess the copies in `raw/bcv/` without downloading:

   ```bash
   Rscript actualizar_bcv.R --sin-descarga
   ```

6. Run the tests:

   ```bash
   Rscript -e 'testthat::test_dir("tests/testthat")'
   ```

SSL verification is never turned off. The intermediate certificate that the BCV server does not send is in `certs/`.

### Automation

Two GitHub Actions workflows do everything on their own:

- `.github/workflows/actualizar_bolsa.yml`: BVC data.
- `.github/workflows/actualizar_bcv.yml`: BCV data. It runs the tests before updating.

If a source fails, the previous data is kept and the error is recorded in the run log. If the BVC does not respond to 5 downloads in a row, the run stops without changing anything.

The BVC download is incremental: it only fetches the bulletins missing from `data/raw/`. On GitHub that folder is cached between runs. Running the script for the first time downloads everything since 2022.

### Code layout

| Path | What it does |
|---|---|
| `actualizar_bolsa.R` | Downloads and processes the BVC bulletins |
| `actualizar_bcv.R` | Goes through the BCV sources and writes `data/bcv/` |
| `R/bcv_catalogo.R` | Which BCV page is read for each source, and with which reader |
| `R/bcv_descarga.R` | Downloads, dated copies and hash registry |
| `R/bcv_parsers.R` | One reader per BCV file format |
| `R/bcv_continuas.R` | Continuous version and suspicious-jump check |
| `R/bcv_diccionario.R` | Data dictionary in Spanish and English |
| `R/bcv_web.R` | Extracts for the website (`data/bcv/web/`) |
| `tests/testthat/` | Tests with synthetic files and with real values checked by hand |
| `index.html` | The website: it only reads the CSV files and presents them |
| `diseno/` | Website design (mockups) |

To add a BCV source, add an entry to `R/bcv_catalogo.R` and its reader to `R/bcv_parsers.R`.

---

## Reading the website

**Stock market**
- The indices chart can show the IBC, the financial and the industrial index at once, on the same axis.
- The IBC before 2025-07-28 is divided by 1,000, because the BVC rescaled the index that day.
- In each stock's chart, prices are adjusted for corporate actions and the dotted line marks the event's ex-date.
- The amount traded per session is the sum over all stocks.
- In corporate actions, `factor = price before ÷ theoretical price after`.
- Returns leave out stocks without a price on either of the two dates compared.
- In prices and volume, YTD is the value at the close of the previous year and "1 year ago" the value on the same date a year earlier.

**Macroeconomy**
- Exchange-rate charts start in 2023, after the last redenomination. The full series, since 1997, is in the data.
- Exchange rates are by value date.
- The CPI is the national index. Year-to-date and year-on-year changes are calculated from the official index; the data keeps the index exactly as the BCV publishes it.
- Money supply (M2) and the monetary base are in trillions of bolívars at each week's close. In USD, each week is converted at that date's official exchange rate.

**Exporting data**
- A series is never taken to a higher frequency than its original one: there is no interpolation.
- When lowering the frequency, amounts and quantities are summed; for everything else you choose the last value or the average.
- The last period may be incomplete: its value is the latest one published.
- BCV series come from the continuous version, in 2021 bolívars.
- Each row's date is that of the period's latest observation.

---

## Stock market details

### Prices

- `TC`: BCV exchange rate (Bs/USD) from the BVC bulletin. `IBC`: Caracas Stock Exchange capitalization index. `IF`: financial index. `II`: industrial index.
- The IBC before 2025-07-28 is divided by 1,000, because the BVC rescaled the index that day.
- Prices are carried forward on days without trading. A day only counts as a price observation if there were trades.
- Prices in Bs have 4 decimals and prices in USD have 6, because back-adjusted prices can be fractions of a bolívar.

### Tickers

`ABC.A` `ALZ.B` `ARC.A` `ARC.B` `BNC` `BPV` `BVCC` `BVL` `CCR` `CGQ` `CIE` `CRM.A`
`DOM` `EFE` `ENV` `FVI.A` `FVI.B` `FFV.B` `FNC` `GMC.B` `GZL` `GZL.A` `GZL.B`
`ICP.B` `IMP.A` `IMP.B` `IVC.A` `IVC.B` `MPA` `MTC.B` `MVZ.A` `MVZ.B`
`PER` `PGR` `PIV.A` `PIV.B` `PTN` `RFM` `RST` `RST.B` `SVS` `TDV.D` `TPG` `VNA.B` `BOU` `VMV.B`

### Corporate action adjustments

Prices and quantities are adjusted for splits, reverse splits, stock dividends and rights issues. The whole series is expressed in the current share base, so a 2024 price is directly comparable with today's.

- **Single source:** [`eventos_corporativos.csv`](eventos_corporativos.csv). Each row has dates, shares before and after, the closing price and the theoretical price published by the BVC, the factor, a confidence level and a link to the regulatory filing.
- **Appendix:** [`data/APENDICE_EVENTOS_CORPORATIVOS.md`](data/APENDICE_EVENTOS_CORPORATIVOS.md), regenerated on every run.
- **Method:** `factor = cum-rights closing price ÷ theoretical ex-rights price`. Prices before the ex-date are divided by the factor and quantities are multiplied by it; the amount in Bs does not change. Several events multiply their factors.
- **Order:** each traded price is adjusted first, then days without trading are filled.
- **Cash dividends** are not adjusted: the series is a price series, not total return.
- **Alerts:** [`data/alertas_saltos.csv`](data/alertas_saltos.csv) lists daily jumps above ×2.5 that no recorded event explains.

| Stock | Events applied (ex-date) | Cumulative factor |
|---|---|---|
| BPV | Stock dividends (2024-04-11, 2024-04-26, 2025-01-20, 2026-07-23, 2026-11-20), rights issues (2024-05-07, 2025-02-03, 2026-08-07) and 100:1 reverse split (2026-10-19) | 1.0805 |
| BNC | 1×1 dividend + 1,000:1 exchange (2025-01-13), stock dividends (2026-07-02, 2026-08-20) | 0.02 |
| ICP.B | Stock dividend 3.3602×1 (2025-02-14) | 4.3602 |
| MTC.B | Rights issues (2025-04-07, 2026-11-11) | 40.80 |
| FFV.B | Capital increase (2024-01-26) | 9.09 |
| BVCC | Rights issue (2026-05-18) | 1.0341 |
| VNA.B | Rights issue (2026-07-02) | 6.0453 |
| IVC.A / IVC.B | Rights issue (2026-07-17) | 1.0927 |
| ALZ.B | Rights issue (2026-10-20) | 127.21 |
| IMP.A / IMP.B | Rights issue (2026-10-21) | 18.26 / 212.31 |
| PTN | Stock dividend 1×1 (2026-10-26) | 2 |

To add an event, add a row to `eventos_corporativos.csv` with `Aplica_ajuste = SI`. The next run recalculates the whole history.

### Notes

- Holidays are not filtered: days without a BVC bulletin produce no data, and the previous price is kept.
- Raw BVC `.dat` files are not uploaded to the repository (they are in `.gitignore`).

---

**Author:** Carlos León Sevilla · [LinkedIn](https://linkedin.com/in/carlosgleons)
