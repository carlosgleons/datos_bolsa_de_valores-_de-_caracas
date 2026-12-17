# Datos de la Bolsa de Valores de Caracas y del BCV

[English version](README.md)

Base de datos pública, gratuita y de actualización diaria automática sobre el mercado de valores venezolano y las principales variables macroeconómicas del Banco Central de Venezuela (BCV). Todo se genera con código abierto en R y cualquiera puede replicarlo.

- **Página:** https://carlosgleons.github.io/datos_bolsa_de_valores-_de-_caracas/
- **Fuentes:** [Bolsa de Valores de Caracas](https://www.bolsadecaracas.com) (BVC) y [Banco Central de Venezuela](https://www.bcv.org.ve) (BCV)
- **Actualización:** de lunes a viernes. BVC a las 6:00 a. m. y BCV a las 6:37 p. m. (hora de Caracas)
- **Licencia:** MIT

---

## Qué contiene

### Mercado bursátil (BVC), desde enero de 2024

Carpeta `data/`. Formato ancho: una columna por ticker y una fila por día.

| Archivo | Contenido |
|---|---|
| [`precios_bs.csv`](data/precios_bs.csv) | Precios de cierre en bolívares e índices (IBC, IF, II) y tipo de cambio (TC) |
| [`precios_usd.csv`](data/precios_usd.csv) | Precios de cierre en USD |
| [`operaciones.csv`](data/operaciones.csv) | Número de operaciones por ticker y día |
| [`cantidades.csv`](data/cantidades.csv) | Acciones negociadas por ticker y día |
| [`volumen_bs.csv`](data/volumen_bs.csv) | Monto negociado en bolívares |
| [`volumen_usd.csv`](data/volumen_usd.csv) | Monto negociado en USD |
| [`eventos_corporativos.csv`](eventos_corporativos.csv) | Splits, dividendos en acciones y suscripciones aplicados |

### Macroeconomía (BCV)

Carpeta `data/bcv/`. Formato largo: `fecha, serie, valor, unidad, provisional, archivo`.

| Archivo | Contenido | Frecuencia | Desde |
|---|---|---|---|
| `tc_historico.csv` | Tipo de cambio oficial Bs/US$, compra y venta | diaria | 1997 |
| `tc_smc.csv` | Tipo de cambio de referencia de 15 monedas (incluye euro) | diaria | 2020 |
| `tasas_informativas.csv` | Tasas informativas Bs/US$ por banco | diaria | 2019 |
| `inpc.csv` | INPC nacional, general y por agrupaciones | mensual | 2007 (Caracas: 1950) |
| `liquidez.csv` | Liquidez monetaria: M1, M2 y componentes | semanal | 1997 |
| `base_monetaria.csv` | Base monetaria, fuentes y usos | semanal | 1997 |
| `reservas_internacionales.csv` | Reservas internacionales: BCV, FIEM/FEM y total | diaria | 1997 |
| `reservas_excedentes.csv` | Reservas bancarias excedentes | diaria | 2002 |
| `interbancario.csv` | Operaciones interbancarias a un día: monto y tasas | diaria | 1998 |
| `tasas_interes.csv` | Tasas activas y pasivas de la banca universal | mensual | 2004 |
| `diccionario_datos.csv` | Descripción en español e inglés, unidad, cobertura y página del BCV de cada serie | | |
| `web/` | Extractos en formato ancho de las versiones continuas, que lee la página | | |

---

## Principios de los datos

1. **Solo datos oficiales**, guardados tal como los publica la fuente: sin deflactar, interpolar ni modificar.
2. **Cada valor conserva su unidad original.** Un monto de 2007 queda en bolívares de 2007, y la columna `unidad` lo indica (por ejemplo, `Bs (hasta 2007)`, `Bs.F (2008)`, `Bs.S (2018)`, `Bs (2021)`).
3. **Versión continua aparte.** Cada archivo del BCV tiene un `*_continua.csv` con los montos llevados a bolívares de 2021 usando solo los factores legales de las reconversiones (1e-14, 1e-11, 1e-6). Es el único cambio que se hace.
4. **Tipo de cambio en fecha valor**, la fecha en que rige según el BCV. La fecha en que se publicó queda en `fecha_operacion`.
5. **Provisionales marcados.** Las cifras que el BCV publica con asterisco llevan `provisional = TRUE`.
6. **Ante la duda, consistencia con lo más reciente.** Por ejemplo, en el régimen dual de 2010 la serie principal toma 4,30 Bs/US$, el tipo que continuó en 2011. El de 2,60 queda en una serie aparte.
7. **Errores de la fuente: se omiten, no se corrigen.** Cuando un archivo del BCV trae una fecha mal tipeada (fuera de orden, de otro año o repetida con valores distintos), esa fila se omite y queda registrada en el log de la corrida.
8. **Copias fechadas de cada archivo descargado** en `raw/bcv/`, con su hash en `raw/bcv/registro_descargas.csv`, para poder auditar cada cifra.

---

## Cómo usar los datos

### Desde cualquier programa

Cada archivo tiene una dirección directa:

```
https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/data/precios_bs.csv
https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/data/bcv/tc_historico.csv
```

### R

```r
library(readr)
base <- "https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/"
precios <- read_csv(paste0(base, "data/precios_bs.csv"))
tc      <- read_csv(paste0(base, "data/bcv/tc_historico.csv"))
```

### Python

```python
import pandas as pd
base = "https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/"
precios = pd.read_csv(base + "data/precios_bs.csv")
tc = pd.read_csv(base + "data/bcv/tc_historico.csv")
```

### Excel o Google Sheets

En Excel: `Datos → Obtener datos → Desde la web`, y pega la dirección del archivo. En Google Sheets: `=IMPORTDATA("dirección")`.

---

## Cómo replicarlo

Requisitos: R 4.3 o superior y, para algunos archivos antiguos del BCV, LibreOffice.

1. Clona el repositorio:

   ```bash
   git clone https://github.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas.git
   ```

2. Instala los paquetes de R:

   ```r
   install.packages(c("readr", "dplyr", "stringr", "tidyr", "purrr", "lubridate",
                      "httr", "xml2", "readxl", "digest", "writexl", "testthat"))
   ```

3. Opcional: instala LibreOffice. Hace falta para leer algunos `.xls` antiguos del BCV. En Debian o Ubuntu:

   ```bash
   sudo apt-get install libreoffice-calc-nogui
   ```

4. Actualiza los datos de la bolsa:

   ```bash
   Rscript actualizar_bolsa.R
   ```

5. Actualiza los datos del BCV:

   ```bash
   Rscript actualizar_bcv.R
   ```

   Para reprocesar sin descargar, con las copias de `raw/bcv/`:

   ```bash
   Rscript actualizar_bcv.R --sin-descarga
   ```

6. Corre las pruebas:

   ```bash
   Rscript -e 'testthat::test_dir("tests/testthat")'
   ```

La verificación SSL nunca se desactiva. El certificado intermedio que el servidor del BCV no envía está en `certs/`.

### Automatización

Dos flujos de GitHub Actions hacen todo solos:

- `.github/workflows/actualizar_bolsa.yml`: datos de la BVC.
- `.github/workflows/actualizar_bcv.yml`: datos del BCV. Corre las pruebas antes de actualizar.

Si una fuente falla, se conservan los datos anteriores y el error queda en el registro de la corrida. Si la BVC no responde a 5 descargas seguidas, la corrida se detiene sin modificar nada.

La descarga de la BVC es incremental: solo baja los boletines que faltan en `data/raw/`. En GitHub esa carpeta se guarda en caché entre corridas. Quien corre el script por primera vez descarga todo desde 2022.

### Estructura del código

| Ruta | Qué hace |
|---|---|
| `actualizar_bolsa.R` | Descarga y procesa los boletines de la BVC |
| `actualizar_bcv.R` | Recorre las fuentes del BCV y escribe `data/bcv/` |
| `R/bcv_catalogo.R` | Qué página del BCV se lee para cada fuente y con qué lector |
| `R/bcv_descarga.R` | Descarga, copias fechadas y registro de hashes |
| `R/bcv_parsers.R` | Un lector por formato de archivo del BCV |
| `R/bcv_continuas.R` | Versión continua y control de saltos sospechosos |
| `R/bcv_diccionario.R` | Diccionario de datos en español e inglés |
| `R/bcv_web.R` | Extractos para la página (`data/bcv/web/`) |
| `tests/testthat/` | Pruebas con archivos sintéticos y con valores reales verificados a mano |
| `index.html` | La página web: solo lee los CSV y los presenta |
| `diseno/` | Diseño de la página (bocetos) |

Para agregar una fuente del BCV, se añade una entrada en `R/bcv_catalogo.R` y su lector en `R/bcv_parsers.R`.

---

## Cómo leer la página

**Mercado bursátil**
- En el gráfico de índices se pueden ver el IBC, el financiero y el industrial a la vez, en el mismo eje.
- El IBC anterior al 28-07-2025 está dividido entre 1.000, porque ese día la BVC cambió la escala del índice.
- En el gráfico de cada acción, los precios están ajustados por eventos corporativos y la línea punteada marca la fecha ex del evento.
- El monto negociado por sesión es la suma de todas las acciones.
- En eventos corporativos, `factor = precio antes ÷ precio teórico después`.
- En rendimiento se omiten las acciones sin precio en alguna de las dos fechas comparadas.
- En precios y volumen, YTD es el valor al cierre del año anterior y "hace 1 año" el de la misma fecha del año anterior.

**Macroeconomía**
- Los gráficos de tipo de cambio muestran desde 2023, después de la última reconversión. La serie completa, desde 1997, está en los datos.
- El tipo de cambio está en fecha valor.
- El INPC es el nacional. La variación acumulada y la interanual se calculan a partir del índice oficial; en los datos se guarda el índice tal como lo publica el BCV.
- La liquidez (M2) y la base monetaria están en billones de bolívares al cierre de cada semana. En USD, cada semana se convierte con el tipo de cambio oficial de esa fecha.

**Exportar datos**
- Una serie nunca se lleva a una frecuencia mayor que la original: no se interpola.
- Al bajar la frecuencia, los montos y cantidades se suman; para el resto se elige el último valor o el promedio.
- El último período puede estar incompleto: su valor corresponde al último dato publicado.
- Las series del BCV salen de la versión continua, en bolívares de 2021.
- La fecha de cada fila es la del último dato del período.

---

## Mercado bursátil: detalles

### Precios

- `TC`: tipo de cambio BCV (Bs/USD) del boletín de la BVC. `IBC`: Índice Bursátil de Capitalización. `IF`: Índice Financiero. `II`: Índice Industrial.
- El IBC anterior al 28-07-2025 está dividido entre 1.000, porque ese día la BVC cambió la escala del índice.
- Los precios se llevan hacia adelante los días sin negociación. Un día solo cuenta como observación de precio si hubo operaciones.
- Los precios en Bs tienen 4 decimales y los precios en USD, 6, porque los precios ajustados hacia atrás pueden ser fracciones de bolívar.

### Tickers incluidos

`ABC.A` `ALZ.B` `ARC.A` `ARC.B` `BNC` `BPV` `BVCC` `BVL` `CCR` `CGQ` `CIE` `CRM.A`
`DOM` `EFE` `ENV` `FVI.A` `FVI.B` `FFV.B` `FNC` `GMC.B` `GZL` `GZL.A` `GZL.B`
`ICP.B` `IMP.A` `IMP.B` `IVC.A` `IVC.B` `MPA` `MTC.B` `MVZ.A` `MVZ.B`
`PER` `PGR` `PIV.A` `PIV.B` `PTN` `RFM` `RST` `RST.B` `SVS` `TDV.D` `TPG` `VNA.B` `BOU` `VMV.B`

### Ajustes por eventos corporativos

Los precios y cantidades están ajustados por splits, contrasplits, dividendos en acciones y suscripciones. Toda la serie queda en la base accionaria vigente, así que un precio de 2024 se compara directamente con uno actual.

- **Fuente única:** [`eventos_corporativos.csv`](eventos_corporativos.csv). Cada fila trae fechas, acciones antes y después, precio de cierre y precio teórico publicado por la BVC, factor, nivel de confianza y enlace al hecho de importancia.
- **Apéndice:** [`data/APENDICE_EVENTOS_CORPORATIVOS.md`](data/APENDICE_EVENTOS_CORPORATIVOS.md), que se regenera en cada corrida.
- **Método:** `factor = precio de cierre con derecho ÷ precio teórico ex derecho`. Los precios anteriores a la fecha ex se dividen entre el factor y las cantidades se multiplican por él; el monto en Bs no cambia. Si hay varios eventos, los factores se acumulan.
- **Orden del ajuste:** primero se ajusta cada precio negociado y después se rellenan los días sin negociación.
- **Dividendos en efectivo:** no se ajustan, porque la serie es de precio, no de retorno total.
- **Alertas:** [`data/alertas_saltos.csv`](data/alertas_saltos.csv) lista los saltos diarios mayores a ×2,5 que ningún evento registrado explica.

| Acción | Eventos aplicados (fecha ex) | Factor acumulado |
|---|---|---|
| BPV | Dividendos en acciones (11/04/2024, 26/04/2024, 20/01/2025, 23/07/2026, 20/11/2026), suscripciones (07/05/2024, 03/02/2025, 07/08/2026) y contrasplit 100:1 (19/10/2026) | 1,0805 |
| BNC | Dividendo 1×1 + canje 1.000:1 (13/01/2025), dividendos en acciones (02/07/2026, 20/08/2026) | 0,02 |
| ICP.B | Dividendo en acciones 3,3602×1 (14/02/2025) | 4,3602 |
| MTC.B | Suscripciones (07/04/2025, 11/11/2026) | 40,80 |
| FFV.B | Aumento de capital (26/01/2024) | 9,09 |
| BVCC | Suscripción (18/05/2026) | 1,0341 |
| VNA.B | Suscripción (02/07/2026) | 6,0453 |
| IVC.A / IVC.B | Suscripción (17/07/2026) | 1,0927 |
| ALZ.B | Suscripción (20/10/2026) | 127,21 |
| IMP.A / IMP.B | Suscripción (21/10/2026) | 18,26 / 212,31 |
| PTN | Dividendo en acciones 1×1 (26/10/2026) | 2 |

Para agregar un evento, se añade una fila a `eventos_corporativos.csv` con `Aplica_ajuste = SI`. En la próxima corrida se recalcula todo el histórico.

### Notas

- Los feriados no se filtran: los días sin boletín de la BVC no generan datos y se mantiene el precio anterior.
- Los archivos `.dat` crudos de la BVC no se suben al repositorio (están en `.gitignore`).

---

**Autor:** Carlos León Sevilla · [LinkedIn](https://linkedin.com/in/carlosgleons)
