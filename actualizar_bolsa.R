# ==============================================================================
# BOLSA DE VALORES DE CARACAS — ACTUALIZADOR DIARIO
# GitHub Actions version | Corre 6am VET (10am UTC) lunes a viernes
# ==============================================================================

# Locale UTF-8 para que acentos y símbolos se escriban bien (el runner puede venir en "C")
invisible(suppressWarnings(Sys.setlocale("LC_CTYPE", "C.UTF-8")))

library(readr)
library(dplyr)
library(stringr)
library(tidyr)
library(purrr)
library(lubridate)
library(httr)

# ==============================================================================
# === 0. PARÁMETROS
# ==============================================================================

folder_dat          <- "data/raw"
tickers_path        <- "TKR.csv"
eventos_path        <- "eventos_corporativos.csv"  # reemplaza a splits.csv
ruta_salida         <- "data"
fecha_inicio_output <- as.Date("2024-01-01")
fecha_inicio_corte  <- as.Date("2021-12-31")

# Un precio de cierre solo se toma como observación si ese día hubo
# operaciones en el mercado regular (líneas R). Los días sin operaciones se
# rellenan con el último precio negociado YA AJUSTADO. Así, un precio viejo
# arrastrado a través de un evento corporativo (p. ej. VNA.B jul-ago 2026)
# queda en la base correcta.
solo_precios_con_operaciones <- TRUE

# Umbral para alertas de saltos no explicados por eventos registrados
# (variación diaria del precio ajustado mayor a x2,5 o menor a /2,5)
umbral_alerta_salto <- 2.5

dir.create(folder_dat,  recursive = TRUE, showWarnings = FALSE)
dir.create(ruta_salida, recursive = TRUE, showWarnings = FALSE)

# ==============================================================================
# === 1. FECHA A DESCARGAR (día hábil anterior)
# ==============================================================================

es_dia_habil <- function(fecha) wday(fecha) %in% 2:6

fecha_ayer <- Sys.Date() - 1
while (!es_dia_habil(fecha_ayer)) fecha_ayer <- fecha_ayer - 1

cat("Fecha objetivo:", format(fecha_ayer, "%Y-%m-%d"), "\n")

# ==============================================================================
# === 2. DESCARGA INCREMENTAL
# ==============================================================================

archivos_existentes <- list.files(folder_dat, pattern = "^diario\\d{8}\\.dat$")
fechas_existentes   <- archivos_existentes |>
  str_remove_all("^diario|\\.dat$") |>
  ymd()
# Un archivo vacío marca un día sin datos (feriado). Los de las últimas dos
# semanas se vuelven a intentar, por si la BVC publicó el boletín con retraso.
vacio_reciente <- file.size(file.path(folder_dat, archivos_existentes)) == 0 &
  fechas_existentes >= fecha_ayer - 14
fechas_existentes <- fechas_existentes[!is.na(fechas_existentes) & !vacio_reciente]

fechas_a_cubrir  <- seq(from = fecha_inicio_corte + 1, to = fecha_ayer, by = "day")
fechas_faltantes <- as.Date(setdiff(fechas_a_cubrir, fechas_existentes))
fechas_faltantes <- sort(fechas_faltantes[sapply(fechas_faltantes, es_dia_habil)])

cat("Archivos a descargar:", length(fechas_faltantes), "\n")

descargar_dat <- function(fecha) {
  url  <- paste0(
    "https://www.bolsadecaracas.com/descargar-diario-bolsa/?type=dat&fecha=",
    format(fecha, "%Y%m%d")
  )
  dest <- file.path(folder_dat, paste0("diario", format(fecha, "%Y%m%d"), ".dat"))
  tryCatch({
    r <- GET(url, timeout(60))
    if (status_code(r) == 200 && length(content(r, "raw")) > 100) {
      writeBin(content(r, "raw"), dest)
    } else {
      # Archivo vacío como placeholder: evita reintentar este día en el futuro
      file.create(dest)
      message("Sin datos (feriado/mercado cerrado): ", format(fecha, "%Y-%m-%d"))
    }
    TRUE
  }, error = function(e) {
    message("Error red: ", format(fecha, "%Y-%m-%d"), " — ", e$message)
    FALSE
  })
}

# Si la BVC no responde a varios intentos seguidos, se detiene sin tocar los
# CSV: los datos publicados quedan como estaban hasta la próxima corrida.
max_errores_seguidos <- 5
errores_seguidos <- 0
for (f in as.list(fechas_faltantes)) {
  errores_seguidos <- if (descargar_dat(f)) 0 else errores_seguidos + 1
  if (errores_seguidos >= max_errores_seguidos) {
    stop("La BVC no responde (", max_errores_seguidos,
         " descargas seguidas fallaron). No se modificó ningún archivo.")
  }
}

# ==============================================================================
# === 3. TICKERS Y SPLITS
# ==============================================================================

# TKR.csv ahora tiene dos columnas separadas por ";" con header: Ticker;Nombre
# Solo se extrae la columna Ticker — la columna Nombre es para el dashboard web
tickers <- read_delim(tickers_path, delim = ";", show_col_types = FALSE) |>
  mutate(Ticker = str_trim(Ticker)) |>
  filter(Ticker != "") |>
  pull(Ticker)

cat("Tickers cargados:", length(tickers), "\n")

# eventos_corporativos.csv es la fuente única de ajustes (y el apéndice).
# Convención de Factor_precio (por fila con Aplica_ajuste = "SI"):
#   Factor_precio = Precio de cierre con derecho / Precio teórico ex-derecho
#   - Precios con Fecha <  Fecha_ex se DIVIDEN por Factor_precio
#   - Cantidades con Fecha < Fecha_ex se MULTIPLICAN por Factor_precio
#   - Factor > 1: split, dividendo en acciones, suscripción bajo mercado
#   - Factor < 1: contrasplit (p. ej. BPV 100:1 -> 0.01)
#   - Fecha_ex = primera sesión posterior a la Fecha Límite de Transacción
#     con Beneficio (FLTB)
# Varios eventos del mismo ticker se acumulan multiplicando sus factores.
eventos_todos <- read_csv(
  eventos_path,
  col_types = cols(.default = col_character()),
  show_col_types = FALSE
)

eventos <- eventos_todos |>
  filter(Aplica_ajuste == "SI") |>
  transmute(
    Ticker        = str_trim(Ticker),
    Fecha_ex      = as.Date(Fecha_ex),
    Factor_precio = as.numeric(Factor_precio),
    Tipo_evento
  )

if (any(is.na(eventos$Fecha_ex)) || any(is.na(eventos$Factor_precio)) ||
    any(eventos$Factor_precio <= 0)) {
  stop("CRITICO: eventos_corporativos.csv tiene filas con Aplica_ajuste = SI ",
       "sin Fecha_ex o con Factor_precio invalido. CSVs NO sobreescritos.")
}

cat("Eventos corporativos cargados:", nrow(eventos_todos),
    "| con ajuste aplicado:", nrow(eventos), "\n")

# Divisor acumulado de precio para cada (Ticker, Fecha):
# producto de los factores de todos los eventos con Fecha_ex posterior.
calcular_divisor <- function(claves) {
  claves |>
    distinct(Ticker, Fecha) |>
    left_join(eventos |> select(Ticker, Fecha_ex, Factor_precio),
              by = "Ticker", relationship = "many-to-many") |>
    mutate(f = if_else(!is.na(Fecha_ex) & Fecha < Fecha_ex, Factor_precio, 1)) |>
    group_by(Ticker, Fecha) |>
    summarise(Divisor = prod(f), .groups = "drop")
}

# ==============================================================================
# === 4. FUNCIÓN MAESTRA: ONE-PASS READING
#
# Un .dat es un día bursátil real si contiene líneas "^R|" (registros de
# negociación). Archivos vacíos, placeholders de feriados y fines de semana
# no tienen esas líneas y se descartan aquí — nunca llegan al panel final.
# Esto garantiza que el output solo contiene días con actividad real en el mercado.
# ==============================================================================

tiene_datos_bursatiles <- function(lineas) any(str_detect(lineas, "^R\\|"))

procesar_archivo <- function(path) {
  fecha_archivo <- str_extract(basename(path), "\\d{8}") |> ymd()

  lineas <- tryCatch(
    read_lines(path, locale = locale(encoding = "latin1")),
    error = function(e) character(0)
  )

  # Descartar: archivo vacío, placeholder de feriado, o sin negociaciones
  if (length(lineas) == 0 || !tiene_datos_bursatiles(lineas)) {
    return(list(precios = NULL, indices = NULL, resumen = NULL))
  }

  lineas_r   <- lineas[str_detect(lineas, "^R\\|")]
  lineas_p   <- lineas[str_detect(lineas, "^P\\|")]
  lineas_idx <- lineas[str_detect(lineas, "^(IG|IF|II|TC)\\|")]

  # --- Índices ---
  if (length(lineas_idx) > 0) {
    df_idx <- map_dfr(lineas_idx, function(l) {
      partes <- str_split(l, "\\|")[[1]]
      if (length(partes) < 2) return(NULL)
      valor <- if (partes[1] == "TC") {
        as.numeric(str_extract(partes[2], "\\d+(\\.\\d+)?"))
      } else {
        suppressWarnings(as.numeric(partes[3]))
      }
      tibble(Fecha = fecha_archivo, Indice = partes[1], Valor = valor)
    })
  } else {
    df_idx <- NULL
  }

  # --- Precios de cierre (líneas R) ---
  mat_r <- str_split_fixed(lineas_r, "\\|", 18)
  df_precios <- tibble(
    Fecha  = fecha_archivo,
    Ticker = mat_r[, 3],
    Precio   = suppressWarnings(as.numeric(mat_r[, 5])),
    N_ops    = suppressWarnings(as.integer(mat_r[, 11])),
    Cantidad = suppressWarnings(as.numeric(mat_r[, 12])),
    Volumen  = suppressWarnings(as.numeric(mat_r[, 13]))
  )

  # --- Operaciones (R + P) ---
  extraer_ops <- function(lineas_raw, tipo) {
    if (length(lineas_raw) == 0) return(NULL)
    mat <- str_split_fixed(lineas_raw, "\\|", 18)
    tibble(
      Fecha    = fecha_archivo,
      Tipo_Op  = tipo,
      Ticker   = mat[, 3],
      N_ops    = suppressWarnings(as.integer(mat[, 11])),
      Cantidad = suppressWarnings(as.numeric(mat[, 12])),
      Volumen  = suppressWarnings(as.numeric(mat[, 13]))
    )
  }

  df_resumen <- bind_rows(extraer_ops(lineas_r, "R"), extraer_ops(lineas_p, "P"))

  list(precios = df_precios, indices = df_idx, resumen = df_resumen)
}

# ==============================================================================
# === 5. PROCESAR Y CONSOLIDAR
# ==============================================================================

archivos <- list.files(folder_dat, pattern = "^diario\\d{8}\\.dat$", full.names = TRUE) |>
  keep(function(x) {
    f <- str_extract(basename(x), "\\d{8}") |> ymd()
    f > fecha_inicio_corte & f <= fecha_ayer
  })

cat("Archivos .dat a procesar:", length(archivos), "\n")
cat("Procesando...\n")

data_raw <- map(archivos, procesar_archivo)

cat("Consolidando...\n")
df_precios_raw <- map_dfr(data_raw, "precios") |>
  filter(Ticker %in% tickers, !is.na(Precio))

df_indices_raw <- map_dfr(data_raw, "indices")

df_ops_raw <- map_dfr(data_raw, "resumen") |>
  filter(Ticker %in% tickers)

# Aviso: tickers negociados en los últimos 30 días que no están en TKR.csv
# (por ejemplo, una emisión recién inscrita). No se incluyen hasta agregarlos.
tickers_nuevos <- map_dfr(data_raw, "precios") |>
  filter(Fecha >= fecha_ayer - 30) |>
  pull(Ticker) |> unique() |> setdiff(c(tickers, ""))
if (length(tickers_nuevos) > 0) {
  message("AVISO: tickers en los boletines que no están en TKR.csv: ",
          paste(sort(tickers_nuevos), collapse = ", "))
}

# ==============================================================================
# === 6. VALIDACIÓN TEMPRANA
# Aborta antes de tocar cualquier CSV si los datos crudos están vacíos
# ==============================================================================

if (nrow(df_precios_raw) == 0) {
  stop("CRITICO: df_precios_raw vacio. ",
       "Posible cambio en formato .dat o fallo masivo de descarga. ",
       "CSVs anteriores NO sobreescritos.")
}
if (nrow(df_indices_raw) == 0) {
  stop("CRITICO: df_indices_raw vacio (sin TC ni IBC). ",
       "CSVs anteriores NO sobreescritos.")
}

cat("Datos crudos OK — filas precios:", nrow(df_precios_raw),
    "| filas indices:", nrow(df_indices_raw), "\n")

# ==============================================================================
# === 7. TRANSFORMACIONES
# ==============================================================================

# 7.1 Índices wide + corrección de escala IBC (la BVC cambió escala en jul-2025)
df_indices <- df_indices_raw |>
  pivot_wider(names_from = Indice, values_from = Valor) |>
  mutate(across(
    any_of(c("IG", "IF", "II")),
    ~ if_else(Fecha < as.Date("2025-07-28"), .x / 1000, .x)
  )) |>
  rename(IBC = any_of("IG"))

# 7.2 Precios diarios ajustados por eventos corporativos — ANTES del forward-fill
# Se ajusta cada precio observado según su fecha y luego se rellenan los días
# sin negociación. Si el ajuste se hiciera después del relleno, un precio viejo
# arrastrado más allá de la Fecha_ex quedaría sin ajustar (salto artificial).
df_precios_dia <- df_precios_raw |>
  group_by(Fecha, Ticker) |>
  summarise(
    Precio   = mean(Precio),
    N_ops    = if (all(is.na(N_ops))) NA_integer_ else sum(N_ops, na.rm = TRUE),
    Cantidad = sum(Cantidad, na.rm = TRUE),
    Volumen  = sum(Volumen,  na.rm = TRUE),
    .groups  = "drop"
  )

if (solo_precios_con_operaciones) {
  # Línea R con 0 operaciones = cierre no negociado (precio de referencia viejo)
  df_precios_dia <- df_precios_dia |>
    mutate(Precio = if_else(!is.na(N_ops) & N_ops == 0L, NA_real_, Precio))
}

# Cierre incoherente con lo negociado ese día: si el precio de cierre difiere
# más de 3x del precio promedio del día (Volumen / Cantidad), el cierre es un
# precio de referencia viejo (caso FFV.B 2024 tras su aumento de capital) y se
# usa el promedio negociado.
df_precios_dia <- df_precios_dia |>
  mutate(
    VWAP   = if_else(Cantidad > 0 & Volumen > 0, Volumen / Cantidad, NA_real_),
    Precio = if_else(!is.na(Precio) & !is.na(VWAP) &
                       (Precio / VWAP > 3 | Precio / VWAP < 1 / 3),
                     VWAP, Precio)
  ) |>
  select(-VWAP)

df_precios_aj <- df_precios_dia |>
  left_join(calcular_divisor(df_precios_dia), by = c("Ticker", "Fecha")) |>
  mutate(Precio = Precio / Divisor)

# 7.3 Panel de precios — SOLO días bursátiles reales
# left_join (no full_join + complete): no se fabrican filas de fines de semana
# ni feriados. El forward-fill aplica solo entre días con datos de mercado.
df_panel <- df_precios_aj |>
  select(Fecha, Ticker, Precio) |>
  pivot_wider(names_from = Ticker, values_from = Precio) |>
  left_join(df_indices, by = "Fecha") |>
  arrange(Fecha)

tickers_presentes <- intersect(tickers, names(df_panel))

# Garantizar existencia de columnas opcionales de índices
if (!"IF" %in% names(df_panel)) df_panel$IF <- NA_real_
if (!"II" %in% names(df_panel)) df_panel$II <- NA_real_

indices_orden <- intersect(c("TC", "IBC", "IF", "II"), names(df_panel))

df_panel <- df_panel |>
  select(all_of(c("Fecha", indices_orden, tickers_presentes))) |>
  # Forward-fill: ticker sin precio ese día usa el último precio negociado
  fill(all_of(tickers_presentes), .direction = "down")

# Los precios del panel ya vienen ajustados por eventos (7.2)
df_precios_bs <- df_panel

# 7.4 Precios en USD
# TC no se convierte: es la tasa de cambio (Bs/USD), no un precio en Bs
# IBC, IF, II tampoco: son índices, no precios en Bs
cols_no_convertir   <- c("Fecha", "TC", "IBC", "IF", "II")
tickers_a_convertir <- setdiff(names(df_precios_bs), cols_no_convertir)

df_precios_usd <- df_precios_bs |>
  mutate(across(
    all_of(tickers_a_convertir),
    ~ if_else(!is.na(TC) & TC > 0, .x / TC, NA_real_)
  ))

# 7.5 Redondeo consistente
#   Bs:      4 decimales (los precios ajustados hacia atrás pueden ser < Bs 1)
#   USD:     6 decimales (acciones baratas en 2024 valen fracciones de centavo)
#   TC:      4 decimales
#   Índices: 2 decimales
df_precios_bs <- df_precios_bs |>
  mutate(
    TC  = round(TC,  4),
    IBC = round(IBC, 2),
    IF  = round(IF,  2),
    II  = round(II,  2),
    across(all_of(tickers_presentes), ~ round(.x, 4))
  )

df_precios_usd <- df_precios_usd |>
  mutate(
    TC  = round(TC,  4),
    IBC = round(IBC, 2),
    IF  = round(IF,  2),
    II  = round(II,  2),
    across(all_of(tickers_a_convertir), ~ round(.x, 6))
  )

# 7.6 Alertas: saltos diarios del precio ajustado (solo días negociados) que
# podrían ser eventos corporativos aún no registrados en eventos_corporativos.csv
alertas_saltos <- df_precios_aj |>
  filter(!is.na(Precio), Precio > 0) |>
  arrange(Ticker, Fecha) |>
  group_by(Ticker) |>
  mutate(
    Fecha_anterior  = lag(Fecha),
    Precio_anterior = lag(Precio),
    Ratio           = Precio / Precio_anterior
  ) |>
  ungroup() |>
  filter(!is.na(Ratio),
         Ratio > umbral_alerta_salto | Ratio < 1 / umbral_alerta_salto,
         Fecha >= fecha_inicio_output) |>
  transmute(Ticker, Fecha_anterior, Fecha,
            Precio_anterior = round(Precio_anterior, 4),
            Precio          = round(Precio, 4),
            Ratio           = round(Ratio, 4))

cat("Alertas de saltos (precio ajustado, x", umbral_alerta_salto, "):",
    nrow(alertas_saltos), "\n")

# ==============================================================================
# === 8. OPERACIONES
# ==============================================================================

df_ops <- df_ops_raw |>
  group_by(Fecha, Ticker) |>
  summarise(
    Ops_Total     = sum(N_ops,    na.rm = TRUE),
    Cant_Total    = sum(Cantidad, na.rm = TRUE),
    Volumen_Total = sum(Volumen,  na.rm = TRUE),
    .groups = "drop"
  )

# Eventos en cantidades (inverso al precio: precio ÷ F → cantidad × F)
# El volumen en Bs no cambia: precio ajustado × cantidad ajustada = monto real.
df_ops <- df_ops |>
  left_join(calcular_divisor(df_ops), by = c("Ticker", "Fecha")) |>
  mutate(Cant_Total = Cant_Total * Divisor) |>
  select(-Divisor)

# Volumen USD + redondeo
# Días sin operaciones quedan en 0 (no NA) — sumas de columna funcionan directamente
df_ops <- df_ops |>
  left_join(df_panel |> select(Fecha, TC), by = "Fecha") |>
  mutate(
    Volumen_USD   = if_else(!is.na(TC) & TC > 0, round(Volumen_Total / TC, 2), 0),
    Volumen_Total = round(Volumen_Total, 2),
    Cant_Total    = round(Cant_Total,    2)
  ) |>
  select(-TC)

# Wide: una columna por ticker, 0 donde no hubo operaciones ese día
crear_wide <- function(data, col_valor) {
  data |>
    select(Fecha, Ticker, all_of(col_valor)) |>
    pivot_wider(
      names_from  = Ticker,
      values_from = all_of(col_valor),
      values_fill = 0
    ) |>
    arrange(Fecha)
}

ops_por_dia  <- crear_wide(df_ops, "Ops_Total")
cant_por_dia <- crear_wide(df_ops, "Cant_Total")
volumen_bs   <- crear_wide(df_ops, "Volumen_Total")
volumen_usd  <- crear_wide(df_ops, "Volumen_USD")

# ==============================================================================
# === 9. VALIDACIÓN FINAL
# Todos los outputs se validan antes de escribir el primer archivo
# ==============================================================================

validar_df <- function(df, nombre) {
  if (nrow(df) == 0)           stop("CRITICO: '", nombre, "' vacio — abortando sin sobreescribir.")
  if (!"Fecha" %in% names(df)) stop("CRITICO: '", nombre, "' sin columna Fecha.")
  cat("  OK:", nombre, "-", nrow(df), "filas,", ncol(df) - 1, "columnas\n")
}

cat("Validando outputs:\n")
validar_df(df_precios_bs,  "precios_bs")
validar_df(df_precios_usd, "precios_usd")
validar_df(ops_por_dia,    "operaciones")
validar_df(cant_por_dia,   "cantidades")
validar_df(volumen_bs,     "volumen_bs")
validar_df(volumen_usd,    "volumen_usd")

# ==============================================================================
# === 10. EXPORTAR CSVs (desde fecha_inicio_output)
# ==============================================================================

filtrar <- function(df) filter(df, Fecha >= fecha_inicio_output)

write_csv(filtrar(df_precios_bs),  file.path(ruta_salida, "precios_bs.csv"))
write_csv(filtrar(df_precios_usd), file.path(ruta_salida, "precios_usd.csv"))
write_csv(filtrar(ops_por_dia),    file.path(ruta_salida, "operaciones.csv"))
write_csv(filtrar(cant_por_dia),   file.path(ruta_salida, "cantidades.csv"))
write_csv(filtrar(volumen_bs),     file.path(ruta_salida, "volumen_bs.csv"))
write_csv(filtrar(volumen_usd),    file.path(ruta_salida, "volumen_usd.csv"))
write_csv(alertas_saltos,          file.path(ruta_salida, "alertas_saltos.csv"), na = "")

# ==============================================================================
# === 10b. APÉNDICE DE EVENTOS CORPORATIVOS (generado desde eventos_corporativos.csv)
# ==============================================================================

fmt_num <- function(x, dec = 2) {
  x <- suppressWarnings(as.numeric(x))
  ifelse(is.na(x), "",
         formatC(x, format = "f", digits = dec, big.mark = ".", decimal.mark = ","))
}
fmt_fac <- function(x) {
  x <- suppressWarnings(as.numeric(x))
  ifelse(is.na(x), "", str_trim(formatC(x, format = "fg", digits = 7, decimal.mark = ",")))
}
celda <- function(x) str_replace_all(coalesce(x, ""), "\\|", "/")

filas_md <- function(df) {
  if (nrow(df) == 0) return("_(ninguno)_")
  c(
    "| Ticker | Fecha ex | Evento | Detalle | Acciones antes -> despu\u00e9s | Cierre -> te\u00f3rico BVC | Factor | Confianza | Fuente |",
    "|---|---|---|---|---|---|---|---|---|",
    sprintf("| %s | %s | %s | %s | %s -> %s | %s -> %s | %s | %s | [BVC](%s) |",
            df$Ticker, coalesce(df$Fecha_ex, "-"), celda(df$Tipo_evento), celda(df$Descripcion),
            fmt_num(df$Acciones_antes, 0), fmt_num(df$Acciones_despues, 0),
            fmt_num(df$Precio_cierre_ref), if_else(is.na(df$Precio_teorico_BVC), "-", fmt_num(df$Precio_teorico_BVC)),
            fmt_fac(df$Factor_precio), df$Confianza, df$Fuente)
  )
}

ev_si <- eventos_todos |> filter(Aplica_ajuste == "SI") |> arrange(Ticker, Fecha_ex)
ev_no <- eventos_todos |> filter(Aplica_ajuste != "SI") |> arrange(Ticker, Fecha_ex)

apendice <- c(
  "# Ap\u00e9ndice - Eventos corporativos que afectan precio y valoraci\u00f3n",
  "",
  paste0("_Generado autom\u00e1ticamente desde `eventos_corporativos.csv` el ",
         format(Sys.Date(), "%Y-%m-%d"), "._"),
  "",
  "**M\u00e9todo.** `Factor` = precio de cierre con derecho / precio te\u00f3rico ex-derecho.",
  "Los precios anteriores a la *Fecha ex* se dividen por el factor (las cantidades se multiplican),",
  "de modo que toda la serie queda expresada en la base accionaria vigente hoy. Varios eventos se acumulan.",
  "Factor < 1 = contrasplit. *Fecha ex* = primera sesi\u00f3n posterior a la Fecha L\u00edmite de Transacci\u00f3n con Beneficio (FLTB).",
  "Los dividendos en efectivo no se ajustan (la serie es de precio, no de retorno total).",
  "",
  "## Eventos aplicados al ajuste",
  "",
  filas_md(ev_si),
  "",
  "## Eventos revisados sin ajuste (pendientes o sin efecto en el precio)",
  "",
  filas_md(ev_no),
  "",
  "Notas por evento: ver la columna `Notas` de `eventos_corporativos.csv`."
)
con_md <- file(file.path(ruta_salida, "APENDICE_EVENTOS_CORPORATIVOS.md"), open = "w", encoding = "UTF-8")
writeLines(enc2utf8(apendice), con_md)
close(con_md)

# ==============================================================================
# === 11. METADATA
# Archivo liviano para verificar frescura sin descargar los CSVs completos
# ==============================================================================

precios_filtrados <- filtrar(df_precios_bs)

metadata <- tibble(
  campo = c(
    "ultima_actualizacion",
    "fecha_mas_reciente",
    "fecha_mas_antigua",
    "dias_bursatiles_publicados",
    "tickers_activos",
    "eventos_corporativos_aplicados",
    "alertas_saltos",
    "generado_utc"
  ),
  valor = c(
    format(fecha_ayer,                         "%Y-%m-%d"),
    format(max(precios_filtrados$Fecha),        "%Y-%m-%d"),
    format(min(precios_filtrados$Fecha),        "%Y-%m-%d"),
    as.character(nrow(precios_filtrados)),
    as.character(length(tickers_presentes)),
    as.character(nrow(eventos)),
    as.character(nrow(alertas_saltos)),
    format(Sys.time(),                          "%Y-%m-%d %H:%M:%S UTC")
  )
)

write_csv(metadata, file.path(ruta_salida, "metadata.csv"))

cat("Proceso finalizado:", format(Sys.time(), "%Y-%m-%d %H:%M:%S UTC"), "\n")
