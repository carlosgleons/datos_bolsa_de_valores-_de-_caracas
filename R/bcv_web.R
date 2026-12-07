# ==============================================================================
# EXTRACTOS PARA LA PÁGINA WEB
# ==============================================================================
# La página (index.html) no procesa nada: lee estos archivos tal cual.
# Son subconjuntos de las versiones continuas (data/bcv/*_continua.csv),
# pasados a formato ancho (una columna por serie). No se interpola ni se
# rellena nada: una celda vacía es un dato que el BCV no publicó ese día.
#
#   data/bcv/web/bcv_diaria.csv    tipo de cambio, reservas, interbancario
#   data/bcv/web/bcv_semanal.csv   liquidez y base monetaria
#   data/bcv/web/bcv_mensual.csv   INPC y tasas de interés
#   data/bcv/web/bcv_bancos.csv    tasas informativas por banco, última fecha
# ==============================================================================

suppressPackageStartupMessages({
  library(dplyr)
  library(tidyr)
  library(readr)
})

WEB_SERIES <- list(
  bcv_diaria = c(tc_usd_venta = "tc_smc", tc_eur_venta = "tc_smc",
                 tc_usd_historico_venta = "tc_historico",
                 ri_total = "reservas_internacionales",
                 interbancario_1d_tasa_prom = "interbancario",
                 interbancario_1d_monto = "interbancario",
                 reservas_excedentes_monto = "reservas_excedentes"),
  bcv_semanal = c(liq_liquidez_m2 = "liquidez", liq_dinero_m1 = "liquidez",
                  base_monetaria = "base_monetaria"),
  bcv_mensual = c(inpc_general_nacional_indice = "inpc",
                  inpc_general_nacional_var_mensual = "inpc",
                  tasa_activa = "tasas_interes",
                  tasa_pasiva_ahorro = "tasas_interes",
                  tasa_pasiva_plazo_90d = "tasas_interes")
)

# Formato ancho: una fila por fecha, una columna por serie, en el orden pedido.
# Si una fecha se repite en una serie, queda la última fila del archivo
# (la publicación más reciente).
bcv_ancho <- function(largo, series) {
  largo |>
    filter(serie %in% series) |>
    group_by(fecha, serie) |> slice_tail(n = 1) |> ungroup() |>
    select(fecha, serie, valor) |>
    pivot_wider(names_from = serie, values_from = valor) |>
    select(fecha, any_of(series)) |>
    arrange(fecha)
}

# Última fecha con tasas informativas: un banco por fila, compra y venta.
bcv_bancos_ultimo <- function(largo) {
  d <- largo |> filter(startsWith(serie, "tasa_inf_"))
  if (!nrow(d)) return(tibble(fecha = as.Date(character()), banco = character(), compra = numeric(), venta = numeric()))
  f <- max(d$fecha)
  d |>
    filter(fecha == f) |>
    mutate(lado = sub(".*_", "", serie), banco = sub("^tasa_inf_(.*)_(compra|venta)$", "\\1", serie)) |>
    group_by(banco, lado) |> slice_tail(n = 1) |> ungroup() |>
    select(fecha, banco, lado, valor) |>
    pivot_wider(names_from = lado, values_from = valor) |>
    select(fecha, banco, any_of(c("compra", "venta"))) |>
    arrange(banco)
}

bcv_extractos_web <- function(dir_datos = "data/bcv", dir_web = file.path(dir_datos, "web")) {
  dir.create(dir_web, recursive = TRUE, showWarnings = FALSE)
  leer <- function(fuente) {
    ruta <- file.path(dir_datos, paste0(fuente, "_continua.csv"))
    if (!file.exists(ruta)) return(NULL)
    read_csv(ruta, col_types = cols(fecha = col_date(), valor = col_double(), .default = col_character()))
  }
  cache <- list()
  for (archivo in names(WEB_SERIES)) {
    series <- WEB_SERIES[[archivo]]
    for (f in setdiff(unique(series), names(cache))) cache[f] <- list(leer(f))
    largo <- bind_rows(cache[unique(series)])
    if (!nrow(largo)) next
    write_csv(bcv_ancho(largo, names(series)), file.path(dir_web, paste0(archivo, ".csv")), na = "")
  }
  inf <- leer("tasas_informativas")
  if (!is.null(inf)) write_csv(bcv_bancos_ultimo(inf), file.path(dir_web, "bcv_bancos.csv"), na = "")
  invisible(list.files(dir_web, full.names = TRUE))
}
