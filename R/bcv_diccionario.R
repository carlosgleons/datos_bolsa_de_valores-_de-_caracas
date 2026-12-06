# ==============================================================================
# BCV — DICCIONARIO DE DATOS
# ==============================================================================
# Una fila por serie: qué es (ES/EN), de dónde sale, frecuencia, unidad tal
# como la publica el BCV, cobertura, último dato y última descarga.
# ==============================================================================

MONEDAS <- c(usd = "dólar estadounidense", eur = "euro", cny = "yuan chino", try = "lira turca",
             rub = "rublo ruso", gbp = "libra esterlina", jpy = "yen japonés", chf = "franco suizo",
             cad = "dólar canadiense", brl = "real brasileño", ars = "peso argentino", clp = "peso chileno",
             cop = "peso colombiano", mxp = "peso mexicano", pen = "sol peruano", uyu = "peso uruguayo",
             bob = "boliviano", dop = "peso dominicano", nio = "córdoba nicaragüense",
             ttd = "dólar de Trinidad y Tobago", cuc = "peso cubano convertible", inr = "rupia india",
             ang = "florín antillano")
MONEDAS_EN <- c(usd = "US dollar", eur = "euro", cny = "Chinese yuan", try = "Turkish lira",
                rub = "Russian ruble", gbp = "pound sterling", jpy = "Japanese yen", chf = "Swiss franc",
                cad = "Canadian dollar", brl = "Brazilian real", ars = "Argentine peso", clp = "Chilean peso",
                cop = "Colombian peso", mxp = "Mexican peso", pen = "Peruvian sol", uyu = "Uruguayan peso",
                bob = "boliviano", dop = "Dominican peso", nio = "Nicaraguan córdoba",
                ttd = "Trinidad and Tobago dollar", cuc = "Cuban convertible peso", inr = "Indian rupee",
                ang = "Netherlands Antillean guilder")

FIJAS <- tribble(
  ~serie, ~descripcion_es, ~descripcion_en,
  "liq_monedas_billetes",          "Monedas y billetes en poder del público", "Currency held by the public",
  "liq_depositos_vista",           "Depósitos a la vista", "Demand deposits",
  "liq_depositos_ahorro_transf",   "Depósitos de ahorro transferibles", "Transferable savings deposits",
  "liq_dinero_m1",                 "Dinero (M1)", "Money (M1)",
  "liq_cuasidinero",               "Cuasidinero", "Quasi-money",
  "liq_liquidez_m2",               "Liquidez monetaria (M2)", "Broad money (M2)",
  "liq_var_semanal_m2",            "Variación semanal de la liquidez monetaria (M2)", "Weekly change in broad money (M2)",
  "base_monetaria",                "Base monetaria", "Monetary base",
  "base_reservas_internacionales_netas", "Reservas internacionales netas (fuente de la base)", "Net international reserves (base source)",
  "base_depositos_especiales_publico",   "Depósitos especiales del público en el BCV", "Special public deposits at the BCV",
  "base_monedas_billetes_circulacion",   "Monedas y billetes en circulación", "Currency in circulation",
  "inpc_general_nacional_indice",  "INPC nacional, índice general", "National CPI, headline index",
  "inpc_general_nacional_var_mensual", "INPC nacional, variación mensual", "National CPI, monthly change",
  "inpc_general_caracas_indice",   "IPC Área Metropolitana de Caracas, índice general", "Caracas metropolitan CPI, headline index",
  "inpc_general_caracas_var_mensual", "IPC Área Metropolitana de Caracas, variación mensual", "Caracas metropolitan CPI, monthly change"
)

describir_serie <- function(serie) {
  out <- tibble(serie = serie) |> left_join(FIJAS, by = "serie")
  m <- str_match(serie, "^tc_([a-z]{3})_(compra|venta)$")
  i <- !is.na(m[, 1])
  out$descripcion_es[i] <- paste0("Tipo de cambio de referencia, bolívares por ", MONEDAS[m[i, 2]], ", ", m[i, 3])
  out$descripcion_en[i] <- paste0("Reference exchange rate, bolívares per ", MONEDAS_EN[m[i, 2]], ", ",
                                  if_else(m[i, 3] == "compra", "bid", "ask"))
  i <- serie %in% c("tc_usd_historico_compra", "tc_usd_historico_venta")
  out$descripcion_es[i] <- paste0("Tipo de cambio de referencia Bs/US$ (serie histórica BCV), ",
                                  str_remove(serie[i], "tc_usd_historico_"))
  out$descripcion_en[i] <- paste0("Reference exchange rate Bs/US$ (BCV historical series), ",
                                  if_else(str_ends(serie[i], "compra"), "bid", "ask"))
  m <- str_match(serie, "^cotiz_([a-z]{3})_usd_(compra|venta)$")
  i <- !is.na(m[, 1])
  out$descripcion_es[i] <- paste0("Cotización internacional del ", MONEDAS[m[i, 2]], " frente al dólar, ", m[i, 3])
  out$descripcion_en[i] <- paste0("International quote, ", MONEDAS_EN[m[i, 2]], " vs US dollar, ",
                                  if_else(m[i, 3] == "compra", "bid", "ask"))
  m <- str_match(serie, "^tasa_inf_(.+)_(compra|venta)$")
  i <- !is.na(m[, 1])
  out$descripcion_es[i] <- paste0("Tasa informativa de ", str_replace_all(m[i, 2], "_", " "), ", bolívares por dólar, ", m[i, 3])
  out$descripcion_en[i] <- paste0("Bank-reported rate, ", str_replace_all(m[i, 2], "_", " "), ", bolívares per US dollar, ",
                                  if_else(m[i, 3] == "compra", "bid", "ask"))
  m <- str_match(serie, "^inpc_(.+)_(indice|var_mensual)$")
  i <- !is.na(m[, 1]) & is.na(out$descripcion_es)
  out$descripcion_es[i] <- paste0("INPC nacional, ", str_replace_all(m[i, 2], "_", " "),
                                  if_else(m[i, 3] == "indice", ", índice", ", variación mensual"))
  out$descripcion_en[i] <- paste0("National CPI, ", str_replace_all(m[i, 2], "_", " "),
                                  if_else(m[i, 3] == "indice", ", index", ", monthly change"))
  out
}

bcv_diccionario <- function(publicadas, registro) {
  ult_desc <- registro |> group_by(fuente = serie) |> summarise(ultima_descarga = max(fecha_descarga))
  publicadas |>
    arrange(serie, fecha) |>
    group_by(serie) |>
    summarise(fuente = first(fuente), frecuencia = first(frecuencia),
              unidad_publicada = paste(unique(unidad), collapse = " | "),
              unidad_continua = last(unidad_continua),
              desde = min(fecha), hasta = max(fecha), observaciones = n(),
              ultimo_valor_publicado = last(valor), ultimo_es_provisional = last(provisional),
              archivos_bcv = n_distinct(archivo), ultimo_archivo = last(archivo), .groups = "drop") |>
    left_join(describir_serie(unique(publicadas$serie)), by = "serie") |>
    left_join(ult_desc, by = "fuente") |>
    mutate(pagina_bcv = paste0(BCV_BASE, "/", map_chr(fuente, ~ bcv_fuentes[[.x]]$pagina)),
           transformacion = "ninguna (valor tal como lo publica el BCV)") |>
    relocate(serie, descripcion_es, descripcion_en, fuente, pagina_bcv, frecuencia) |>
    (\(x) x[order(x$fuente, x$serie, method = "radix"), ])()
}
