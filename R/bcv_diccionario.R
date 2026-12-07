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
  "inpc_general_caracas_var_mensual", "IPC Área Metropolitana de Caracas, variación mensual", "Caracas metropolitan CPI, monthly change",
  "tc_usd_preferencial_2010_compra", "Tipo de cambio oficial preferencial Bs/US$ de 2010 (régimen dual, 2,60), compra", "Preferential official exchange rate Bs/US$ in 2010 (dual regime, 2.60), bid",
  "tc_usd_preferencial_2010_venta",  "Tipo de cambio oficial preferencial Bs/US$ de 2010 (régimen dual, 2,60), venta", "Preferential official exchange rate Bs/US$ in 2010 (dual regime, 2.60), ask",
  "ri_bcv",                        "Reservas internacionales en poder del BCV", "International reserves held by the BCV",
  "ri_fiem_fem",                   "Reservas en el FIEM/FEM (fondo de estabilización macroeconómica)", "Reserves in the FIEM/FEM (macroeconomic stabilization fund)",
  "ri_total",                      "Reservas internacionales totales", "Total international reserves",
  "reservas_excedentes_monto",     "Reservas bancarias excedentes (por encima del encaje legal)", "Excess bank reserves (above the legal reserve requirement)",
  "interbancario_1d_monto",        "Operaciones interbancarias a un día, monto negociado", "Overnight interbank operations, amount traded",
  "interbancario_1d_tasa_min",     "Operaciones interbancarias a un día, tasa mínima", "Overnight interbank rate, minimum",
  "interbancario_1d_tasa_max",     "Operaciones interbancarias a un día, tasa máxima", "Overnight interbank rate, maximum",
  "interbancario_1d_tasa_prom",    "Operaciones interbancarias a un día, tasa promedio", "Overnight interbank rate, average",
  "tasa_pasiva_ahorro",            "Tasa pasiva: depósitos de ahorro", "Deposit rate: savings deposits",
  "tasa_pasiva_ctas_corrientes",   "Tasa pasiva: cuentas corrientes remuneradas", "Deposit rate: interest-bearing current accounts",
  "tasa_pasiva_plazo_total",       "Tasa pasiva: depósitos a plazo, total", "Deposit rate: time deposits, total",
  "tasa_pasiva_plazo_menor_30d",   "Tasa pasiva: depósitos a plazo menor a 30 días", "Deposit rate: time deposits under 30 days",
  "tasa_pasiva_plazo_30d",         "Tasa pasiva: depósitos a plazo de 30 días", "Deposit rate: 30-day time deposits",
  "tasa_pasiva_plazo_60d",         "Tasa pasiva: depósitos a plazo de 60 días", "Deposit rate: 60-day time deposits",
  "tasa_pasiva_plazo_90d",         "Tasa pasiva: depósitos a plazo de 90 días", "Deposit rate: 90-day time deposits",
  "tasa_pasiva_plazo_mayor_90d",   "Tasa pasiva: depósitos a plazo mayor a 90 días", "Deposit rate: time deposits over 90 days",
  "tasa_pasiva_captaciones_vista", "Tasa pasiva: captaciones nominativas a la vista", "Deposit rate: registered sight deposits",
  "tasa_pasiva_otros",             "Tasa pasiva: otros instrumentos", "Deposit rate: other instruments",
  "tasa_activa",                   "Tasa activa promedio ponderada", "Weighted average lending rate",
  "tasa_activa_pagares",           "Tasa activa: pagarés", "Lending rate: promissory notes",
  "tasa_activa_prestamos",         "Tasa activa: préstamos", "Lending rate: loans",
  "tasa_activa_descuentos",        "Tasa activa: descuentos", "Lending rate: discounts",
  "tasa_activa_tarjetas",          "Tasa activa: tarjetas de crédito", "Lending rate: credit cards",
  "tasa_activa_modal",             "Tasa activa modal", "Modal lending rate",
  "tasa_activa_2004_2020",         "Tasa activa, serie 2004-2020 (metodología anterior)", "Lending rate, 2004-2020 series (previous methodology)",
  "tasa_activa_2004_2020_pj",      "Tasa activa 2004-2020: persona jurídica, total", "Lending rate 2004-2020: legal entities, total",
  "tasa_activa_2004_2020_pj_corporativo", "Tasa activa 2004-2020: cliente corporativo", "Lending rate 2004-2020: corporate clients",
  "tasa_activa_2004_2020_pj_no_corporativo", "Tasa activa 2004-2020: cliente no corporativo", "Lending rate 2004-2020: non-corporate clients",
  "tasa_activa_2004_2020_pn",      "Tasa activa 2004-2020: persona natural", "Lending rate 2004-2020: individuals"
)

describir_serie <- function(serie) {
  out <- tibble(serie = serie) |> left_join(FIJAS, by = "serie")
  m <- str_match(serie, "^tc_([a-z]{3})_(compra|venta)$")
  i <- !is.na(m[, 1])
  out$descripcion_es[i] <- paste0("Tipo de cambio de referencia, bolívares por ", MONEDAS[m[i, 2]], ", ", m[i, 3])
  out$descripcion_en[i] <- paste0("Reference exchange rate, bolívares per ", MONEDAS_EN[m[i, 2]], ", ",
                                  if_else(m[i, 3] == "compra", "bid", "ask"))
  i <- serie %in% c("tc_usd_historico_compra", "tc_usd_historico_venta")
  out$descripcion_es[i] <- paste0("Tipo de cambio oficial Bs/US$ (serie histórica BCV desde 1997; de referencia desde 2016), ",
                                  str_remove(serie[i], "tc_usd_historico_"))
  out$descripcion_en[i] <- paste0("Official exchange rate Bs/US$ (BCV historical series since 1997; reference rate since 2016), ",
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
    mutate(pagina_bcv = map_chr(fuente, ~ paste0(BCV_BASE, "/", bcv_fuentes[[.x]]$pagina, collapse = " | ")),
           transformacion = "ninguna (valor tal como lo publica el BCV)") |>
    relocate(serie, descripcion_es, descripcion_en, fuente, pagina_bcv, frecuencia) |>
    (\(x) x[order(x$fuente, x$serie, method = "radix"), ])()
}
