# ==============================================================================
# BCV — CATÁLOGO DE FUENTES
# ==============================================================================
# Cada fuente dice en qué página del BCV buscar los enlaces, qué patrón deben
# cumplir y qué parser lee cada archivo. Las direcciones exactas de los
# archivos se leen de la página en cada corrida; aquí no hay ninguna dirección
# de archivo escrita a mano.
#
# refrescar(url): TRUE si el archivo debe volver a descargarse aunque ya exista
#   una copia. Los trimestres cerrados del tipo de cambio no cambian, así que
#   solo se revisan los del año en curso y el anterior. El resto se revisa
#   siempre (el BCV corrige y sobrescribe archivos con el mismo nombre).
# conservar: "todas" guarda cada versión distinta del archivo; "ultima" solo la
#   más reciente (archivos diarios que únicamente agregan filas).
# parsers: lista patrón-de-nombre-de-archivo -> función. Un archivo que no
#   coincide con ningún patrón se descarga y guarda, pero no se procesa.
# ==============================================================================

anio_actual <- function() as.integer(format(Sys.Date(), "%Y"))

bcv_fuentes <- list(
  tc_smc = list(
    frecuencia = "diaria",
    nombre    = "Tipo de cambio de referencia (SMC)",
    pagina    = "estadisticas/tipo-cambio-de-referencia-smc",
    patron    = "2_1_2[a-d][0-9]{2}_smc[^/]*\\.xlsx?$",
    paginado  = TRUE,
    conservar = "ultima",
    refrescar = function(url) {
      aa <- as.integer(str_match(url, "2_1_2[a-d]([0-9]{2})_smc")[, 2]) + 2000L
      is.na(aa) || aa >= anio_actual() - 1L
    },
    parsers = list("2_1_2[a-d][0-9]{2}_smc" = parse_tc_smc)
  ),
  tc_historico = list(
    frecuencia = "diaria",
    nombre    = "Tipo de cambio de referencia Bs/US$, serie histórica",
    # 2016 en adelante: 2_1_1_tdc (otras monedas). 1997-2015: el BCV publica el
    # tipo de cambio oficial junto a las reservas internacionales (2_1_1s, 2_1_1_s1).
    pagina    = c("estadisticas/otras-monedas", "estadisticas/reservas-internacionales"),
    patron    = "2_1_1_tdc\\.xlsx?$|/2_1_1s\\.xls$|/2_1_1_s1\\.xls$",
    paginado  = FALSE,
    conservar = "todas",
    refrescar = function(url) grepl("2_1_1_tdc", url),  # 2_1_1s y 2_1_1_s1 son series cerradas
    parsers = list(
      "2_1_1_tdc"           = parse_tc_historico,
      "_2_1_1(s|_s1)\\.xls" = function(f) parse_reservas_tc(f) |> filter(str_starts(serie, "tc_"))
    )
  ),
  tasas_informativas = list(
    frecuencia = "diaria",
    nombre    = "Tasas informativas del sistema bancario",
    pagina    = "tasas-informativas-sistema-bancario",
    patron    = "/export/tasas-informativas",
    paginado  = FALSE,
    conservar = "ultima",
    refrescar = function(url) TRUE,
    parsers = list("tasas_sistema_bancario" = parse_tasas_informativas)
  ),
  inpc = list(
    frecuencia = "mensual",
    nombre    = "Índice nacional de precios al consumidor",
    pagina    = "estadisticas/consumidor",
    patron    = "\\.xlsx?$",
    paginado  = FALSE,
    conservar = "todas",
    refrescar = function(url) TRUE,
    parsers = list(
      "_4_5_7\\.xls"  = function(f) parse_inpc_general(f, "inpc_general_nacional"),
      "_4_1_7\\.xls"  = function(f) parse_inpc_general(f, "inpc_general_caracas"),
      # El índice general ya sale de 4_5_7; aquí solo los grupos
      "_4_5_3\\.xls"  = function(f) parse_inpc_agrupaciones(f, "indice") |>
                                      filter(!str_starts(serie, "inpc_general")),
      "_4_5_1\\.xls"  = function(f) parse_inpc_agrupaciones(f, "var_mensual") |>
                                      filter(!str_starts(serie, "inpc_general"))
    )
  ),
  liquidez = list(
    frecuencia = "semanal",
    nombre    = "Liquidez monetaria",
    pagina    = "estadisticas/liquidez-monetaria",
    patron    = "\\.xlsx?$",
    paginado  = FALSE,
    conservar = "todas",
    refrescar = function(url) !grepl("_serie_[0-9]{4}-[0-9]{4}", url),  # series históricas cerradas
    parsers = list("liquidez_monetaria_semanal" = parse_liquidez_semanal)
  ),
  base_monetaria = list(
    frecuencia = "semanal",
    nombre    = "Base monetaria",
    pagina    = "estadisticas/base-monetaria",
    patron    = "\\.xlsx?$",
    paginado  = FALSE,
    conservar = "todas",
    refrescar = function(url) !grepl("_serie_[0-9]{4}-[0-9]{4}", url),
    parsers = list(
      "base_monetaria_semanal"                 = parse_base_semanal,
      "(usos|fuentes)_de_la_base.*1997-2000"   = parse_base_1997_2000
    )
  ),
  reservas_internacionales = list(
    frecuencia = "diaria",
    nombre    = "Reservas internacionales (BCV, FIEM/FEM y total)",
    pagina    = "estadisticas/reservas-internacionales",
    patron    = "/2_1_1(s|_s1)?\\.xlsx?$",
    paginado  = FALSE,
    conservar = "ultima",
    refrescar = function(url) !grepl("/2_1_1(s|_s1)\\.xls$", url),
    parsers = list("_2_1_1(s|_s1)?\\.xlsx?$" = function(f) parse_reservas_tc(f) |> filter(str_starts(serie, "ri_")))
  ),
  reservas_excedentes = list(
    frecuencia = "diaria",
    nombre    = "Reservas bancarias excedentes",
    pagina    = "estadisticas/reservas-bancarias-excedentes",
    patron    = "/1_1_4\\.xlsx?$",
    paginado  = FALSE,
    conservar = "ultima",
    refrescar = function(url) TRUE,
    parsers = list("_1_1_4\\.xls" = parse_reservas_excedentes)
  ),
  interbancario = list(
    frecuencia = "diaria",
    nombre    = "Operaciones interbancarias a un día (overnight)",
    pagina    = "estadisticas/tasas-de-interes",
    patron    = "/1_3_29\\.xlsx?$",
    paginado  = FALSE,
    conservar = "ultima",
    refrescar = function(url) TRUE,
    parsers = list("_1_3_29\\.xls" = parse_interbancario_1d)
  ),
  tasas_interes = list(
    frecuencia = "mensual",
    nombre    = "Tasas de interés activas y pasivas de la banca universal",
    pagina    = "estadisticas/tasas-de-interes",
    patron    = "/1_1_6_mensual\\.xlsx?$|/1_1_7_mensual_nuevo\\.xlsx?$|/1_1_9_mensual\\.xlsx?$",
    paginado  = FALSE,
    conservar = "todas",
    refrescar = function(url) !grepl("1_1_9_", url),  # 1_1_9 cerró en marzo de 2020
    parsers = list(
      "_1_1_6_mensual"       = function(f) parse_tasas_mensual(f, TASAS_PASIVAS),
      "_1_1_7_mensual_nuevo" = function(f) parse_tasas_mensual(f, TASAS_ACTIVAS_NUEVO),
      "_1_1_9_mensual"       = function(f) parse_tasas_mensual(f, TASAS_ACTIVAS_2004_2020)
    )
  )
)

# Descarga (o reutiliza) todos los archivos de una fuente.
# Devuelve tibble(url, texto, archivo_local) con la copia vigente de cada archivo.
bcv_actualizar_fuente <- function(id) {
  f <- bcv_fuentes[[id]]
  enlaces <- map_dfr(f$pagina, function(p)
    if (isTRUE(f$paginado)) bcv_enlaces_paginado(p, f$patron) else bcv_enlaces(p, f$patron)) |>
    distinct(url, .keep_all = TRUE)
  if (nrow(enlaces) == 0) stop("BCV: no se encontraron enlaces para '", id, "' en ", paste(f$pagina, collapse = ", "))
  reg <- bcv_registro()
  locales <- vapply(enlaces$url, function(u) {
    previo <- reg |> filter(url == u, serie == id) |> slice_tail(n = 1)  # cada fuente guarda su copia
    if (nrow(previo) == 1 && file.exists(previo$archivo_local) && !f$refrescar(u)) {
      return(previo$archivo_local)
    }
    Sys.sleep(1)
    tryCatch(bcv_descargar(u, id, conservar = f$conservar),
             error = function(e) {
               message("  aviso: ", conditionMessage(e))
               if (nrow(previo) == 1 && file.exists(previo$archivo_local)) previo$archivo_local else NA_character_
             })
  }, character(1))
  tibble(url = enlaces$url, texto = enlaces$texto, archivo_local = unname(locales))
}

# Copias locales vigentes de una fuente según el registro, sin descargar nada.
bcv_copias_locales <- function(id) {
  bcv_registro() |>
    filter(serie == id) |>
    group_by(url) |> slice_tail(n = 1) |> ungroup() |>
    filter(file.exists(archivo_local)) |>
    transmute(url, texto = NA_character_, archivo_local)
}

# Aplica a cada archivo el parser que le corresponde.
bcv_procesar_fuente <- function(id, archivos) {
  parsers <- bcv_fuentes[[id]]$parsers
  map_dfr(na.omit(archivos$archivo_local), function(a) {
    k <- names(parsers)[vapply(names(parsers), function(p) str_detect(basename(a), p), logical(1))]
    if (!length(k)) return(NULL)
    message("  ", basename(a))
    parsers[[k[1]]](a)
  })
}
