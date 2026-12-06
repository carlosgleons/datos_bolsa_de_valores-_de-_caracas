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
    pagina    = "estadisticas/otras-monedas",
    patron    = "2_1_1_tdc\\.xlsx?$",
    paginado  = FALSE,
    conservar = "todas",
    refrescar = function(url) TRUE,
    parsers = list("2_1_1_tdc" = parse_tc_historico)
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
  )
)

# Descarga (o reutiliza) todos los archivos de una fuente.
# Devuelve tibble(url, texto, archivo_local) con la copia vigente de cada archivo.
bcv_actualizar_fuente <- function(id) {
  f <- bcv_fuentes[[id]]
  enlaces <- if (isTRUE(f$paginado)) bcv_enlaces_paginado(f$pagina, f$patron) else bcv_enlaces(f$pagina, f$patron)
  if (nrow(enlaces) == 0) stop("BCV: no se encontraron enlaces para '", id, "' en ", f$pagina)
  reg <- bcv_registro()
  locales <- vapply(enlaces$url, function(u) {
    previo <- reg |> filter(url == u) |> slice_tail(n = 1)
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
