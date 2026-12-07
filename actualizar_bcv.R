# ==============================================================================
# ACTUALIZAR SERIES DEL BCV
# ==============================================================================
# Uso:
#   Rscript actualizar_bcv.R                 # descarga lo nuevo y regenera
#   Rscript actualizar_bcv.R --sin-descarga  # solo regenera desde raw/bcv/
#
# Salidas (data/bcv/):
#   <fuente>.csv            valores TAL COMO LOS PUBLICA EL BCV (formato largo)
#   <fuente>_continua.csv   versión aparte: montos en Bs de hoy (ver R/bcv_continuas.R)
#   diccionario_datos.csv   una fila por serie: descripción, unidad, cobertura...
#   saltos_sospechosos.csv  control de calidad de la versión continua
#   web/                    extractos en formato ancho que lee la página
#
# Cada fuente se procesa por separado: si una falla (BCV caído, formato
# nuevo), se conservan sus datos anteriores y las demás siguen.
# ==============================================================================

suppressPackageStartupMessages({
  library(readr)
})
# Los scripts tienen acentos en UTF-8; en una sesión con idioma "C" R los
# leería como bytes sueltos y escribiría "<c3><b3>" en los CSV.
if (!isTRUE(l10n_info()[["UTF-8"]])) invisible(Sys.setlocale("LC_CTYPE", "C.UTF-8"))
for (f in c("R/bcv_descarga.R", "R/bcv_parsers.R", "R/bcv_catalogo.R",
            "R/bcv_continuas.R", "R/bcv_diccionario.R", "R/bcv_web.R")) source(f)

SIN_DESCARGA <- "--sin-descarga" %in% commandArgs(trailingOnly = TRUE)
DIR_SALIDA <- "data/bcv"
dir.create(DIR_SALIDA, recursive = TRUE, showWarnings = FALSE)

# La frecuencia va en el diccionario, no en cada fila.
escribir <- function(d, ruta) {
  # Orden independiente del idioma del sistema (radix = orden C), para que
  # los diffs diarios muestren solo cambios reales
  d <- d[order(d$serie, d$fecha, method = "radix"), ] |> select(-any_of("frecuencia"))
  if (all(is.na(d$fecha_operacion))) d <- select(d, -fecha_operacion)
  write_csv(d, ruta, na = "")
}

leer_previo <- function(ruta) {
  if (!file.exists(ruta)) return(NULL)
  d <- read_csv(ruta, col_types = cols(.default = "c"))
  d |> mutate(fecha = as.Date(fecha), valor = as.numeric(valor), provisional = as.logical(provisional),
              across(any_of("fecha_operacion"), as.Date))
}

resumen <- list()
publicadas <- list()

for (id in names(bcv_fuentes)) {
  message("\n== ", id)
  ruta <- file.path(DIR_SALIDA, paste0(id, ".csv"))
  previo <- leer_previo(ruta)
  nuevo <- tryCatch({
    archivos <- if (SIN_DESCARGA) bcv_copias_locales(id) else bcv_actualizar_fuente(id)
    d <- bcv_procesar_fuente(id, archivos) |>
      mutate(archivo = basename(archivo)) |>
      select(-hoja) |>
      distinct(serie, fecha, .keep_all = TRUE)
    if (nrow(d) == 0) stop("ningún dato procesado")
    # Protección: un resultado mucho más corto que el anterior indica un
    # problema de lectura, no una revisión del BCV.
    if (!is.null(previo) && nrow(d) < 0.95 * nrow(previo)) {
      stop("el resultado tiene ", nrow(d), " filas y el anterior ", nrow(previo), "; se conserva el anterior")
    }
    d
  }, error = function(e) {
    message("  ERROR en ", id, ": ", conditionMessage(e))
    NULL
  })

  estado <- if (is.null(nuevo)) "error: se conservan los datos anteriores" else "ok"
  d <- nuevo %||% previo
  if (is.null(d)) { resumen[[id]] <- tibble(fuente = id, estado = estado); next }
  if (!"fecha_operacion" %in% names(d)) d$fecha_operacion <- as.Date(NA)
  if (!"frecuencia" %in% names(d)) d$frecuencia <- bcv_fuentes[[id]]$frecuencia

  if (!is.null(nuevo)) {
    escribir(d, ruta)
    escribir(bcv_continua(d) |> select(-factor_aplicado, -es_monto), file.path(DIR_SALIDA, paste0(id, "_continua.csv")))
  }
  publicadas[[id]] <- d |> mutate(fuente = id)
  resumen[[id]] <- tibble(fuente = id, estado = estado, series = n_distinct(d$serie),
                          filas = nrow(d), ultimo_dato = max(d$fecha))
}

todo <- bind_rows(publicadas)
if (nrow(todo) > 0) {
  continua <- bcv_continua(todo)
  todo$unidad_continua <- continua$unidad
  write_csv(bcv_diccionario(todo, bcv_registro()), file.path(DIR_SALIDA, "diccionario_datos.csv"), na = "")
  saltos <- bcv_saltos_sospechosos(continua)
  write_csv(saltos, file.path(DIR_SALIDA, "saltos_sospechosos.csv"), na = "")
  if (nrow(saltos) > 0) message("\nAVISO: ", nrow(saltos), " saltos sospechosos (ver data/bcv/saltos_sospechosos.csv)")
}

bcv_extractos_web(DIR_SALIDA)

message("\n== Resumen")
print(bind_rows(resumen), n = Inf, width = Inf)
