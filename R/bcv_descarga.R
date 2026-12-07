# ==============================================================================
# BCV — DESCARGA: cliente HTTP, extracción de enlaces y copias fechadas
# ==============================================================================
# - Las direcciones de los archivos NO se escriben a mano: se leen de cada
#   página del BCV en cada corrida (el BCV cambia los nombres de archivo).
# - El BCV sobrescribe archivos con el mismo nombre. Cada archivo descargado
#   se compara por hash SHA-256 con la última copia registrada; si cambió, se
#   guarda una copia nueva en raw/bcv/<serie>/<AAAA-MM-DD>_<archivo>.
#   Así se conservan las revisiones sin duplicar archivos idénticos.
# - Verificación SSL siempre activa. El servidor del BCV envía un certificado
#   intermedio equivocado; se completa la cadena con el intermedio público de
#   Sectigo guardado en certs/ (no se desactiva ninguna verificación).
# ==============================================================================

suppressPackageStartupMessages({
  library(httr)
  library(xml2)
  library(dplyr)
  library(readr)
  library(stringr)
  library(digest)
})

BCV_BASE       <- "https://www.bcv.org.ve"
BCV_UA         <- "bvc-data/1.0 (+https://github.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas)"
BCV_RAW_DIR    <- "raw/bcv"
BCV_REGISTRO   <- "raw/bcv/registro_descargas.csv"
BCV_CERT_EXTRA <- "certs/sectigo_ov_r36.pem"

# Paquete de certificados = raíces del sistema + intermedio de Sectigo.
bcv_ca_bundle <- local({
  ruta <- NULL
  function() {
    if (!is.null(ruta) && file.exists(ruta)) return(ruta)
    candidatos <- c(Sys.getenv("CURL_CA_BUNDLE"), Sys.getenv("SSL_CERT_FILE"),
                    "/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls/certs/ca-bundle.crt",
                    "/etc/ssl/cert.pem")
    sistema <- candidatos[nzchar(candidatos) & file.exists(candidatos)][1]
    if (is.na(sistema)) stop("No se encontró el almacén de certificados del sistema.")
    if (!file.exists(BCV_CERT_EXTRA)) stop("Falta ", BCV_CERT_EXTRA)
    ruta <<- tempfile(fileext = ".pem")
    writeLines(c(readLines(sistema, warn = FALSE), readLines(BCV_CERT_EXTRA, warn = FALSE)), ruta)
    ruta
  }
})

# GET con reintentos y espera exponencial. Reintenta errores de red, 429 y 5xx.
bcv_get <- function(url, intentos = 4, espera = 5, timeout_s = 120) {
  ultimo_error <- NULL
  for (i in seq_len(intentos)) {
    r <- tryCatch(
      GET(url, user_agent(BCV_UA), timeout(timeout_s),
          config(cainfo = bcv_ca_bundle(), followlocation = TRUE)),
      error = function(e) e
    )
    if (!inherits(r, "error")) {
      cod <- status_code(r)
      if (cod == 200) return(r)
      ultimo_error <- paste("HTTP", cod)
      if (!(cod == 429 || cod >= 500)) break  # 4xx distinto de 429: no reintentar
    } else {
      ultimo_error <- conditionMessage(r)
    }
    if (i < intentos) Sys.sleep(espera * 2^(i - 1))
  }
  stop("BCV: no se pudo descargar ", url, " (", ultimo_error, ")")
}

# Enlaces de una página del BCV que cumplen un patrón (por defecto .xls/.xlsx).
bcv_enlaces <- function(ruta_pagina, patron = "\\.xlsx?$") {
  url_pagina <- paste0(BCV_BASE, "/", sub("^/", "", ruta_pagina))
  html <- read_html(content(bcv_get(url_pagina), as = "raw"))
  a    <- xml_find_all(html, "//a[@href]")
  tibble(
    texto = str_squish(xml_text(a)),
    url   = url_absolute(xml_attr(a, "href"), url_pagina)
  ) |>
    mutate(url = str_replace_all(url, " ", "%20")) |>
    filter(str_detect(tolower(url), patron)) |>
    distinct(url, .keep_all = TRUE)
}

# Igual que bcv_enlaces(), pero recorre la paginación de la página (?page=N).
bcv_enlaces_paginado <- function(ruta_pagina, patron = "\\.xlsx?$", max_paginas = 30) {
  base <- sub("\\?.*$", "", ruta_pagina)
  out  <- list()
  for (p in 0:(max_paginas - 1)) {
    ruta <- if (p == 0) base else paste0(base, "?page=", p)
    e <- bcv_enlaces(ruta, patron)
    if (nrow(e) == 0 || (length(out) && all(e$url %in% bind_rows(out)$url))) break
    out[[length(out) + 1]] <- e
    Sys.sleep(1)
  }
  bind_rows(out) |> distinct(url, .keep_all = TRUE)
}

bcv_registro <- function() {
  if (!file.exists(BCV_REGISTRO)) {
    return(tibble(fecha_descarga = character(), serie = character(), url = character(),
                  archivo_local = character(), sha256 = character(), bytes = numeric()))
  }
  read_csv(BCV_REGISTRO, col_types = cols(.default = "c", bytes = "d"))
}

# Descarga un archivo y guarda copia fechada solo si su contenido cambió.
# Devuelve la ruta de la copia local vigente (nueva o anterior).
# conservar = "ultima": borra la copia anterior del mismo archivo (para
# archivos diarios que solo agregan filas); el registro guarda igual el hash
# de cada versión.
bcv_descargar <- function(url, serie, fecha = Sys.Date(), conservar = c("todas", "ultima")) {
  conservar <- match.arg(conservar)
  r     <- bcv_get(url)
  bytes <- content(r, as = "raw")
  if (length(bytes) < 512) stop("BCV: archivo vacío o truncado: ", url)
  hash  <- digest(bytes, algo = "sha256", serialize = FALSE)

  reg   <- bcv_registro()
  previo <- reg |> filter(url == !!url, serie == !!serie) |> slice_tail(n = 1)
  if (nrow(previo) == 1 && previo$sha256 == hash && file.exists(previo$archivo_local)) {
    return(previo$archivo_local)
  }

  nombre  <- URLdecode(basename(sub("\\?.*$", "", url)))
  cd <- headers(r)[["content-disposition"]]
  if (!grepl("\\.[A-Za-z0-9]{2,5}$", nombre) && !is.null(cd)) {
    nombre <- str_match(cd, 'filename="?([^";]+)')[, 2]
  }
  destino <- file.path(BCV_RAW_DIR, serie, paste0(format(fecha, "%Y-%m-%d"), "_", nombre))
  dir.create(dirname(destino), recursive = TRUE, showWarnings = FALSE)
  writeBin(bytes, destino)
  if (conservar == "ultima" && nrow(previo) == 1 && file.exists(previo$archivo_local) &&
      previo$archivo_local != destino) {
    file.remove(previo$archivo_local)
  }

  fila <- tibble(fecha_descarga = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
                 serie = serie, url = url, archivo_local = destino,
                 sha256 = hash, bytes = length(bytes))
  dir.create(dirname(BCV_REGISTRO), recursive = TRUE, showWarnings = FALSE)
  write_csv(bind_rows(reg, fila), BCV_REGISTRO, na = "")
  message("  nueva copia: ", destino)
  destino
}
