# ==============================================================================
# BCV — PARSERS POR SERIE
# ==============================================================================
# Cada parser recibe la ruta de una copia local de un archivo del BCV y devuelve
# un tibble largo con el esquema común:
#
#   fecha            Date   fecha del dato (tipo de cambio: fecha valor)
#   serie            chr    identificador estable de la serie
#   valor            dbl    valor TAL COMO LO PUBLICA EL BCV (sin reescalar)
#   unidad           chr    unidad del valor publicado
#   frecuencia       chr    diaria | semanal | mensual
#   provisional      lgl    TRUE si el BCV marca el dato como provisional (*)
#   fecha_operacion  Date   solo tipo de cambio: fecha de operación
#   archivo          chr    copia local de la que sale el dato
#   hoja             chr    hoja del archivo
#
# Ningún parser transforma los valores. La versión continua (reexpresada a la
# unidad monetaria vigente) se construye aparte, en bcv_continuas.R.
# ==============================================================================

suppressPackageStartupMessages({
  library(readxl)
  library(dplyr)
  library(tidyr)
  library(stringr)
  library(purrr)
  library(xml2)
})

MESES <- c(enero = 1, febrero = 2, marzo = 3, abril = 4, mayo = 5, junio = 6, julio = 7,
           agosto = 8, septiembre = 9, setiembre = 9, octubre = 10, noviembre = 11, diciembre = 12)

# Reconversiones monetarias (Gaceta Oficial): fecha de entrada en vigencia.
EXPRESIONES <- tibble(
  expresion = c("Bs (hasta 2007)", "Bs.F (2008)", "Bs.S (2018)", "Bs (2021)"),
  desde     = as.Date(c("1900-01-01", "2008-01-01", "2018-08-20", "2021-10-01")),
  factor_a_actual = c(1e-14, 1e-11, 1e-6, 1)   # bolívares de cada expresión -> Bs (2021)
)
expresion_vigente <- function(fecha) {
  EXPRESIONES$expresion[findInterval(as.numeric(fecha), as.numeric(EXPRESIONES$desde))]
}

# libxls (readxl) no puede leer algunas hojas de archivos .xls del BCV
# ("Unable to parse file"). En ese caso el archivo se convierte una vez a .xlsx
# con LibreOffice (sin tocar la copia original) y se lee la conversión.
xlsx_respaldo <- local({
  cache <- list()
  function(f) {
    if (!is.null(cache[[f]])) return(cache[[f]])
    soffice <- Sys.which(c("soffice", "libreoffice"))
    soffice <- soffice[nzchar(soffice)][1]
    if (is.na(soffice)) stop("readxl no pudo leer ", f, " y LibreOffice no está instalado para convertirlo")
    dir <- tempfile("xls2xlsx_"); dir.create(dir)
    origen <- file.path(dir, "origen.xls"); file.copy(f, origen)
    # R exporta su propio LD_LIBRARY_PATH, que impide arrancar a LibreOffice
    system2("env", c("-u", "LD_LIBRARY_PATH", paste0("HOME=", shQuote(dir)), shQuote(soffice),
                     "--headless", "--convert-to", "xlsx", "--outdir", shQuote(dir), shQuote(origen)),
            stdout = FALSE, stderr = FALSE)
    destino <- file.path(dir, "origen.xlsx")
    if (!file.exists(destino)) stop("LibreOffice no pudo convertir ", f)
    cache[[f]] <<- destino
    destino
  }
})

leer_texto <- function(f, hoja) {
  leer <- function(ruta) suppressMessages(read_excel(ruta, sheet = hoja, col_names = FALSE,
                                                     col_types = "text", .name_repair = "minimal"))
  x <- tryCatch(leer(f), error = function(e) leer(xlsx_respaldo(f)))
  names(x) <- paste0("c", seq_along(x))
  x
}

# Número publicado por el BCV ("(-)", "( - )", "n.d." y vacíos -> NA)
num <- function(x) {
  x <- str_trim(as.character(x))
  x[str_detect(x, "^\\(?\\s*-?\\s*\\)?$|^n\\.?d\\.?$|^-+$") | x == ""] <- NA
  suppressWarnings(as.numeric(x))
}

# Fecha "dd/mm/aaaa" (con o sin marca de provisional) o serial de Excel
fecha_bcv <- function(x) {
  x <- str_trim(as.character(x))
  out <- as.Date(str_extract(x, "\\d{2}/\\d{2}/\\d{4}"), "%d/%m/%Y")
  # "04-Ene-13", "03-Jul-2009": mes abreviado en español
  m <- str_match(x, "^(\\d{1,2})-([A-Za-z]{3})-(\\d{2,4})\\b")
  abr <- c(ene = 1, feb = 2, mar = 3, abr = 4, may = 5, jun = 6, jul = 7, ago = 8, sep = 9, oct = 10, nov = 11, dic = 12)
  mm <- abr[tolower(m[, 3])]
  aa <- as.integer(m[, 4]); aa <- ifelse(!is.na(aa) & aa < 100, ifelse(aa > 50, 1900L, 2000L) + aa, aa)
  txt <- is.na(out) & !is.na(mm) & !is.na(aa)
  out[txt] <- as.Date(sprintf("%d-%02d-%02d", aa[txt], mm[txt], as.integer(m[txt, 2])))
  serial <- is.na(out) & coalesce(str_detect(x, "^\\d{5}(\\.0+)?$"), FALSE)
  out[serial] <- as.Date(as.numeric(x[serial]), origin = "1899-12-30")
  out
}
es_provisional <- function(x) str_detect(coalesce(as.character(x), ""), "\\*")

slug <- function(x) {
  x |> tolower() |> stringi::stri_trans_general("Latin-ASCII") |>
    str_replace_all("[^a-z0-9]+", "_") |> str_replace_all("^_|_$", "")
}

esquema <- function(df, archivo, hoja = NA_character_) {
  df |>
    mutate(archivo = archivo, hoja = as.character(hoja),
           fecha_operacion = if ("fecha_operacion" %in% names(df)) fecha_operacion else as.Date(NA),
           provisional = coalesce(provisional, FALSE)) |>
    select(fecha, serie, valor, unidad, frecuencia, provisional, fecha_operacion, archivo, hoja) |>
    filter(!is.na(fecha), !is.na(valor))
}

# ------------------------------------------------------------------------------
# 1. Tipo de cambio de referencia SMC (archivo trimestral, una hoja por día)
# ------------------------------------------------------------------------------
parse_tc_smc <- function(f) {
  map_dfr(excel_sheets(f), function(h) {
    x <- leer_texto(f, h)
    celdas <- unlist(x, use.names = FALSE)
    f_op  <- as.Date(str_match(celdas, "Fecha Operaci[oó]n:\\s*(\\d{2}/\\d{2}/\\d{4})")[, 2] |> na.omit() |> first(), "%d/%m/%Y")
    f_val <- as.Date(str_match(celdas, "Fecha Valor:\\s*(\\d{2}/\\d{2}/\\d{4})")[, 2] |> na.omit() |> first(), "%d/%m/%Y")
    if (is.na(f_val) || ncol(x) < 6) return(NULL)
    filas <- x |> filter(str_detect(coalesce(.data[[names(x)[1]]], ""), "^[A-Z]{3}$"))
    if (nrow(filas) == 0) return(NULL)
    m <- tibble(moneda = filas[[1]],
                me_usd_compra = num(filas[[3]]), me_usd_venta = num(filas[[4]]),
                bs_me_compra  = num(filas[[5]]), bs_me_venta  = num(filas[[6]]))
    exp_ <- expresion_vigente(f_val)
    bind_rows(
      m |> transmute(serie = paste0("tc_", tolower(moneda), "_compra"), valor = bs_me_compra,
                     unidad = paste0(exp_, " por ", moneda)),
      m |> transmute(serie = paste0("tc_", tolower(moneda), "_venta"), valor = bs_me_venta,
                     unidad = paste0(exp_, " por ", moneda)),
      m |> filter(moneda != "USD") |>
        transmute(serie = paste0("cotiz_", tolower(moneda), "_usd_compra"), valor = me_usd_compra,
                  unidad = if_else(moneda == "EUR", "USD por EUR", paste(moneda, "por USD"))),
      m |> filter(moneda != "USD") |>
        transmute(serie = paste0("cotiz_", tolower(moneda), "_usd_venta"), valor = me_usd_venta,
                  unidad = if_else(moneda == "EUR", "USD por EUR", paste(moneda, "por USD")))
    ) |>
      mutate(fecha = f_val, fecha_operacion = f_op, frecuencia = "diaria", provisional = FALSE) |>
      esquema(f, h)
  })
}

# ------------------------------------------------------------------------------
# 2. Tasas informativas por banco (exportación completa, tabla HTML)
# ------------------------------------------------------------------------------
parse_tasas_informativas <- function(f) {
  html  <- read_html(f, encoding = "UTF-8")
  filas <- xml_find_all(html, "//tbody/tr")
  celdas <- map(filas, ~ str_squish(xml_text(xml_find_all(.x, "./td"))))
  celdas <- keep(celdas, ~ length(.x) == 4)
  m <- tibble(
    fecha  = as.Date(map_chr(celdas, 1), "%d-%m-%Y"),
    banco  = map_chr(celdas, 2),
    compra = num(str_replace(str_remove_all(map_chr(celdas, 3), "\\."), ",", ".")),
    venta  = num(str_replace(str_remove_all(map_chr(celdas, 4), "\\."), ",", "."))
  )
  m |>
    pivot_longer(c(compra, venta), names_to = "lado", values_to = "valor") |>
    mutate(serie = paste0("tasa_inf_", slug(banco), "_", lado),
           unidad = paste(expresion_vigente(fecha), "por USD"),
           frecuencia = "diaria", provisional = FALSE) |>
    esquema(f, "tabla")
}

# ------------------------------------------------------------------------------
# 3. INPC: índice general mensual (nacional desde dic-2007, Caracas desde 1950)
#    Estructura: fila de año ("2026(*)") seguida de filas de mes.
# ------------------------------------------------------------------------------
parse_inpc_general <- function(f, prefijo) {
  x <- leer_texto(f, 1)
  etiqueta <- str_trim(x[[1]])
  anio <- NA_integer_; prov <- FALSE; out <- list()
  for (i in seq_along(etiqueta)) {
    e <- etiqueta[i]
    if (is.na(e)) next
    if (str_detect(e, "^\\d{4}")) {
      anio <- as.integer(str_sub(e, 1, 4)); prov <- es_provisional(e); next
    }
    mes <- MESES[tolower(e)]
    if (!is.na(mes) && !is.na(anio)) {
      out[[length(out) + 1]] <- tibble(fecha = as.Date(sprintf("%d-%02d-01", anio, mes)),
                                       indice = num(x[[2]][i]), var = num(x[[3]][i]),
                                       provisional = prov)
    }
  }
  m <- bind_rows(out)
  bind_rows(
    m |> transmute(fecha, provisional, serie = paste0(prefijo, "_indice"), valor = indice,
                   unidad = "índice (dic 2007 = 100)"),
    m |> transmute(fecha, provisional, serie = paste0(prefijo, "_var_mensual"), valor = var,
                   unidad = "% variación mensual")
  ) |>
    mutate(frecuencia = "mensual") |>
    esquema(f, excel_sheets(f)[1])
}

# INPC por agrupaciones (cuadro I.1): columnas = agrupaciones, filas = año/mes.
parse_inpc_agrupaciones <- function(f, medida = c("indice", "var_mensual")) {
  medida <- match.arg(medida)
  x <- leer_texto(f, 1)
  fila_enc <- which(str_detect(coalesce(x[[1]], ""), "^Per[ií]odo"))[1]
  enc <- unlist(x[fila_enc, ], use.names = FALSE)
  cols <- which(!is.na(enc) & seq_along(enc) > 1)
  nombres <- str_squish(str_remove(enc[cols], "\\s*\\(.*$"))
  etiqueta <- str_trim(x[[1]])
  anio <- NA_integer_; prov <- FALSE; out <- list()
  for (i in (fila_enc + 1):nrow(x)) {
    e <- etiqueta[i]
    if (is.na(e)) next
    if (str_detect(e, "^\\d{4}")) { anio <- as.integer(str_sub(e, 1, 4)); prov <- es_provisional(e); next }
    mes <- MESES[tolower(str_remove(e, "\\s*\\*.*$"))]
    if (is.na(mes) || is.na(anio)) next
    v <- num(unlist(x[i, cols], use.names = FALSE))
    out[[length(out) + 1]] <- tibble(fecha = as.Date(sprintf("%d-%02d-01", anio, mes)),
                                     grupo = nombres, valor = v,
                                     provisional = prov | es_provisional(e))
  }
  bind_rows(out) |>
    mutate(serie = paste0("inpc_", if_else(str_detect(grupo, "^[ÍI]ndice General"), "general_nacional", slug(grupo)),
                          "_", medida),
           unidad = if (medida == "indice") "índice (dic 2007 = 100)" else "% variación mensual",
           frecuencia = "mensual") |>
    esquema(f, excel_sheets(f)[1])
}

# ------------------------------------------------------------------------------
# 4. Liquidez monetaria semanal: una hoja por expresión monetaria
# ------------------------------------------------------------------------------
LIQ_COLUMNAS <- c("liq_monedas_billetes", "liq_depositos_vista", "liq_depositos_ahorro_transf",
                  "liq_dinero_m1", "liq_cuasidinero", "liq_liquidez_m2", "liq_var_semanal_m2")

# Expresión monetaria de una hoja de agregados monetarios según su título.
# Verificado por continuidad entre hojas (ver tests): el BCV reexpresó en 2018
# todas las hojas históricas tituladas "(Bolívares)" a Bs.S, y las posteriores
# a octubre de 2021 dicen "Nueva Expresión Monetaria".
expresion_desde_titulo <- function(t) {
  if (str_detect(tolower(coalesce(t, "")), "nueva expresi")) "Bs (2021)" else "Bs.S (2018)"
}

# Si una fecha aparece en varias hojas, se conserva la de la hoja que cierra
# antes (la hoja propia de ese período, con más cifras significativas).
deduplicar_hojas <- function(d) {
  d |>
    group_by(hoja) |> mutate(.cierre = max(fecha)) |> ungroup() |>
    arrange(serie, fecha, .cierre) |>
    distinct(serie, fecha, .keep_all = TRUE) |>
    select(-.cierre)
}

escala_desde_titulo <- function(t) {
  t <- tolower(coalesce(t, ""))
  case_when(str_detect(t, "millones") ~ "millones de ",
            str_detect(t, "miles")    ~ "miles de ",
            TRUE ~ "")
}

parse_liquidez_semanal <- function(f) {
  hojas <- excel_sheets(f)
  hojas <- hojas[!str_detect(tolower(hojas), "module|m[oó]dulo")]
  map_dfr(hojas, function(h) {
    x <- leer_texto(f, h)
    if (ncol(x) < 8) return(NULL)
    titulo <- str_squish(paste(na.omit(x[[1]][1:3]), collapse = " "))
    fechas <- fecha_bcv(x[[1]])
    ok <- !is.na(fechas)
    if (!any(ok) || ncol(x) < 8) return(NULL)
    unidad_monto <- paste0(escala_desde_titulo(titulo), expresion_desde_titulo(titulo))
    d <- x[ok, 2:8]; names(d) <- LIQ_COLUMNAS
    d |>
      mutate(across(everything(), num), fecha = fechas[ok], provisional = es_provisional(x[[1]][ok])) |>
      pivot_longer(all_of(LIQ_COLUMNAS), names_to = "serie", values_to = "valor") |>
      mutate(unidad = if_else(serie == "liq_var_semanal_m2", "% variación semanal", unidad_monto),
             frecuencia = "semanal") |>
      esquema(f, h)
  }) |> deduplicar_hojas()
}

# ------------------------------------------------------------------------------
# 5. Base monetaria semanal: una hoja por semestre, fechas en columnas.
#    El BCV cambió el desglose de fuentes en 2013; solo se toman los renglones
#    que existen con la misma definición en todas las hojas desde 2001.
# ------------------------------------------------------------------------------
BASE_RENGLONES <- tribble(
  ~patron,                                                     ~serie,                                 ~despues_de_usos,
  "^USOS",                                                     "base_monetaria",                       FALSE,
  "^FUENTES",                                                  "base_monetaria",                       FALSE,
  "^(1\\.1\\.-?\\s*)?Reservas internacionales netas",          "base_reservas_internacionales_netas",  FALSE,
  "Dep[oó]sitos especiales del p[uú]blico",                    "base_depositos_especiales_publico",    TRUE,
  "Monedas y billetes en circulaci[oó]n",                      "base_monedas_billetes_circulacion",    TRUE
)

# Hojas que el BCV publica con una magnitud incompatible con su propio título
# y con las hojas vecinas. Se excluyen (no se corrigen) y quedan documentadas.
HOJAS_EXCLUIDAS <- tribble(
  ~archivo,                  ~hoja,           ~motivo,
  "base_monetaria_semanal",  "II Sem 2010",   paste("Montos ~100 veces menores que las semanas vecinas (p. ej. monedas y",
                                                    "billetes: 316.292 el 25-06-2010 y 3.149 el 02-07-2010) con el mismo",
                                                    "título '(Bolívares)'. Unidad no verificable; total de la base en '(-)'.")
)
hoja_excluida <- function(f, h) {
  any(str_detect(basename(f), HOJAS_EXCLUIDAS$archivo) & str_trim(h) == HOJAS_EXCLUIDAS$hoja)
}

parse_base_semanal <- function(f) {
  map_dfr(excel_sheets(f), function(h) {
    if (hoja_excluida(f, h)) return(NULL)
    x <- leer_texto(f, h)
    if (ncol(x) < 3) return(NULL)
    titulo <- str_squish(paste(na.omit(x[[1]][1:3]), collapse = " "))
    n_fechas <- apply(x[1:min(12, nrow(x)), -1, drop = FALSE], 1, function(r) sum(!is.na(fecha_bcv(r))))
    fila_f <- which(n_fechas >= 1)[1]
    if (is.na(fila_f)) return(NULL)
    fila_txt <- unlist(x[fila_f, ], use.names = FALSE); fila_txt[1] <- NA
    fechas <- fecha_bcv(fila_txt); cols <- which(!is.na(fechas))
    etiquetas <- str_squish(coalesce(x[[1]], ""))
    fila_usos <- which(str_detect(etiquetas, "^USOS"))[1]
    map_dfr(seq_len(nrow(BASE_RENGLONES)), function(k) {
      cand <- which(str_detect(etiquetas, regex(BASE_RENGLONES$patron[k], ignore_case = TRUE)))
      if (BASE_RENGLONES$despues_de_usos[k]) cand <- cand[!is.na(fila_usos) & cand > fila_usos]
      if (!length(cand)) return(NULL)
      tibble(fecha = fechas[cols], valor = num(unlist(x[cand[1], cols], use.names = FALSE)),
             provisional = es_provisional(fila_txt[cols]), serie = BASE_RENGLONES$serie[k])
    }) |>
      # Total de la base: fila USOS; si viene vacía, FUENTES (son iguales por identidad contable)
      filter(!is.na(valor)) |>
      distinct(serie, fecha, .keep_all = TRUE) |>
      mutate(unidad = paste0(escala_desde_titulo(titulo), expresion_desde_titulo(titulo)),
             frecuencia = "semanal") |>
      esquema(f, h)
  }) |> deduplicar_hojas()
}

# Series históricas 1997-2000 (archivos aparte de usos y de fuentes).
# Columnas fijas, verificadas contra el encabezado: si el BCV cambia el
# formato, el parser se detiene en vez de leer la columna equivocada.
parse_base_1997_2000 <- function(f) {
  x <- leer_texto(f, 1)
  titulo <- str_squish(paste(na.omit(x[[1]][1:4]), collapse = " "))
  enc <- tolower(str_squish(apply(x[1:8, ], 2, function(c) paste(na.omit(c), collapse = " "))))
  es_usos <- str_detect(tolower(titulo), "^usos")
  columnas <- if (es_usos) {
    c(c2 = "base_monetaria", c5 = "base_depositos_especiales_publico", c6 = "base_monedas_billetes_circulacion")
  } else {
    c(c2 = "base_monetaria", c3 = "base_reservas_internacionales_netas")
  }
  esperado <- if (es_usos) c(c2 = "total", c5 = "especiales", c6 = "monedas") else c(c2 = "total", c3 = "reservas")
  for (k in names(esperado)) {
    if (!str_detect(enc[as.integer(sub("c", "", k))], esperado[[k]])) {
      stop("Formato inesperado en ", basename(f), ": la columna ", k, " no dice '", esperado[[k]], "'")
    }
  }
  if (!es_usos) columnas <- columnas["c3"]   # el total ya viene del archivo de usos
  fechas <- fecha_bcv(x$c1); ok <- !is.na(fechas)
  x[ok, c("c1", names(columnas))] |>
    mutate(fecha = fechas[ok], provisional = es_provisional(c1)) |>
    select(-c1) |>
    pivot_longer(all_of(names(columnas)), names_to = "col", values_to = "valor") |>
    mutate(valor = num(valor), serie = unname(columnas[col]),
           unidad = paste0(escala_desde_titulo(titulo), "Bs (hasta 2007)"), frecuencia = "semanal") |>
    esquema(f, excel_sheets(f)[1])
}

# ------------------------------------------------------------------------------
# 6. Tipo de cambio de referencia Bs/US$, serie histórica (una hoja por año)
#    La fecha es la de liquidación (fecha valor), según la nota 1/ del archivo.
#    Cada fila está en la expresión monetaria vigente en su fecha (la hoja
#    2018 cambia de Bs.F a Bs.S el 20-08-2018).
# ------------------------------------------------------------------------------
parse_tc_historico <- function(f) {
  hojas <- excel_sheets(f)
  hojas <- hojas[str_detect(hojas, "^\\d{4}$")]
  map_dfr(hojas, function(h) {
    x <- leer_texto(f, h)
    if (ncol(x) < 3) return(NULL)
    enc <- tolower(paste(unlist(x[1:8, 2:3]), collapse = " "))
    if (!str_detect(enc, "compra") || !str_detect(enc, "venta")) {
      stop("Formato inesperado en ", basename(f), " hoja ", h, ": no se encontraron COMPRA y VENTA")
    }
    fechas <- fecha_bcv(x$c1); ok <- !is.na(fechas)
    tibble(fecha = fechas[ok], compra = num(x$c2[ok]), venta = num(x$c3[ok]),
           provisional = es_provisional(x$c1[ok])) |>
      pivot_longer(c(compra, venta), names_to = "lado", values_to = "valor") |>
      mutate(serie = paste0("tc_usd_historico_", lado),
             unidad = paste(expresion_vigente(fecha), "por USD"), frecuencia = "diaria") |>
      esquema(f, h)
  })
}
