# ==============================================================================
# BCV — VERSIÓN CONTINUA (ARCHIVO APARTE)
# ==============================================================================
# Los valores publicados por el BCV están en la expresión monetaria de cada
# época y a veces en miles o millones. Para leer una serie larga sin saltos,
# esta versión expresa TODOS los montos en bolívares de la expresión vigente
# (Bs, desde el 01-10-2021) y en unidades (no miles ni millones).
#
# Única transformación: multiplicar por una constante legal.
#   Bs (hasta 2007) -> Bs (2021): ÷ 10^14   (÷1.000 en 2008, ÷100.000 en 2018, ÷1.000.000 en 2021)
#   Bs.F (2008)     -> Bs (2021): ÷ 10^11
#   Bs.S (2018)     -> Bs (2021): ÷ 10^6
# No hay deflactación, interpolación ni ajuste estacional. Índices,
# porcentajes y cotizaciones entre monedas extranjeras no cambian.
# Tipo de cambio Bs por divisa: misma regla (son bolívares por unidad).
# ==============================================================================

escala_numero <- function(unidad) {
  u <- tolower(unidad)
  case_when(str_starts(u, "millones de ") ~ 1e6,
            str_starts(u, "miles de ")    ~ 1e3,
            TRUE ~ 1)
}

bcv_continua <- function(d) {
  exp_ <- str_match(d$unidad, "(Bs \\(hasta 2007\\)|Bs\\.F \\(2008\\)|Bs\\.S \\(2018\\)|Bs \\(2021\\))")[, 2]
  factor_exp <- EXPRESIONES$factor_a_actual[match(exp_, EXPRESIONES$expresion)]
  es_monto <- !is.na(factor_exp)
  factor <- ifelse(es_monto, factor_exp * escala_numero(d$unidad), 1)
  d |>
    mutate(valor = valor * factor,
           unidad = if_else(es_monto, str_replace(str_remove(unidad, "^(millones|miles) de "),
                                                  fixed(exp_), "Bs (2021)"), unidad),
           factor_aplicado = factor, es_monto = es_monto)
}

# Saltos oficiales documentados (no son errores de unidad).
SALTOS_DOCUMENTADOS <- tribble(
  ~patron_serie,           ~fecha,                 ~motivo,
  "^tc_usd_historico_",    as.Date("2018-01-30"),  "Convenio Cambiario N° 39 (G.O. 41.329): de 10 a 3.345 Bs.F/US$"
)

# Control de calidad: en la versión continua, ningún cambio entre dos
# observaciones consecutivas de una serie de montos debería parecerse a una
# reconversión olvidada (x1.000 o más). Devuelve las sospechas.
# Solo compara observaciones separadas por 45 días o menos (las tasas
# informativas de algunos bancos tienen huecos de años en plena hiperinflación).
bcv_saltos_sospechosos <- function(continua, umbral = 50, max_dias = 45) {
  continua |>
    filter(es_monto, valor > 0) |>
    arrange(serie, fecha) |>
    group_by(serie) |>
    mutate(razon = valor / lag(valor), dias = as.numeric(fecha - lag(fecha))) |>
    ungroup() |>
    filter(!is.na(razon), dias <= max_dias, razon > umbral | razon < 1 / umbral) |>
    filter(!map2_lgl(serie, fecha, function(s, f)
      any(str_detect(s, SALTOS_DOCUMENTADOS$patron_serie) & f == SALTOS_DOCUMENTADOS$fecha))) |>
    select(serie, fecha, valor, razon, archivo)
}
