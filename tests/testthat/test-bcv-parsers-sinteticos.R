# Archivos pequeños con la misma estructura que publica el BCV.
xlsx_tmp <- function(hojas) {
  f <- tempfile(fileext = ".xlsx")
  writexl::write_xlsx(hojas, f, col_names = FALSE)
  f
}
fila <- function(...) as.data.frame(t(c(...)), stringsAsFactors = FALSE)

test_that("parse_tc_smc() usa la fecha valor y separa Bs/divisa de divisa/USD", {
  h <- dplyr::bind_rows(
    fila("BANCO CENTRAL DE VENEZUELA", NA, NA, NA, NA, NA),
    fila("Fecha Operacion: 03/12/2026", NA, "Fecha Valor: 04/12/2026", NA, NA, NA),
    fila(NA, "Moneda/País", "Compra", "Venta", "Compra", "Venta"),
    fila("EUR", "Zona Euro", "1.16", "1.17", "1087.5", "1090.1"),
    fila("USD", "E.U.A.", "1", "1", "934.01", "936.35")
  )
  d <- parse_tc_smc(xlsx_tmp(list("04122026" = h)))
  usd <- d[d$serie == "tc_usd_venta", ]
  expect_equal(usd$fecha, as.Date("2026-12-04"))
  expect_equal(usd$fecha_operacion, as.Date("2026-12-03"))
  expect_equal(usd$valor, 936.35)
  expect_equal(usd$unidad, "Bs (2021) por USD")
  expect_equal(d$valor[d$serie == "cotiz_eur_usd_compra"], 1.16)
  expect_false(any(d$serie == "cotiz_usd_usd_compra"))
})

test_that("parse_inpc_general() arma fechas con la fila de año y marca provisionales", {
  h <- dplyr::bind_rows(
    fila("ÍNDICE NACIONAL DE PRECIOS AL CONSUMIDOR", NA, NA),
    fila(NA, "Indice", "Var%"),
    fila("2025", NA, NA), fila("Diciembre", "100", "2.0"),
    fila("2026(*)", NA, NA), fila("Enero", "103", "3.0")
  )
  d <- parse_inpc_general(xlsx_tmp(list(h = h)), "inpc_general_nacional")
  idx <- d[d$serie == "inpc_general_nacional_indice", ]
  expect_equal(idx$fecha, as.Date(c("2025-12-01", "2026-01-01")))
  expect_equal(idx$valor, c(100, 103))
  expect_equal(idx$provisional, c(FALSE, TRUE))
})

test_that("parse_liquidez_semanal() toma la unidad del título y no repite fechas entre hojas", {
  enc <- fila("Semana", "MONEDAS", "VISTA", "AHORRO", "M1", "CUASI", "M2", "VAR")
  h1 <- dplyr::bind_rows(fila("LIQUIDEZ", NA, NA, NA, NA, NA, NA, NA),
                         fila("(Saldos en Millones de Bolívares)", NA, NA, NA, NA, NA, NA, NA), enc,
                         fila("24/09/2021", "1", "2", "3", "4", "5", "1360235777", "0.5"),
                         fila("17/09/2021", "1", "2", "3", "4", "5", "1300000000", "(-)"))
  h2 <- dplyr::bind_rows(fila("LIQUIDEZ", NA, NA, NA, NA, NA, NA, NA),
                         fila("(Saldos en Miles de Bolívares Nueva Expresión Monetaria)", NA, NA, NA, NA, NA, NA, NA), enc,
                         fila("01/10/2021 (*)", "1", "2", "3", "4", "5", "1325265", "1.0"),
                         fila("24/09/2021", "1", "2", "3", "4", "5", "1360", "0.5"))
  d <- parse_liquidez_semanal(xlsx_tmp(list(nueva = h2, vieja = h1)))
  m2 <- d[d$serie == "liq_liquidez_m2", ]
  m2 <- m2[order(m2$fecha), ]
  expect_equal(m2$fecha, as.Date(c("2021-09-17", "2021-09-24", "2021-10-01")))
  expect_equal(m2$unidad, c("millones de Bs.S (2018)", "millones de Bs.S (2018)", "miles de Bs (2021)"))
  expect_equal(m2$valor[2], 1360235777)      # la hoja propia del período gana
  expect_true(m2$provisional[3])
  expect_true(is.na(num("(-)")))
  expect_false(any(d$serie == "liq_var_semanal_m2" & d$fecha == as.Date("2021-09-17")))
})

test_that("parse_tasas_informativas() lee la tabla con coma decimal", {
  f <- tempfile(fileext = ".xls")
  writeLines(c("<table><tbody>",
               "<tr><td>04-12-2026</td><td>Banco de Venezuela</td><td>934,3218</td><td>936,42</td></tr>",
               "<tr><td>04-12-2019</td><td>Bancamiga</td><td>22.500,50</td><td>23.000,00</td></tr>",
               "</tbody></table>"), f)
  d <- parse_tasas_informativas(f)
  expect_equal(d$valor[d$serie == "tasa_inf_banco_de_venezuela_venta"], 936.42)
  expect_equal(d$valor[d$serie == "tasa_inf_bancamiga_compra"], 22500.5)
  expect_equal(d$unidad[d$serie == "tasa_inf_bancamiga_compra"], "Bs.S (2018) por USD")
})
