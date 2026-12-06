test_that("num() lee los vacíos del BCV como NA", {
  expect_equal(num(c("1.5", "(-)", "( - )", "-", "", NA, "n.d.", "-3")), c(1.5, NA, NA, NA, NA, NA, NA, -3))
})

test_that("fecha_bcv() entiende los tres formatos de fecha del BCV", {
  expect_equal(fecha_bcv(c("27/11/2026 (*)", "20/11/2026 *", "43462", "04-Ene-13", "01-Feb-08 *", "Semana")),
               as.Date(c("2026-11-27", "2026-11-20", "2018-12-28", "2013-01-04", "2008-02-01", NA)))
})

test_that("es_provisional() detecta el asterisco", {
  expect_equal(es_provisional(c("2026(*)", "20/11/2026 *", "2025", NA)), c(TRUE, TRUE, FALSE, FALSE))
})

test_that("las reconversiones caen en la fecha legal", {
  expect_equal(expresion_vigente(as.Date(c("2007-12-31", "2008-01-01", "2018-08-19", "2018-08-20",
                                           "2021-09-30", "2021-10-01"))),
               c("Bs (hasta 2007)", "Bs.F (2008)", "Bs.F (2008)", "Bs.S (2018)", "Bs.S (2018)", "Bs (2021)"))
})

test_that("la versión continua solo multiplica montos en bolívares por la constante legal", {
  d <- tibble(fecha = as.Date("2020-01-01") + 0:4, serie = "x",
              valor = c(5790841, 56029.11, 1360235777, 1325265, 3.7),
              unidad = c("millones de Bs (hasta 2007)", "Bs.S (2018)", "millones de Bs.S (2018)",
                         "miles de Bs (2021)", "% variación mensual"))
  c <- bcv_continua(d)
  expect_equal(c$valor, c(5790841 * 1e6 / 1e14, 56029.11 / 1e6, 1360235777, 1325265 * 1e3, 3.7))
  expect_equal(c$unidad, c(rep("Bs (2021)", 4), "% variación mensual"))
  expect_equal(c$es_monto, c(TRUE, TRUE, TRUE, TRUE, FALSE))
})

test_that("el control de saltos marca una reconversión olvidada", {
  d <- tibble(fecha = as.Date("2021-09-24") + c(0, 7), serie = "m2",
              valor = c(1360235777, 1325265), unidad = c("millones de Bs.S (2018)", "Bs (2021)"),
              archivo = "x")
  expect_equal(nrow(bcv_saltos_sospechosos(bcv_continua(d))), 1)
  d$unidad[2] <- "miles de Bs (2021)"
  expect_equal(nrow(bcv_saltos_sospechosos(bcv_continua(d))), 0)
})
