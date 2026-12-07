# Valores verificados a mano contra los archivos del BCV descargados el 06-12-2026.

test_that("tipo de cambio: último trimestre, fecha valor", {
  d <- parse_tc_smc(copia_real("tc_smc", "2_1_2d26_smc"))
  usd <- d[d$serie == "tc_usd_venta" & d$fecha == as.Date("2026-12-07"), ]
  expect_equal(usd$valor, 936.3518)
  expect_equal(usd$fecha_operacion, as.Date("2026-12-04"))
})

test_that("tipo de cambio: archivo que libxls no lee se procesa completo", {
  skip_if(!nzchar(Sys.which("soffice")), "LibreOffice no instalado")
  f <- copia_real("tc_smc", "2_1_2a23_smc")
  d <- parse_tc_smc(f)
  expect_equal(dplyr::n_distinct(d$fecha), length(readxl::excel_sheets(f)))
})

test_that("INPC nacional: noviembre 2026 provisional", {
  d <- parse_inpc_general(copia_real("inpc", "_4_5_7\\.xls$"), "inpc_general_nacional")
  v <- d[d$serie == "inpc_general_nacional_var_mensual" & d$fecha == as.Date("2026-11-01"), ]
  expect_equal(v$valor, 3.7)
  expect_true(v$provisional)
  expect_equal(min(d$fecha), as.Date("2007-12-01"))
})

test_that("liquidez: continuidad en las reconversiones de 2018 y 2021", {
  d <- bcv_continua(parse_liquidez_semanal(copia_real("liquidez", "liquidez_monetaria_semanal")))
  expect_equal(nrow(bcv_saltos_sospechosos(d)), 0)
  expect_lte(min(d$fecha), as.Date("1999-01-01"))
})

test_that("base monetaria: 1997-2000 empalma con 2001 sin saltos", {
  viejo <- parse_base_1997_2000(copia_real("base_monetaria", "usos_de_la_base.*1997-2000"))
  nuevo <- parse_base_semanal(copia_real("base_monetaria", "base_monetaria_semanal"))
  d <- bcv_continua(dplyr::bind_rows(viejo, nuevo))
  expect_equal(nrow(bcv_saltos_sospechosos(d)), 0)
  bm <- d[d$serie == "base_monetaria", ]
  expect_equal(bm$valor[bm$fecha == as.Date("2000-12-29")], 5790841 * 1e6 / 1e14)
  expect_false(any(bm$hoja == "II Sem 2010 "))
})

# Valores verificados a mano contra los archivos del BCV descargados el 07-12-2026.

test_that("tipo de cambio oficial 1997-2015: reconversión de 2008 y régimen dual de 2010", {
  d <- suppressMessages(parse_reservas_tc(copia_real("tc_historico", "_2_1_1s\\.xls$")))
  v <- d[d$serie == "tc_usd_historico_venta", ]
  expect_equal(v$valor[v$fecha == as.Date("2007-12-31")], 2150)
  expect_equal(v$valor[v$fecha == as.Date("2008-01-02")], 2.15)
  expect_equal(v$unidad[v$fecha == as.Date("2007-12-31")], "Bs (hasta 2007) por USD")
  expect_equal(v$valor[v$fecha == as.Date("2010-01-08")], 2.15)
  expect_equal(v$valor[v$fecha == as.Date("2010-01-11")], 4.3)   # dual 2010: principal = 4,30, el que sigue en 2011
  expect_equal(d$valor[d$serie == "tc_usd_preferencial_2010_venta" & d$fecha == as.Date("2010-01-11")], 2.6)
  expect_false(any(d$serie == "tc_usd_preferencial_2010_venta" & d$fecha == as.Date("2010-01-08")))
  expect_false(any(d$fecha == as.Date("1997-07-03") & d$valor == 16476))  # fecha mal tipeada en la fuente
  expect_equal(nrow(bcv_saltos_sospechosos(bcv_continua(d))), 0)
})

test_that("reservas internacionales: sin fechas repetidas y con el último dato provisional", {
  d <- suppressMessages(parse_reservas_tc(copia_real("reservas_internacionales", "_2_1_1\\.xlsx$")))
  expect_equal(nrow(dplyr::count(d, serie, fecha) |> dplyr::filter(n > 1)), 0)
  ult <- d[d$serie == "ri_total" & d$fecha == max(d$fecha), ]
  expect_true(ult$provisional)
  expect_equal(ult$unidad, "millones de USD")
})

test_that("interbancario a un día: primer día de 1998 y promedios omitidos", {
  d <- parse_interbancario_1d(copia_real("interbancario", "_1_3_29\\.xls$"))
  p <- d[d$fecha == as.Date("1998-01-02"), ]
  expect_equal(p$valor[p$serie == "interbancario_1d_monto"], 53720)
  expect_equal(p$valor[p$serie == "interbancario_1d_tasa_prom"], 5.33)
  expect_equal(p$unidad[p$serie == "interbancario_1d_monto"], "millones de Bs (hasta 2007)")
  expect_equal(nrow(bcv_saltos_sospechosos(bcv_continua(d))), 0)
})

test_that("reservas excedentes: fechas de otro año dentro de una hoja se omiten", {
  d <- suppressMessages(parse_reservas_excedentes(copia_real("reservas_excedentes", "_1_1_4\\.xls$")))
  expect_equal(d$valor[d$fecha == as.Date("2003-03-11")], 347999.1)
  expect_equal(nrow(dplyr::count(d, fecha) |> dplyr::filter(n > 1)), 0)
})

test_that("tasas de interés mensuales: activas y pasivas", {
  a <- parse_tasas_mensual(copia_real("tasas_interes", "_1_1_7_mensual_nuevo"), TASAS_ACTIVAS_NUEVO)
  expect_equal(a$valor[a$serie == "tasa_activa" & a$fecha == as.Date("2026-10-01")], 56.94)
  expect_true(a$provisional[a$serie == "tasa_activa" & a$fecha == as.Date("2026-10-01")])
  expect_false(any(a$serie == "tasa_activa_pagares" & a$fecha == as.Date("2026-08-01")))  # "-" = sin dato
  p <- parse_tasas_mensual(copia_real("tasas_interes", "_1_1_6_mensual"), TASAS_PASIVAS)
  expect_equal(min(p$fecha), as.Date("2004-01-01"))
})
