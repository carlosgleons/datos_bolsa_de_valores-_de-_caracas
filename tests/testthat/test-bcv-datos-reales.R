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
