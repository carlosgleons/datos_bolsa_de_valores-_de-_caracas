test_that("bcv_ancho pasa a una columna por serie sin rellenar huecos", {
  largo <- tibble::tibble(
    fecha = as.Date(c("2026-01-02", "2026-01-02", "2026-01-05", "2026-01-05")),
    serie = c("a", "b", "a", "a"),
    valor = c(1, 10, 2, 3)
  )
  w <- bcv_ancho(largo, c("b", "a", "z"))
  expect_equal(names(w), c("fecha", "b", "a"))
  expect_equal(w$a, c(1, 3))          # la fecha repetida conserva la última fila
  expect_true(is.na(w$b[2]))          # sin dato: queda vacío
})

test_that("bcv_bancos_ultimo toma solo la última fecha", {
  largo <- tibble::tibble(
    fecha = as.Date(c("2026-01-02", "2026-01-05", "2026-01-05")),
    serie = c("tasa_inf_x_compra", "tasa_inf_x_compra", "tasa_inf_x_venta"),
    valor = c(1, 2, 3)
  )
  b <- bcv_bancos_ultimo(largo)
  expect_equal(nrow(b), 1)
  expect_equal(b$banco, "x")
  expect_equal(c(b$compra, b$venta), c(2, 3))
})
