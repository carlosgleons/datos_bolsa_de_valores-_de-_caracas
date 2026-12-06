# Carga el módulo BCV desde la raíz del repositorio
raiz <- normalizePath(file.path(testthat::test_path(), "..", ".."))
for (f in c("bcv_descarga.R", "bcv_parsers.R", "bcv_catalogo.R", "bcv_continuas.R", "bcv_diccionario.R")) {
  source(file.path(raiz, "R", f), chdir = FALSE)
}
copia_real <- function(fuente, patron) {
  a <- list.files(file.path(raiz, "raw/bcv", fuente), pattern = patron, full.names = TRUE)
  if (!length(a)) testthat::skip(paste("no hay copia local de", patron))
  sort(a, decreasing = TRUE)[1]
}
