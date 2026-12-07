# Carga el módulo BCV desde la raíz del repositorio
# Los scripts tienen acentos en UTF-8; en una sesión con idioma "C" R los
# leería como bytes sueltos y escribiría "<c3><b3>" en los CSV.
if (!isTRUE(l10n_info()[["UTF-8"]])) invisible(Sys.setlocale("LC_CTYPE", "C.UTF-8"))
raiz <- normalizePath(file.path(testthat::test_path(), "..", ".."))
for (f in c("bcv_descarga.R", "bcv_parsers.R", "bcv_catalogo.R", "bcv_continuas.R", "bcv_diccionario.R", "bcv_web.R")) {
  source(file.path(raiz, "R", f))
}
copia_real <- function(fuente, patron) {
  a <- list.files(file.path(raiz, "raw/bcv", fuente), pattern = patron, full.names = TRUE)
  if (!length(a)) testthat::skip(paste("no hay copia local de", patron))
  sort(a, decreasing = TRUE)[1]
}
