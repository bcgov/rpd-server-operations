# Rich-text column -> plain text (NA where the field is empty on that issue)
adf_col <- function(col) {
  purrr::map_chr(col, \(x) {
    if (is.list(x)) trimws(adf_to_text(x)) else NA_character_
  })
}
