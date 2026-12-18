# Convert Jira's rich-text (Atlassian Document Format) to plain text

adf_to_text <- function(node) {
  if (is.null(node)) {
    return(NA_character_)
  }
  if (is.character(node)) {
    return(paste(node, collapse = ""))
  }
  type <- node$type
  if (is.null(type)) {
    return("")
  }

  # Leaf nodes (no children to read)
  if (identical(type, "text")) {
    return(node$text %||% "")
  }
  if (identical(type, "hardBreak")) {
    return("\n")
  }
  if (identical(type, "mention")) {
    return(node$attrs$text %||% "")
  }
  if (identical(type, "emoji")) {
    # plain-text name (e.g. ":thumbsup:") rather than the emoji character
    return(node$attrs$shortName %||% "")
  }
  if (identical(type, "status")) {
    return(node$attrs$text %||% "")
  }
  # Smart links: keep the issue key if there is one, otherwise the URL
  if (type %in% c("inlineCard", "blockCard", "embedCard")) {
    url <- node$attrs$url %||% ""
    key <- regmatches(url, regexpr("[A-Z][A-Z0-9]+-[0-9]+", url))
    return(if (length(key) > 0) key else url)
  }
  # Images / files: mark that an attachment was here
  if (identical(type, "media")) {
    return(paste0("[", node$attrs$alt %||% "attachment", "]"))
  }

  # Container nodes: read the children first
  kids <- purrr::map_chr(node$content %||% list(), adf_to_text)

  # Tables: one line per row, cells separated by " | "
  if (type %in% c("tableCell", "tableHeader")) {
    cell <- gsub("\\s*\n\\s*", " ", trimws(paste(kids, collapse = "")))
    return(paste0(cell, " | "))
  }
  if (identical(type, "tableRow")) {
    return(paste0(sub(" \\| $", "", paste(kids, collapse = "")), "\n"))
  }

  out <- paste(kids, collapse = "")
  if (type %in% c("paragraph", "heading", "listItem", "codeBlock")) {
    out <- paste0(out, "\n")
  }
  out
}
