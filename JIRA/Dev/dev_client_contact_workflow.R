library(base64enc, quietly = TRUE, warn.conflicts = FALSE)
library(dplyr, quietly = TRUE, warn.conflicts = FALSE)
library(httr2, quietly = TRUE, warn.conflicts = FALSE)
library(jsonlite, quietly = TRUE, warn.conflicts = FALSE)
library(lubridate, quietly = TRUE, warn.conflicts = FALSE)
library(purrr, quietly = TRUE, warn.conflicts = FALSE)
library(tibble, quietly = TRUE, warn.conflicts = FALSE)
library(tidyr, quietly = TRUE, warn.conflicts = FALSE)

library(odbc, quietly = TRUE, warn.conflicts = FALSE)
library(DBI, quietly = TRUE, warn.conflicts = FALSE)

# Load helper functions
source(here::here("utilities/utilities.R"))

email <- "david.rattray@gov.bc.ca"
api_key <- keyring::key_get(
  service = "JIRA_API",
  username = email,
  keyring = NULL
)

token <- base64encode(charToRaw(paste0(email, ":", api_key)))
token_string <- paste("Basic", token)

# discover dev workspace ####
query_url <- "https://inf-dev.atlassian.net/rest/servicedeskapi/assets/workspace"

resp <- request(query_url) |>
  req_headers(
    Authorization = token_string,
    Accept = "application/json"
  ) |>
  apply_proxy_if_needed() |>
  req_error(is_error = \(resp) FALSE) |>
  req_perform()

# get workspace id ####
if (resp_status(resp) == "200") {
  workspace_id <- resp |>
    resp_body_json() |>
    purrr::pluck("values") |>
    tibble::enframe() |>
    pull(value) |>
    unlist()
}

# discover object schemas ####
query_url <- paste0(
  "https://api.atlassian.com/jsm/assets/workspace/",
  workspace_id,
  "/v1/objectschema/list"
)

resp <- request(query_url) |>
  req_headers_redacted(
    Authorization = token_string
  ) |>
  req_headers(
    Accept = "application/json"
  ) |>
  apply_proxy_if_needed() |>
  req_perform()

schema_data <- resp |> resp_body_json()

schema_lookup <- purrr::map_dfr(
  schema_data$values,
  ~ tibble::tibble(
    schema_id = as.character(.x$id),
    schema_name = trimws(.x$name),
    schema_key = .x$objectSchemaKey,
    description = .x$description %||% NA_character_
  )
)

# print(schema_lookup, n = Inf)
#
# schema_selection <- utils::menu(
#   schema_lookup$schema_name,
#   title = "Select an Assets schema"
# )
#
# if (schema_selection == 0) {
#   stop("No schema selected.")
# }
#
# schema_id <- schema_lookup$schema_id[schema_selection]

selected_schema <- "Client Contact"

schema_id <- schema_lookup |>
  filter(schema_name == selected_schema) |>
  pull(schema_id)

stopifnot(length(schema_id) == 1)

# discover object types ####
query_url <- paste0(
  "https://api.atlassian.com/jsm/assets/workspace/",
  workspace_id,
  "/v1/objectschema/",
  schema_id,
  "/objecttypes"
)

resp <- request(query_url) |>
  req_headers_redacted(
    Authorization = token_string
  ) |>
  req_headers(
    Accept = "application/json"
  ) |>
  apply_proxy_if_needed() |>
  req_perform()

object_type_data <- resp |> resp_body_json()

object_type_lookup <- purrr::map_dfr(
  object_type_data,
  ~ tibble::tibble(
    object_type_id = as.character(.x$id),
    object_type_name = .x$name,
    description = .x$description %||% NA_character_
  )
)

print(object_type_lookup, n = Inf)

selected_object_type <- "Client Contact"

object_type_id <- object_type_lookup |>
  filter(object_type_name == selected_object_type) |>
  pull(object_type_id)

stopifnot(length(object_type_id) == 1)

# Pull all Client Contact objects ####
query_url <- paste0(
  "https://api.atlassian.com/jsm/assets/workspace/",
  workspace_id,
  "/v1/object/aql"
)

page_size <- 100L
start_at <- 0L

all_objects <- list()
attribute_definitions <- list()

repeat {
  resp <- request(query_url) |>
    req_headers_redacted(
      Authorization = token_string
    ) |>
    req_headers(
      Accept = "application/json"
    ) |>
    req_url_query(
      startAt = start_at,
      maxResults = page_size,
      includeAttributes = "true"
    ) |>
    req_body_json(list(
      qlQuery = paste0(
        "objectTypeId = ",
        object_type_id
      )
    )) |>
    req_method("POST") |>
    apply_proxy_if_needed() |>
    req_perform()

  page_data <- resp |> resp_body_json()

  page_objects <- page_data$values %||% list()

  if (length(page_objects) == 0) {
    break
  }

  all_objects <- c(all_objects, page_objects)

  attribute_definitions <- c(
    attribute_definitions,
    page_data$objectTypeAttributes %||% list()
  )

  message(
    "Retrieved ",
    length(all_objects),
    " Client Contact objects."
  )

  if (isTRUE(page_data$isLast)) {
    break
  }

  start_at <- start_at + length(page_objects)

  if (length(page_objects) < page_size) {
    break
  }
}

message(
  "Extraction complete: ",
  length(all_objects),
  " objects retrieved."
)

# Build attribute lookup ####
attribute_lookup <- purrr::map_dfr(
  attribute_definitions,
  ~ tibble::tibble(
    attribute_id = as.character(.x$id),
    attribute_name = janitor::make_clean_names(.x$name)
  )
) |>
  dplyr::distinct(
    attribute_id,
    .keep_all = TRUE
  )


# Extract attribute values ####
extract_attribute_value <- function(attribute) {
  values <- attribute$objectAttributeValues

  if (is.null(values) || length(values) == 0) {
    return(NA_character_)
  }

  extracted <- purrr::map_chr(
    values,
    function(value) {
      # Prefer referenced object labels where available
      if (!is.null(value$referencedObject$label)) {
        return(as.character(value$referencedObject$label))
      }

      # Otherwise use the attribute value
      if (!is.null(value$value)) {
        return(as.character(value$value))
      }

      # Fall back to display value
      if (!is.null(value$displayValue)) {
        return(as.character(value$displayValue))
      }

      NA_character_
    }
  )

  extracted <- unique(
    extracted[!is.na(extracted) & nzchar(extracted)]
  )

  if (length(extracted) == 0) {
    return(NA_character_)
  }

  paste(extracted, collapse = "; ")
}

# Extract object attributes ####
attribute_values <- purrr::map_dfr(
  all_objects,
  function(object) {
    if (
      is.null(object$attributes) ||
        length(object$attributes) == 0
    ) {
      return(tibble::tibble())
    }

    purrr::map_dfr(
      object$attributes,
      function(attribute) {
        tibble::tibble(
          object_id = as.character(object$id),
          object_key = as.character(object$objectKey),
          object_label = as.character(object$label),
          attribute_id = as.character(
            attribute$objectTypeAttributeId
          ),
          attribute_value = extract_attribute_value(attribute)
        )
      }
    )
  }
)

# Join attribute definitions ####
attribute_output <- attribute_values |>
  dplyr::left_join(
    attribute_lookup,
    by = "attribute_id"
  ) |>
  dplyr::mutate(
    attribute_name = dplyr::coalesce(
      attribute_name,
      paste0("attribute_", attribute_id)
    )
  )

# Transform to wide format ####
client_contact <- attribute_output |>
  dplyr::select(
    object_id,
    object_key,
    object_label,
    attribute_name,
    attribute_value
  ) |>
  dplyr::group_by(
    object_id,
    object_key,
    object_label,
    attribute_name
  ) |>
  dplyr::summarise(
    attribute_value = paste(
      unique(stats::na.omit(attribute_value)),
      collapse = "; "
    ),
    .groups = "drop"
  ) |>
  tidyr::pivot_wider(
    names_from = attribute_name,
    values_from = attribute_value
  )

# Validate extraction ####
expected_objects <- length(all_objects)

actual_objects <- dplyr::n_distinct(
  client_contact$object_id
)

message(
  "Objects retrieved: ",
  expected_objects,
  "\nObjects exported: ",
  actual_objects
)

if (expected_objects != actual_objects) {
  warning(
    "Object count mismatch between API extraction and output."
  )
}

duplicate_objects <- sum(
  duplicated(client_contact$object_id)
)

message(
  "Duplicate object IDs: ",
  duplicate_objects
)

# Export Client Contact data ####
openxlsx2::write_xlsx(
  client_contact,
  here::here("output/jira_asset_client_contact.xlsx")
)

message(
  "Client Contact export complete: ",
  nrow(client_contact),
  " rows and ",
  ncol(client_contact),
  " columns."
)
