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

if (resp_status(resp) == "200") {
  workspace_id <- resp |>
    resp_body_json() |>
    purrr::pluck("values") |>
    tibble::enframe() |>
    pull(value) |>
    unlist()
}

# discover object types ####
query_url <- paste0(
  "https://api.atlassian.com/jsm/assets/workspace/",
  workspace_id,
  "/v1/objectschema/138/objecttypes"
)

resp <- request(query_url) |>
  req_headers(
    Authorization = token_string,
    Accept = "application/json"
  ) |>
  apply_proxy_if_needed() |>
  req_perform()

data <- resp |>
  resp_body_json()

# Pull everything with ObjectTypeId 228 ####
query_url <- paste0(
  "https://api.atlassian.com/jsm/assets/workspace/",
  workspace_id,
  "/v1/object/aql"
)

resp <- request(query_url) |>
  req_headers_redacted(
    Authorization = token_string
  ) |>
  req_headers(
    Accept = "application/json"
  ) |>
  req_body_json(list(
    qlQuery = "objectTypeId = 228"
  )) |>
  req_method("POST") |>
  apply_proxy_if_needed() |>
  req_perform()

data <- resp |> resp_body_json()


# Pull everything from schema 138 ####
query_url <- paste0(
  "https://api.atlassian.com/jsm/assets/workspace/",
  workspace_id,
  "/v1/object/aql"
)

resp <- request(query_url) |>
  req_headers_redacted(
    Authorization = token_string
  ) |>
  req_headers(
    Accept = "application/json"
  ) |>
  req_body_json(list(
    qlQuery = "objectSchemaId = 138"
  )) |>
  req_method("POST") |>
  apply_proxy_if_needed() |>
  req_perform()

data <- resp |> resp_body_json()

purrr::map_dfr(
  data$objectTypeAttributes,
  ~ tibble::tibble(
    id = .x$id,
    name = .x$name
  )
)

attribute_lookup <- purrr::map_dfr(
  data$objectTypeAttributes,
  ~ tibble::tibble(
    attribute_id = .x$id,
    attribute_name = janitor::make_clean_names(.x$name)
  )
)

attribute_values <- purrr::map_dfr(
  data$values,
  function(object) {
    purrr::map_dfr(
      object$attributes,
      function(attribute) {
        tibble::tibble(
          object_id = object$id,
          object_key = object$objectKey,
          object_label = object$label,
          attribute_id = attribute$objectTypeAttributeId,
          attribute_value = attribute$objectAttributeValues[[1]]$value
        )
      }
    )
  }
)

attribute_output <- attribute_values |>
  dplyr::left_join(
    attribute_lookup,
    by = c("attribute_id")
  )

client_contact <- attribute_output |>
  dplyr::select(
    object_id,
    object_key,
    object_label,
    attribute_name,
    attribute_value
  ) |>
  tidyr::pivot_wider(
    names_from = attribute_name,
    values_from = attribute_value
  )

openxlsx2::write_xlsx(
  client_contact,
  here::here("output/jira_asset_client_contact.xlsx")
)
