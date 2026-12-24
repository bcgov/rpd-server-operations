# id	              name	         schema_customId
# customfield_10184	Space (migrated)	10184
# customfield_10298	Address (migrated)	10298
# customfield_10267	Floors/Rooms (migrated)	10267
# customfield_10259	Building Address (migrated)	10259
# customfield_11206	Description	11206
# customfield_10235	Building Number (migrated)	10235
# customfield_10335	Current Field (migrated)	10335
# customfield_11666	Building Number:	11666
# customfield_11668	Building Address:	11668
# customfield_10326	City (migrated 2)	10326
# customfield_10309	Change Field (migrated)	10309

source(here::here("utilities/utilities.R"))

# Load necessary packages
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

email <- "david.rattray@gov.bc.ca"
api_key <- keyring::key_get(
  service = "JIRA_API",
  username = email,
  keyring = NULL
)

token <- base64encode(charToRaw(paste0(email, ":", api_key)))
token_string <- paste("Basic", token)

base_url <- "https://inf-dev.atlassian.net/rest/api/3/"

# Discover Jira custom fields ####
query_url <- paste0(
  base_url,
  "field"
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

field_data <- resp |> resp_body_json()

# Build custom field lookup ####
custom_field_lookup <- purrr::map_dfr(
  field_data,
  function(field) {
    if (!isTRUE(field$custom)) {
      return(NULL)
    }

    tibble::tibble(
      field_id = field$id,
      field_name = field$name,
      schema_customId = field$schema$customId %||% NA_integer_,
      schema_type = field$schema$type %||% NA_character_,
      schema_custom = field$schema$custom %||% NA_character_
    )
  }
)

# print(custom_field_lookup, n = Inf)

# Select target custom field ####
selected_field <- "customfield_10298"

target_field <- custom_field_lookup |>
  dplyr::filter(
    field_id == selected_field
  )

# print(target_field)

# Discover custom field contexts ####
query_url <- paste0(
  base_url,
  "field/",
  selected_field,
  "/context"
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

field_contexts <- resp |> resp_body_json()

field_context_lookup <- purrr::map_dfr(
  field_contexts$values,
  ~ tibble::tibble(
    context_id = .x$id,
    context_name = .x$name,
    is_global = .x$isGlobalContext,
    all_issue_types = .x$isAnyIssueType
  )
)

print(field_context_lookup)
