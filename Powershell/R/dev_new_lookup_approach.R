AddressList <- output |>
  select(linkAddress = streetaddress, linkCity = l) |>
  distinct()

normalize_address <- function(address) {
  address |>
    str_to_upper() |>
    str_squish() |>

    # Normalize dash characters
    str_replace_all("[\u2013\u2014]", "-") |>

    # Remove mailing address suffixes
    str_remove(
      "\\s*[;,]\\s*(PO BOX|BOX|BAG)\\b.*$"
    ) |>

    # Remove floor prefixes: FLR 4 -, FLR 4E -
    str_remove(
      "^FLR\\s+\\d+[A-Z]?\\s*-\\s*"
    ) |>

    # Remove written floor prefixes
    str_remove(
      "^\\d+(ST|ND|RD|TH)\\s+FLOOR\\s*[-,]?\\s*"
    ) |>

    # Clean up
    str_squish()
}

AddressList2 <- AddressList |>
  mutate(
    queryAddress = normalize_address(linkAddress)
  )

  filter(linkAddress != "") |>
  mutate(
    geo_unit = "",
    geo_address = "",
    score = "",
    precision = ""
  )



api_key <- keyring::key_get(
  service = "BCGEOCODER_API",
  keyring = NULL
)

query_url = 'https://geocoder.api.gov.bc.ca/addresses.geojson?addressString='
current_address <- NA_character_
rate_limit_warning_logged <- FALSE

for (ii in 1:nrow(AddressList)) {
  current_address <- paste(
    AddressList$linkAddress[ii],
    AddressList$linkCity[ii]
  )

  location <- paste0(
    stringr::str_replace_all(
      AddressList[ii, "linkAddress"],
      c(
        "#" = "",
        "@" = "",
        ";" = "",
        "’" = "",
        "–" = "",
        "[|]" = "",
        "[P][O][\\s+][B][Oo][Xx][\\s+][0-9]+[\\s+][Ss][Tt][Nn][\\s+][Pp][Rr][Oo][Vv][\\s+][Gg][Oo][Vv][Tt]*" = "",
        "\\s+" = "%20"
      )
    ),
    "%20",
    stringr::str_replace_all(
      AddressList[ii, "linkCity"],
      c(
        ";" = "",
        "’" = "",
        "–" = "",
        "[|]" = "",
        "\\s+" = "%20"
      )
    )
  )

  req <- request(paste0(query_url, location)) |>
    req_headers_redacted(API_KEY = api_key) |>
    req_retry(max_tries = 3) |>
    req_error(is_error = function(req) FALSE) |>
    req_perform()

  status <- resp_status(req)

  if (status >= 400) {

    log_etl_error(
      api_name = API_NAME,
      script_name = SCRIPT_NAME,
      table_name = TABLE_NAME,
      step = "BC_Geocoder",
      condition = simpleError(
        paste(
          "Status:", status,
          "| Address:", current_address,
          "| Remaining:",
          resp_header(req, "ratelimit-remaining", default = "NA"),
          "| Reset:",
          resp_header(req, "ratelimit-reset", default = "NA")
        )
      )
    )

    stop(
      paste("BC Geocoder returned HTTP", status)
    )
  }

  remaining <- suppressWarnings(
    as.numeric(
      resp_header(req, "ratelimit-remaining")
    )
  )

  if (!rate_limit_warning_logged && !is.na(remaining) && remaining <= 100) {
    log_etl_warning(
      api_name = API_NAME,
      script_name = SCRIPT_NAME,
      table_name = TABLE_NAME,
      step = "BC_Geocoder",
      message = paste(
        "Approaching rate limit. Remaining requests:",
        remaining
      )
    )

    rate_limit_warning_logged <- TRUE
  }

  resp <- req |> resp_body_json()

  if (!is.null(resp$features[[1]]$properties$fullSiteDescriptor)){
    AddressList$geo_unit[ii] <- resp$features[[1]]$properties$fullSiteDescriptor
  }

  if (!is.null(AddressList$geo_address[ii] <- resp$features[[1]]$properties$streetAddress)){
    AddressList$geo_address[ii] <- resp$features[[1]]$properties$streetAddress
  }

  AddressList$precision[ii] <- resp$features[[
    1
  ]]$properties$precisionPoints
  AddressList$score[ii] <- resp$features[[1]]$properties$score

  if (ii %% 100 == 0) {
    log_etl_process(
      script_name = SCRIPT_NAME,
      step = "BC_Geocoder",
      status = "PROGRESS",
      message = paste(
        "Processed", ii, "of", nrow(AddressList), "addresses"
      )
    )
  }
}
