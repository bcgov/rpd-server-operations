source(here::here("utilities/utilities.R"))

library(AzureAuth)
appId <- "267fc93d-3fa0-4942-88f9-02f4f7fee693"
tenantId <- "6fdb5200-3d0d-4a8a-b036-d3685e359adc"
mailbox <- "RPD.SpBooking@gov.bc.ca"
credential <- keyring::key_get(service = "GraphAPI", username = appId)

token <- AzureAuth::get_azure_token(
  resource = "https://graph.microsoft.com",
  tenant = tenantId,
  app = appId,
  password = credential,
  auth_type = "client_credentials",
  use_cache = FALSE
)

access_token <- token$credentials$access_token

# Build the request
resp <- request("https://graph.microsoft.com/v1.0") |>
  req_url_path_append("users", mailbox, "mailFolders", "inbox", "messages") |>
  req_url_query(
    `$top` = 25, # number of messages to return
    `$orderby` = "receivedDateTime desc", # most recent first
    `$select` = "subject,from,receivedDateTime,bodyPreview,isRead"
  ) |>
  req_auth_bearer_token(access_token) |>
  req_perform()

emails <- resp_body_json(resp)

emails_df <- purrr::map_dfr(
  emails$value,
  ~ tibble(
    id = .x$id,
    subject = .x$subject,
    received_datetime = as.POSIXct(.x$receivedDateTime, tz = "UTC"),
    from_email = .x$from$emailAddress$address
  )
)

# "Data Request - Api_reorg_to_v1 - 2026-12-02_16-56-58"

# get full email and check for attachments
resp <- request("https://graph.microsoft.com/v1.0") |>
  req_url_path_append("users", mailbox, "messages", emails$value[[1]]$id) |>
  req_url_query(
    `$select` = "subject,from,receivedDateTime,body,hasAttachments"
  ) |>
  req_auth_bearer_token(access_token) |>
  req_perform()

msg <- resp_body_json(resp)

# Full HTML (or text) body
body_content <- msg$body$content
body_type <- msg$body$contentType # "html" or "text"

# Check before bothering with attachments
msg$hasAttachments
