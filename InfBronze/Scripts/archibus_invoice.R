#' @title archibus_invoice
#'
#' @description
#' Loads invoice records from a CBRE-generated CSV attachment retrieved through
#' Microsoft Graph into the Bronze layer. The script extracts invoice financial
#' and operational attributes, computes row-level hashes to detect changes,
#' classifies incoming records as new, changed or unchanged, and appends
#' historical versions to support Bronze layer auditing and change tracking.
#'
#' @database BuildingIntelligence
#' @schema InfBronze
#' @table archibus_invoice
#'
#' @source CBRE emailed CSV attachment containing archibus_invoice records
#'
#' @databaselocation Dynamo
#'
#' @load_type Incremental append with hash-based change detection
#' @grain One row per invoice record version per bronze load timestamp
#'
#' @filters Email messages are filtered to the current UTC date and subjects
#'   containing "invoice"
#' @filters The invoice_invoice_id_key business key is excluded from row-hash
#'   calculations to avoid false-positive change detection
#' @filters Missing records from the current source extract are identified and
#'   logged separately for downstream processing
#'
#' @column invoice_invoice_id_key Source-system invoice identifier and primary
#'   business key
#' @column invoice_invoice_id Source-system invoice reference identifier
#' @column invoice_description Source-system invoice description
#' @column invoice_status Source-system invoice status
#' @column invoice_company Source-system company identifier associated with
#'   the invoice
#' @column invoice_date_sent Date the invoice was sent
#' @column invoice_date_expected_rec Expected receipt date
#' @column invoice_terms Source-system invoice payment terms
#' @column invoice_amount_billed Billed invoice amount
#' @column invoice_amount_billed_total Total billed amount
#' @column invoice_amount_approved Approved invoice amount
#' @column invoice_amount_reimbursable Reimbursable invoice amount
#' @column invoice_amount_closed Closed invoice amount
#' @column invoice_amount_tax Invoice tax amount
#' @column invoice_tax_rate Invoice tax rate
#' @column invoice_qty_invoiced Quantity invoiced
#' @column invoice_qty_received Quantity received
#' @column invoice_qty_accepted Quantity accepted
#' @column row_hash MD5 hash of tracked business attributes used for change
#'   detection
#' @column bronze_batch_id ETL batch identifier for the load execution
#' @column bronze_load_ts UTC timestamp when the Bronze record version was loaded
#'
#' @notes
#' Data is sourced from a CBRE-generated CSV attachment delivered to the
#' RPD.SpBooking mailbox and retrieved using Microsoft Graph.
#'
#' The script searches the 30 most recent inbox messages, selects messages
#' received on the current UTC date with "invoice" in the subject, and
#' processes the first attachment from the selected message.
#'
#' Source column names are normalized by replacing periods with underscores
#' before loading.
#'
#' Invoice records include financial amounts, quantities, tax components,
#' payment terms, and operational status information. Additional financial
#' attributes are retained in the table schema.
#'
#' A hash-gating process classifies rows as New, Changed, or Unchanged before
#' loading. Historical versions are retained through the composite primary key
#' of (invoice_invoice_id_key, bronze_load_ts).
#'
#' Missing records from the source extract are identified during processing
#' and recorded in the ETL audit results for downstream reconciliation.
#'
#' @owner David Rattray
#' @last_reviewed 2026-12-23

# For server logging
# Begin timer
task_start <- Sys.time()
etl_error <- NULL

# Setup necessary variables
ETL_STATUS <- "PROD"
SQL_SERVER <- if (ETL_STATUS == "PROD") {
  "dynamo.idir.bcgov\\CA_PRD"
} else {
  "windfarm.idir.bcgov\\CA_TST"
}
DB_NAME <- "BuildingIntelligence"
SCHEMA_NAME <- "InfBronze"
TABLE_NAME <- "archibus_invoice"
CBRE_TABLE_NAME <- "archibus_invoice"
PRIMARY_KEY <- c("invoice_invoice_id_key")
EMAIL_FILTER <- "invoice"
TARGET_TABLE <- DBI::Id(schema = SCHEMA_NAME, table = TABLE_NAME)
TEMP_TABLE <- paste0("#", TABLE_NAME, "Temp")
API_NAME <- "CBRE"
SCRIPT_NAME <- if (ETL_STATUS == "PROD") {
  paste0("PROD-", TABLE_NAME)
} else {
  paste0("TEST-", TABLE_NAME)
}
BATCH_ID <- as.numeric(format(task_start, "%Y%m%d%H%M%S", tz = "UTC"))
AUDIT_TABLE <- DBI::Id(schema = "ServerLogs", table = SCHEMA_NAME)
CHECK_MISSING <- TRUE

# Connect to SQL database
if (is.null(etl_error)) {
  tryCatch(
    {
      con <- dbConnect(
        odbc(),
        driver = "ODBC Driver 17 for SQL Server",
        server = SQL_SERVER,
        database = DB_NAME,
        Trusted_Connection = "Yes"
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "database_connection",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# connect to graph api
appId <- "267fc93d-3fa0-4942-88f9-02f4f7fee693"
tenantId <- "6fdb5200-3d0d-4a8a-b036-d3685e359adc"
mailbox <- "RPD.SpBooking@gov.bc.ca"
credential <- keyring::key_get(service = "GraphAPI", username = appId)

current_date <- as.POSIXct(Sys.Date(), tz = "UTC")

# Set proxy environment variable
apply_proxy_env_if_needed()
# Sys.setenv(HTTPS_PROXY = "142.34.229.249:8080")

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
    `$top` = 30, # number of messages to return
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

target_id <- emails_df |>
  filter(received_datetime == current_date) |>
  filter(stringr::str_detect(subject, EMAIL_FILTER)) |>
  pull(id)

# get attachment
resp_att <- request("https://graph.microsoft.com/v1.0") |>
  req_url_path_append(
    "users",
    mailbox,
    "messages",
    target_id,
    "attachments"
  ) |>
  req_auth_bearer_token(access_token) |>
  req_perform()

attachments <- resp_body_json(resp_att)$value

att <- attachments[[1]]

raw_bytes <- base64decode(att$contentBytes)

email_data <- readr::read_csv(I(rawToChar(raw_bytes)), show_col_types = FALSE)

data <- email_data |>
  rename_with(~ gsub("\\.", "_", .))

EXCLUDED_FROM_HASH <- c(
  "invoice_invoice_id_key" # natural key itself — not a "value" to hash
)

# dbRemoveTable(con, TARGET_TABLE)
if (is.null(etl_error) && !dbExistsTable(con, TARGET_TABLE)) {
  sql <- glue::glue(
    "CREATE TABLE
    {SCHEMA_NAME}.{TABLE_NAME}
    (
      invoice_invoice_id_key          INT           NOT NULL,
      invoice_qty_received            DECIMAL(19,4) NULL,
      invoice_amount_billed           DECIMAL(19,2) NULL,
      invoice_description             VARCHAR(1000) NULL,
      invoice_amount_reimbursable     DECIMAL(19,2) NULL,
      invoice_amount_approved         DECIMAL(19,2) NULL,
      invoice_qty_accepted            DECIMAL(19,4) NULL,
      invoice_amount_lien_tax         DECIMAL(19,2) NULL,
      invoice_amount_lien             DECIMAL(19,2) NULL,
      invoice_tax_rate                DECIMAL(19,4) NULL,
      invoice_date_expected_rec       DATETIME2     NULL,
      invoice_amount_billed_total     DECIMAL(19,2) NULL,
      invoice_amount_vat_invoice      DECIMAL(19,2) NULL,
      invoice_date_sent               DATETIME2     NULL,
      invoice_terms                   VARCHAR(20)   NULL,
      invoice_amount_tot_invoice      DECIMAL(19,2) NULL,
      invoice_qty_invoiced            DECIMAL(19,4) NULL,
      invoice_amount_deficiency_tax   DECIMAL(19,2) NULL,
      invoice_company                 BIGINT        NULL,
      invoice_invoice_id              BIGINT        NULL,
      invoice_amount_base_invoice     DECIMAL(19,2) NULL,
      invoice_amount_deficiency       DECIMAL(19,2) NULL,
      invoice_status                  VARCHAR(20)   NULL,
      invoice_amount_closed           DECIMAL(19,2) NULL,
      invoice_amount_tax              DECIMAL(19,2) NULL,
      row_hash                        CHAR(32)      NOT NULL,
      bronze_batch_id                 BIGINT        NOT NULL,
      bronze_load_ts                  DATETIME2(0)  NOT NULL,
      CONSTRAINT PK_bronze_invoice PRIMARY KEY CLUSTERED ({paste(PRIMARY_KEY, collapse = ', ')}, bronze_load_ts)
    );"
  )

  dbExecute(con, sql)
}

# Hash and Classify Data ####
if (is.null(etl_error)) {
  tryCatch(
    {
      tracked_cols <- get_tracked_cols(data, EXCLUDED_FROM_HASH)

      hashed <- data |>
        add_row_hash(PRIMARY_KEY, tracked_cols) |>
        mutate(
          bronze_load_ts = as.POSIXct(task_start, tz = "UTC"),
          bronze_batch_id = BATCH_ID
        )

      classified_data <- classify_incoming(
        hashed,
        con,
        SCHEMA_NAME,
        TABLE_NAME,
        PRIMARY_KEY
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "hash_classify",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# Check Missing Data ####
# Values in the database that don't exist in current API load
if (is.null(etl_error) && CHECK_MISSING) {
  tryCatch(
    {
      missing <- find_missing_from_pull(
        hashed,
        con,
        SCHEMA_NAME,
        TABLE_NAME,
        PRIMARY_KEY,
        status_col = NULL,
        task_start,
        BATCH_ID
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "find_missing",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# Apply Hash Gate ####
if (is.null(etl_error)) {
  tryCatch(
    {
      log_row <- apply_hash_gate(
        con,
        classified_data,
        TARGET_TABLE,
        API_NAME,
        CBRE_TABLE_NAME,
        BATCH_ID,
        task_start,
        ETL_STATUS
      )

      if (!CHECK_MISSING) {
        audit_row <- log_row |>
          mutate(
            Missing = 0,
            Duration = round(
              (interval(task_start, Sys.time()) / dseconds()),
              digits = 2
            )
          )
      } else {
        audit_row <- log_row |>
          mutate(
            Missing = nrow(missing),
            Duration = round(
              (interval(task_start, Sys.time()) / dseconds()),
              digits = 2
            )
          )
      }
      DBI::dbAppendTable(con, AUDIT_TABLE, audit_row)

      cat(
        "ETL complete — Audit Row Written:",
        audit_row$New,
        " new, ",
        audit_row$Changed,
        " changed, and ",
        audit_row$Unchanged,
        " unchanged.",
        "\n"
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "apply_hash_gate",
        condition = e
      )
      etl_error <<- e
    }
  )
}

task_end <- Sys.time()
task_duration <- interval(task_start, task_end) / dseconds()


if (is.null(etl_error)) {
  if (!CHECK_MISSING) {
    log_daily_etl_run(
      api_name = API_NAME,
      script_name = SCRIPT_NAME,
      table_name = TABLE_NAME,
      duration = task_duration,
      status = "SUCCESS",
      n_inserted = audit_row$New,
      n_updated = audit_row$Changed,
      n_deleted = 0,
      message = "ETL completed successfully"
    )
  } else {
    log_daily_etl_run(
      api_name = API_NAME,
      script_name = SCRIPT_NAME,
      table_name = TABLE_NAME,
      duration = task_duration,
      status = "SUCCESS",
      n_inserted = audit_row$New,
      n_updated = audit_row$Changed,
      n_deleted = nrow(missing),
      message = "ETL completed successfully"
    )
  }

  if (exists("con", inherits = FALSE) && DBI::dbIsValid(con)) {
    DBI::dbDisconnect(con)
  }

  # Unset proxy environment variable
  Sys.unsetenv("HTTPS_PROXY")
} else {
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    status = "FAILURE",
    message = substr(etl_error$message, 1, 500)
  )

  if (exists("con", inherits = FALSE) && DBI::dbIsValid(con)) {
    DBI::dbDisconnect(con)
  }

  # Unset proxy environment variable
  Sys.unsetenv("HTTPS_PROXY")

  stop(etl_error)
}

# rename(
#   invoice_invoice_id_key = invoice.invoice_id.key,
#   invoice_qty_received = invoice.qty_received,
#   invoice_amount_billed = invoice.amount_billed,
#   invoice_description = invoice.description,
#   invoice_amount_reimbursable = invoice.amount_reimbursable,
#   invoice_amount_approved = invoice.amount_approved,
#   invoice_qty_accepted = invoice.qty_accepted,
#   invoice_amount_lien_tax = invoice.amount_lien_tax,
#   invoice_amount_lien = invoice.amount_lien,
#   invoice_tax_rate = invoice.tax_rate,
#   invoice_date_expected_rec = invoice.date_expected_rec,
#   invoice_amount_billed_total = invoice.amount_billed_total,
#   invoice_amount_vat_invoice = invoice.amount_vat_invoice,
#   invoice_date_sent = invoice.date_sent,
#   invoice_terms = invoice.terms,
#   invoice_amount_tot_invoice = invoice.amount_tot_invoice,
#   invoice_qty_invoiced = invoice.qty_invoiced,
#   invoice_amount_deficiency_tax = invoice.amount_deficiency_tax,
#   invoice_company = invoice.company,
#   invoice_invoice_id = invoice.invoice_id,
#   invoice_amount_base_invoice = invoice.amount_base_invoice,
#   invoice_amount_deficiency = invoice.amount_deficiency,
#   invoice_status = invoice.status,
#   invoice_amount_closed = invoice.amount_closed,
#   invoice_amount_tax = invoice.amount_tax
# )
