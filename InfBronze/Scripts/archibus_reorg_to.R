# For server logging
# Begin timer
task_start <- Sys.time()
etl_error <- NULL

# Setup necesNULL# Setup necessary variables
ETL_STATUS <- "PROD"
SQL_SERVER <- if (ETL_STATUS == "PROD") {
  "dynamo.idir.bcgov\\CA_PRD"
} else {
  "windfarm.idir.bcgov\\CA_TST"
}
DB_NAME <- "BuildingIntelligence"
SCHEMA_NAME <- "InfBronze"
TABLE_NAME <- "archibus_reorg_to"
CBRE_TABLE_NAME <- "archibus_reorg_to"
EMAIL_FILTER <- "reorg_to"
PRIMARY_KEY <- c("reorg_to_company_key", "reorg_to_company_new_key")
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
  rename(
    reorg_to_company_new_key = `reorg_to.company_new.key`,
    reorg_to_company_key = `reorg_to.company.key`,
    reorg_to_company_new = `reorg_to.company_new`,
    reorg_to_project_id = `reorg_to.project_id`,
    reorg_to_company = `reorg_to.company`,
    reorg_to_project_id_key = `reorg_to.project_id.key`
  )

EXCLUDED_FROM_HASH <- c(
  "reorg_to_company_key", # natural key itself — not a "value" to hash
  "reorg_to_company_new_key" # natural key itself — not a "value" to hash
)

# dbRemoveTable(con, TARGET_TABLE)
if (is.null(etl_error) && !dbExistsTable(con, TARGET_TABLE)) {
  sql <- glue::glue(
    "CREATE TABLE
    {SCHEMA_NAME}.{TABLE_NAME}
    (
      reorg_to_company_new_key         INT          NOT NULL,
      reorg_to_company_key             INT          NOT NULL,
      reorg_to_company_new             INT          NULL,
      reorg_to_project_id              VARCHAR(25)  NULL,
      reorg_to_company                 INT          NULL,
      reorg_to_project_id_key          VARCHAR(25)  NULL,
      row_hash                         CHAR(32)     NOT NULL,
      bronze_batch_id                  BIGINT       NOT NULL,
      bronze_load_ts                   DATETIME2(0) NOT NULL,
      CONSTRAINT PK_bronze_reorg_to PRIMARY KEY CLUSTERED ({paste(PRIMARY_KEY, collapse = ', ')}, bronze_load_ts)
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
  if(!CHECK_MISSING) {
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


