#' @title pjm_fact_project_activity
#'
#' @description
#' Loads project activity financial records from the CBRE EDP API into the
#' Bronze layer. The script extracts project activity financial measures,
#' including budgets, commitments, payments, invoicing, and anticipated costs,
#' computes row-level hashes to detect changes, classifies incoming records
#' as new, changed, or unchanged, and appends historical versions to support
#' Bronze layer auditing and change tracking.
#'
#' @database BuildingIntelligence
#' @schema InfBronze
#' @table pjm_fact_project_activity
#'
#' @source CBRE EDP API pjm_fact_project_activity_vw entity
#'
#' @databaselocation Dynamo
#'
#' @load_type Incremental append with hash-based change detection
#' @grain One row per project activity record version per bronze load timestamp
#'
#' @filters Records are retrieved only for the configured ETL extraction window
#' @filters Technical metadata fields are excluded from row-hash calculations
#'   to avoid false-positive change detection
#' @filters Missing records from the current source extract are identified and
#'   logged separately for downstream processing
#'
#' @consumers InfSilver.FactProjectActivity
#'
#' @column project_activity_skey Project activity surrogate key
#' @column project_skey Associated project surrogate key
#' @column record_type Project activity record classification
#' @column balance_to_complete Remaining balance to complete
#' @column awarded_amount Awarded amount
#' @column paid Paid value
#' @column retained Retained value
#' @column invoiced Invoiced value
#' @column payables_remaining_total_value Total remaining payables
#' @column cost_projected_changes_total_value Total projected cost changes
#' @column cost_pending_changes_total_value Total pending cost changes
#' @column cost_pending_commitments_total_value Total pending commitments
#' @column cost_approved_total_value Total approved costs
#' @column cost_approved_changes_total_value Total approved cost changes
#' @column cost_original_total_value Original cost amount
#' @column cost_estimated_total_value Estimated cost amount
#' @column budget_approved_changes_total_value Total approved budget changes
#' @column budget_approved_adjustment_total_value Total approved budget adjustments
#' @column budget_approved_total_value Total approved budget
#' @column budget_estimated_total_value Total estimated budget
#' @column budget_contract_approved_total_value Total approved contract budget
#' @column paid_amount Paid amount measure
#' @column retained_amount Retained amount measure
#' @column invoiced_amount Invoiced amount measure
#' @column budget_adjustments_total_value Total budget adjustments
#' @column anticipated_final_cost Anticipated final project cost
#' @column bronze_batch_id ETL batch identifier for the load execution
#' @column bronze_load_ts UTC timestamp when the Bronze record version was loaded
#'
#' @notes
#' Data is sourced from the CBRE EDP API rather than directly from a
#' database table.
#'
#' This entity contains project activity financial measures used to track
#' project budgets, approved and pending costs, commitments, payments,
#' invoicing, retention, and anticipated final costs.
#'
#' Financial measures are preserved as received from the source system.
#' Data-type conversions and business-oriented column naming are performed
#' in the downstream Silver layer.
#'
#' A hash-gating process classifies rows as New, Changed, or Unchanged before
#' loading. Historical versions are retained through the composite primary key
#' of (project_activity_skey, bronze_load_ts).
#'
#' Missing records from the source extract are identified during processing
#' and recorded for downstream auditing and soft-delete workflows.
#'
#' @owner David Rattray
#' @last_reviewed 2026-11-30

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
TABLE_NAME <- "pjm_fact_project_activity"
CBRE_TABLE_NAME <- "pjm_fact_project_activity_vw"
PRIMARY_KEY <- "project_activity_skey"
STATUS_VALUE <- NULL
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
CHECK_MISSING <- FALSE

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

# Query CBRE API ####
if (is.null(etl_error)) {
  raw_data <- tryCatch(
    {
      call_cbre_api(
        CBRE_TABLE_NAME,
        start_time = etl_window$cbre_start_time,
        end_time = etl_window$cbre_end_time
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "API_Extraction",
        condition = e
      )
      stop(e)
    }
  )
}

# Handle responses
if (raw_data$status == "partial") {
  # True API/network failure
  error_msg <- paste0(
    "API extraction failed for table '",
    CBRE_TABLE_NAME,
    "' ",
    "(window ",
    etl_window$cbre_start_time,
    " to ",
    etl_window$cbre_end_time,
    "): ",
    raw_data$error
  )

  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = as.numeric(difftime(
      Sys.time(),
      task_start,
      units = "secs"
    )),
    status = "FAILURE",
    message = error_msg
  )

  stop(error_msg)
}

if (raw_data$status == "no_data") {
  # API succeeded, nothing to load
  no_data_msg <- paste0(
    "No data returned from API for window ",
    etl_window$cbre_start_time,
    " to ",
    etl_window$cbre_end_time
  )

  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = as.numeric(difftime(
      Sys.time(),
      task_start,
      units = "secs"
    )),
    status = "NO_DATA",
    message = no_data_msg
  )

  cond <- structure(
    list(message = no_data_msg),
    class = c("no_data_condition", "condition")
  )

  stop(cond)
}

EXCLUDED_FROM_HASH <- c(
  "project_activity_skey",
  "source_record_hash",
  "source_system_code",
  "source_client_name",
  "edp_update_by"
)

# dbRemoveTable(con, TARGET_TABLE)
if (is.null(etl_error) && !dbExistsTable(con, TARGET_TABLE)) {
  sql <- glue::glue(
    "CREATE TABLE
    {SCHEMA_NAME}.{TABLE_NAME}
    (
    client_skey                              INT            NULL,
    source_unique_id                         VARCHAR(50)    NULL,
    source_system_code                       VARCHAR(25)    NULL,
    edp_update_ts                            VARCHAR(30)    NULL,
    edp_update_by                            VARCHAR(50)    NULL,
    project_activity_skey                    INT            NOT NULL,
    source_modified_ts                       VARCHAR(30)    NULL,
    source_created_ts                        VARCHAR(30)    NULL,
    record_type                              VARCHAR(25)    NULL,
    balance_to_complete                      VARCHAR(50)    NULL,
    awarded_amount                           VARCHAR(50)    NULL,
    paid                                     VARCHAR(50)    NULL,
    retained                                 VARCHAR(50)    NULL,
    invoiced                                 VARCHAR(50)    NULL,
    payables_remaining_total_value           VARCHAR(50)    NULL,
    cost_projected_changes_total_value       VARCHAR(50)    NULL,
    cost_pending_changes_total_value         VARCHAR(50)    NULL,
    cost_pending_commitments_total_value     VARCHAR(50)    NULL,
    cost_approved_total_value                VARCHAR(50)    NULL,
    cost_approved_changes_total_value        VARCHAR(50)    NULL,
    cost_original_total_value                VARCHAR(50)    NULL,
    cost_estimated_total_value               VARCHAR(50)    NULL,
    budget_approved_changes_total_value      VARCHAR(50)    NULL,
    budget_approved_adjustment_total_value   VARCHAR(50)    NULL,
    budget_approved_total_value              VARCHAR(50)    NULL,
    budget_estimated_total_value             VARCHAR(50)    NULL,
    project_skey                             INT            NULL,
    budget_contract_approved_total_value     VARCHAR(50)    NULL,
    paid_amount                              VARCHAR(50)    NULL,
    retained_amount                          VARCHAR(50)    NULL,
    invoiced_amount                          VARCHAR(50)    NULL,
    source_record_hash                       CHAR(32)       NULL,
    client_additional_dataset                VARCHAR(250)   NULL,
    client_additional_attrib                 VARCHAR(250)   NULL,
    edp_delete_f                             CHAR(1)        NULL,
    budget_adjustments_total_value           VARCHAR(50)    NULL,
    source_client_name                       VARCHAR(50)    NULL,
    currency_translation_rate_skey           INT            NULL,
    anticipated_final_cost                   VARCHAR(50)    NULL,
    edp_create_ts                            VARCHAR(30)    NULL,
    row_hash                                 CHAR(32)       NOT NULL,
    bronze_batch_id                          BIGINT         NOT NULL,
    bronze_load_ts                           DATETIME2(0)   NOT NULL,
    CONSTRAINT PK_bronze_pjm_fact_project_activity PRIMARY KEY CLUSTERED (project_activity_skey, bronze_load_ts)
    );"
  )
  dbExecute(con, sql)
}

# Hash and Classify Data ####
if (is.null(etl_error)) {
  tryCatch(
    {
      data <- raw_data |>
        purrr::pluck("data")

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

# Check for Existing Data not in current API pull ####
if (is.null(etl_error) && CHECK_MISSING) {
  tryCatch(
    {
      missing <- find_missing_from_pull(
        hashed,
        con,
        SCHEMA_NAME,
        TABLE_NAME,
        PRIMARY_KEY,
        status_col = STATUS_VALUE,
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

  stop(etl_error)
}
