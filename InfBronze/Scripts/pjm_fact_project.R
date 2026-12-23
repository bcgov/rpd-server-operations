#' @title pjm_fact_project
#'
#' @description
#' Retrieves project management fact records from the CBRE project management
#' dataset and stores a historized copy in the Bronze layer. Records are
#' loaded with source-system metadata, change tracking information, and
#' historical version retention to support downstream Silver and Gold
#' transformations.
#'
#' @database BuildingIntelligence
#' @schema InfBronze
#' @table pjm_fact_project
#'
#' @source CBRE Project Management fact_project entity
#'
#' @databaselocation Dynamo
#'
#' @load_type Incremental historized load
#' @grain One row per project record version
#'
#' @filters No source-side filters applied
#'
#' @consumers InfSilver.PjmFactProject
#'
#' @column project_skey Project surrogate key
#' @column source_unique_id Source-system project identifier
#' @column project_status Current project status
#' @column project_phase Current project phase
#' @column source_client_name Client name associated with the project
#' @column property_skey Associated property surrogate key
#' @column client_skey Associated client surrogate key
#' @column estimated_budget Estimated project budget
#' @column estimated_pjm_fees Estimated project management fees
#' @column lease_end_date Lease end date associated with the project
#' @column source_record_hash Source-system supplied record hash
#' @column edp_delete_f Source deletion indicator
#' @column row_hash Copilot-generated business-content hash
#' @column bronze_batch_id Bronze load batch identifier
#' @column bronze_load_ts Bronze load timestamp
#'
#' @notes
#' Data is sourced from the CBRE project management platform.
#'
#' The Bronze layer preserves source-system values with minimal
#' transformation and retains historical versions of records when business
#' attributes change.
#'
#' row_hash excludes source-system audit fields and is used to detect
#' business-content changes across loads.
#'
#' Records marked as deleted in the source system are retained for
#' historical tracking.
#'
#' @owner David Rattray
#' @last_reviewed 2026-12-02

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
TABLE_NAME <- "pjm_fact_project"
CBRE_TABLE_NAME <- "pjm_fact_project_vw"
PRIMARY_KEY <- "project_skey"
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
    etl_window$start_time,
    " to ",
    etl_window$end_time,
    "): ",
    raw_data$error
  )
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = as.numeric(difftime(Sys.time(), task_start, units = "secs")),
    status = "FAILURE",
    message = error_msg
  )
  stop(error_msg)
}

if (raw_data$status == "no_data") {
  # API succeeded, nothing to load
  no_data_msg <- paste0(
    "No data returned from API for window ",
    etl_window$start_time,
    " to ",
    etl_window$end_time
  )
  cat(no_data_msg, "— nothing to load. Exiting gracefully.\n")
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = as.numeric(difftime(Sys.time(), task_start, units = "secs")),
    status = "NO_DATA",
    message = no_data_msg
  )
  cond <- structure(
    class = c("no_data_condition", "condition"),
    list(message = no_data_msg)
  )
  stop(cond)
}

EXCLUDED_FROM_HASH <- c(
  "project_skey",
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
    project_duration               VARCHAR(50)   NULL,
    property_skey                  INT           NULL,
    building_use_type_skey         INT           NULL,
    accounting_phase               VARCHAR(50)   NULL,
    source_created_ts              VARCHAR(30)   NULL,
    source_modified_ts             VARCHAR(30)   NULL,
    global_region_skey             INT           NULL,
    geographical_region_skey       INT           NULL,
    sub_region_skey                INT           NULL,
    client_region_skey             INT           NULL,
    client_sub_region_skey         INT           NULL,
    target_finish_date             VARCHAR(30)   NULL,
    target_start_date              VARCHAR(30)   NULL,
    estimated_pjm_fees             DECIMAL(18,2) NULL,
    estimated_budget               DECIMAL(18,2) NULL,
    charter_date                   VARCHAR(30)   NULL,
    seat_type                      VARCHAR(50)   NULL,
    seat_count                     INT           NULL,
    staff_count                    INT           NULL,
    usable_area_uom                VARCHAR(10)   NULL,
    source_unique_id               VARCHAR(20)   NULL,
    source_client_name             VARCHAR(50)   NULL,
    rentable_area_uom              VARCHAR(10)   NULL,
    client_skey                    INT           NULL,
    gross_area_uom                 VARCHAR(10)   NULL,
    total_project_sf               DECIMAL(18,2) NULL,
    source_record_hash             VARCHAR(50)   NULL,
    edp_delete_f                   VARCHAR(5)    NULL,
    client_additional_attrib       VARCHAR(8000) NULL,
    client_additional_dataset      VARCHAR(500)  NULL,
    charter_date_approved_5        VARCHAR(30)   NULL,
    client_company_skey            INT           NULL,
    fee_split_to_delivery_account  VARCHAR(30)   NULL,
    fee_split_to_variable_office   VARCHAR(30)   NULL,
    charter_date_approved_4        VARCHAR(30)   NULL,
    charter_date_approved_3        VARCHAR(30)   NULL,
    charter_date_approved_2        VARCHAR(30)   NULL,
    charter_date_approved_1        VARCHAR(30)   NULL,
    client_charter_date_approved   VARCHAR(30)   NULL,
    fee_split_to_multi_market      VARCHAR(30)   NULL,
    fee_split_to_gws               VARCHAR(30)   NULL,
    gross_area                     VARCHAR(20)   NULL,
    director_charter_date_approved VARCHAR(30)   NULL,
    charter_approval_date          VARCHAR(30)   NULL,
    pjm_charter_approved_date      VARCHAR(30)   NULL,
    rentable_area                  VARCHAR(20)   NULL,
    usable_area                    VARCHAR(20)   NULL,
    project_status                 VARCHAR(20)   NULL,
    project_phase                  VARCHAR(20)   NULL,
    project_skey                   INT           NOT NULL,
    spoc_pjm_charter_date_approved VARCHAR(30)   NULL,
    lease_end_date                 VARCHAR(30)   NULL,
    pmo_phase                      VARCHAR(30)   NULL,
    edp_update_by                  VARCHAR(20)   NULL,
    edp_update_ts                  VARCHAR(50)   NULL,
    source_system_code             VARCHAR(20)   NULL,
    project_contingency_percent    VARCHAR(30)   NULL,
    heery_region_skey              INT           NULL,
    heery_sub_region_skey          INT           NULL,
    fusion_region_skey             INT           NULL,
    fusion_sub_region_skey         INT           NULL,
    fusion_exempt_f                VARCHAR(5)    NULL,
    reporting_hierarchy_skey       INT           NULL,
    edp_create_ts                  VARCHAR(30)   NULL,
    row_hash                       CHAR(32)      NOT NULL,
    bronze_batch_id                BIGINT        NOT NULL,
    bronze_load_ts                 DATETIME2(0)  NOT NULL
    CONSTRAINT PK_bronze_pjm_fact_project PRIMARY KEY CLUSTERED ({PRIMARY_KEY}, bronze_load_ts)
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
