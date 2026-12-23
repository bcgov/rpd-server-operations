#' @title archibus_rm
#'
#' @description
#' Loads room records from the CBRE API into the Bronze layer. The script
#' extracts room data for the configured ETL window, computes row-level hashes
#' to detect changes, classifies incoming records as new, changed, or
#' unchanged, and appends historical versions to support Bronze layer auditing
#' and change tracking.
#'
#' @database BuildingIntelligence
#' @schema InfBronze
#' @table archibus_rm
#'
#' @source CBRE API archibus_rm entity
#'
#' @databaselocation Dynamo
#'
#' @load_type Incremental append with hash-based change detection
#' @grain One row per room record version per bronze load timestamp
#'
#' @filters Records are retrieved only for the configured ETL extraction window
#' @filters Technical metadata fields are excluded from row-hash calculations
#'   to avoid false-positive change detection
#' @filters Missing records from the current source extract are identified and
#'   logged separately for downstream processing
#'
#' @consumers InfSilver.ArchibusRoom
#'
#' @column rm_bl_id Building identifier associated with the room
#' @column rm_fl_id Floor identifier associated with the room
#' @column rm_rm_id Room identifier within the floor
#' @column rm_rm_type Room type classification
#' @column rm_rm_use Intended room use classification
#' @column rm_status_pobc Current room lifecycle status
#' @column row_hash MD5 hash of tracked business attributes used for change detection
#' @column bronze_batch_id ETL batch identifier for the load execution
#' @column bronze_load_ts UTC timestamp when the Bronze record version was loaded
#'
#' @notes
#' Data is sourced from the CBRE API rather than directly from a database
#' table.
#'
#' Room records represent the physical room inventory within buildings and
#' floors, including occupancy, departmental assignment, lease linkage, space
#' classifications, and room characteristics.
#'
#' A hash-gating process classifies rows as New, Changed, or Unchanged before
#' loading. Historical versions are retained through the composite primary key
#' of (rm_bl_id, rm_fl_id, rm_rm_id, bronze_load_ts).
#'
#' Missing records from the source extract are identified during processing and
#' recorded for downstream auditing and soft-delete workflows.
#'
#' @owner David Rattray
#' @last_reviewed 2026-11-23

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
TABLE_NAME <- "archibus_rm"
CBRE_TABLE_NAME <- "archibus_rm"
PRIMARY_KEY <- c("rm_bl_id", "rm_fl_id", "rm_rm_id")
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
  "rm_bl_id", # composite key value — not a "value" to hash
  "rm_fl_id", # composite key value — not a "value" to hash
  "rm_rm_id", # composite key value — not a "value" to hash
  "md5_hash", # partner-supplied hash — not used
  "edp_last_updated_timestamp",
  "edp_update_ts",
  "source_system",
  "source_account_name"
)

# dbRemoveTable(con, TARGET_TABLE)
if (is.null(etl_error) && !dbExistsTable(con, TARGET_TABLE)) {
  sql <- glue::glue(
    "CREATE TABLE
    {SCHEMA_NAME}.{TABLE_NAME}
    (
      rm_appropriated              VARCHAR(50)  NULL,
      rm_area                      VARCHAR(50)  NULL,
      rm_area_alloc                VARCHAR(50)  NULL,
      rm_area_chargable            VARCHAR(50)  NULL,
      rm_area_comn                 VARCHAR(50)  NULL,
      rm_area_comn_nocup           VARCHAR(50)  NULL,
      rm_area_comn_ocup            VARCHAR(50)  NULL,
      rm_area_comn_rm              VARCHAR(50)  NULL,
      rm_area_comn_serv            VARCHAR(50)  NULL,
      rm_area_manual               VARCHAR(50)  NULL,
      rm_area_unalloc              VARCHAR(50)  NULL,
      rm_bl_id                     VARCHAR(50)  NOT NULL,
      rm_cap_em                    VARCHAR(50)  NULL,
      rm_cap_em_target             VARCHAR(50)  NULL,
      rm_cost                      VARCHAR(50)  NULL,
      rm_cost_space                VARCHAR(50)  NULL,
      rm_cost_sqft                 VARCHAR(50)  NULL,
      rm_count_em                  VARCHAR(50)  NULL,
      rm_date_costs_end            VARCHAR(30)  NULL,
      rm_date_costs_start          VARCHAR(30)  NULL,
      rm_date_end_pobc             VARCHAR(30)  NULL,
      rm_date_last_surveyed        VARCHAR(30)  NULL,
      rm_date_start_pobc           VARCHAR(30)  NULL,
      rm_dp_id                     VARCHAR(50)  NULL,
      rm_dv_id                     VARCHAR(50)  NULL,
      rm_dwgname                   VARCHAR(100) NULL,
      rm_ehandle                   VARCHAR(100) NULL,
      rm_extension                 VARCHAR(50)  NULL,
      rm_fl_id                     VARCHAR(50)  NOT NULL,
      rm_geo_objectid              VARCHAR(100) NULL,
      rm_handicap_space            VARCHAR(50)  NULL,
      rm_hotelable                 VARCHAR(50)  NULL,
      rm_lat                       VARCHAR(100) NULL,
      rm_layer_name                VARCHAR(100) NULL,
      rm_length                    VARCHAR(50)  NULL,
      rm_lon                       VARCHAR(100) NULL,
      rm_ls_id                     VARCHAR(100) NULL,
      rm_name                      VARCHAR(200) NULL,
      rm_option1                   VARCHAR(50)  NULL,
      rm_option2                   VARCHAR(50)  NULL,
      rm_org_id                    VARCHAR(100) NULL,
      rm_phone                     VARCHAR(100) NULL,
      rm_plug_space                VARCHAR(50)  NULL,
      rm_prorate                   VARCHAR(50)  NULL,
      rm_recovery_status           VARCHAR(50)  NULL,
      rm_reservable                VARCHAR(50)  NULL,
      rm_rm_cat                    VARCHAR(100) NULL,
      rm_rm_id                     VARCHAR(50)  NOT NULL,
      rm_rm_photo                  VARCHAR(100) NULL,
      rm_rm_std                    VARCHAR(100) NULL,
      rm_rm_type                   VARCHAR(100) NULL,
      rm_rm_use                    VARCHAR(100) NULL,
      rm_secure_space              VARCHAR(50)  NULL,
      rm_source_record_id          VARCHAR(100) NULL,
      rm_status                    VARCHAR(50)  NULL,
      rm_status_pobc               VARCHAR(50)  NULL,
      rm_survey_comments_rm        VARCHAR(500) NULL,
      rm_survey_photo              VARCHAR(100) NULL,
      rm_survey_redline_rm         VARCHAR(100) NULL,
      rm_tc_level                  VARCHAR(50)  NULL,
      rm_time_last_surveyed        VARCHAR(30)  NULL,
      rm_transfer_status           VARCHAR(50)  NULL,
      rm_udf_excludedland          VARCHAR(50)  NULL,
      rm_udf_landlordexcl          VARCHAR(50)  NULL,
      rm_udf_landlordincl          VARCHAR(50)  NULL,
      rm_udf_maintenancef          VARCHAR(50)  NULL,
      rm_udf_sensitivebui          VARCHAR(50)  NULL,
      rm_uuid                      VARCHAR(100) NULL,
      md5_hash                     CHAR(32)     NULL,
      edp_last_updated_timestamp   VARCHAR(100) NULL,
      source_system                VARCHAR(50)  NULL,
      source_account_name          VARCHAR(50)  NULL,
      edp_update_ts                VARCHAR(30)  NULL,
      row_hash                     CHAR(32)     NOT NULL,
      bronze_batch_id              BIGINT       NOT NULL,
      bronze_load_ts               DATETIME2(0) NOT NULL,
      CONSTRAINT PK_bronze_rm PRIMARY KEY CLUSTERED ({paste(PRIMARY_KEY, collapse = ', ')}, bronze_load_ts)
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
        status_col = "rm_status_pobc",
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
