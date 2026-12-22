#' @title Archibus Floors
#'
#' @description
#' Loads the current floor inventory from InfBronze.archibus_fl into the Silver
#' layer. The script selects the latest version of each floor record, applies
#' business-friendly naming and data-type conversions, and publishes a
#' current-state floor dataset for reporting and analytical consumption.
#'
#' @database BuildingIntelligence
#' @schema InfSilver
#' @table ArchibusFloors
#'
#' @source InfBronze.archibus_fl
#'
#' @databaselocation Dynamo
#'
#' @load_type Full refresh from latest Bronze records
#' @grain One row per building-floor combination
#'
#' @filters Only the most recent Bronze record version is retained for each
#'   (fl_bl_id, fl_fl_id) key combination
#' @filters Records are excluded if no current version exists in Bronze
#'
#' @consumers InfGold.
#'
#' @column BuildingId Building identifier
#' @column FloorId Floor identifier within the building
#' @column FloorName Floor name or description
#' @column FloorStatus Floor lifecycle status
#' @column ExteriorWallArea Exterior wall area
#' @column ExteriorGrossArea Exterior gross floor area
#' @column InteriorGrossArea Interior gross floor area
#' @column AreaRentable Rentable floor area
#' @column AreaUsable Usable floor area
#' @column DateStart Floor activation/start date
#' @column DateEnd Floor retirement/end date
#' @column BronzeBatchId Source Bronze batch identifier
#' @column BronzeLoadTs Timestamp of the Bronze record version selected
#'
#' @notes
#' Data is sourced from InfBronze.archibus_fl.
#'
#' This table provides the current-state floor inventory for buildings managed
#' within the Archibus platform.
#'
#' Historical floor versions are retained in the Bronze layer. Only the most
#' recent version of each floor record is published to Silver.
#'
#' Numeric area fields are converted to DECIMAL values and date fields are
#' converted to SQL DATETIME types for downstream analytical use.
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
SCHEMA_NAME <- "InfSilver"
TABLE_NAME <- "ArchibusFloors"
SOURCE_SCHEMA <- "InfBronze"
SOURCE_TABLE <- "archibus_fl"
SOURCE_PRIMARY_KEY <- c("fl_bl_id", "fl_fl_id")
TARGET_PRIMARY_KEY <- c("BuildingId", "FloorId")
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
MIN_ROW_RATIO <- 0.9 # abort if the new load is under 90% of the current row count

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

# Query Datasets ####
if (is.null(etl_error)) {
  tryCatch(
    {
      pk_cols <- paste(SOURCE_PRIMARY_KEY, collapse = ", ")
      query <- dbSendQuery(
        con,
        glue::glue(
          "
  SELECT *
    FROM (
      SELECT
      {pk_cols},
      fl_name,
      fl_status_pobc,
      fl_area_ext_wall,
      fl_area_gross_ext,
      fl_area_gross_int,
      fl_area_rentable,
      fl_area_usable,
      fl_date_start_pobc,
      fl_date_end_pobc,
      bronze_batch_id,
      bronze_load_ts,
      ROW_NUMBER() OVER (
        PARTITION BY {pk_cols} ORDER BY bronze_load_ts DESC
      ) as rn
      FROM {SOURCE_SCHEMA}.{SOURCE_TABLE}
    ) ranked
  WHERE rn = 1
  "
        )
      )

      archibus_fl <- dbFetch(query, n = -1)
      dbClearResult(query)
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "query_db",
        condition = e
      )
      etl_error <<- e
    }
  )
}

if (is.null(etl_error)) {
  tryCatch(
    {
      data <- archibus_fl |>
        select(-c(rn)) |>
        # mutate(across(everything(), trimws)) |> # I haven't noticed any need to trim whitespace but maybe need at some point
        mutate(
          BuildingId = fl_bl_id,
          FloorId = fl_fl_id,
          FloorName = fl_name,
          FloorStatus = fl_status_pobc,
          ExteriorWallArea = as.double(fl_area_ext_wall),
          ExteriorGrossArea = as.double(fl_area_gross_ext),
          InteriorGrossArea = as.double(fl_area_gross_int),
          AreaRentable = as.double(fl_area_rentable),
          AreaUsable = as.double(fl_area_usable),
          DateStart = as.Date(fl_date_start_pobc),
          DateEnd = as.Date(fl_date_end_pobc),
          BronzeBatchId = as.numeric(bronze_batch_id),
          BronzeLoadTs = as.POSIXct(bronze_load_ts, tz = "UTC"),
          .keep = "unused"
        )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "data_wrangling",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# dbRemoveTable(con, TARGET_TABLE)
if (is.null(etl_error) && !dbExistsTable(con, TARGET_TABLE)) {
  sql <- glue::glue(
    "CREATE TABLE
    {SCHEMA_NAME}.{TABLE_NAME}
    (
      BuildingId               VARCHAR(50)   NOT NULL,
      FloorId                  VARCHAR(50)   NOT NULL,
      FloorName                VARCHAR(200)  NULL,
      FloorStatus              VARCHAR(50)   NULL,
      ExteriorWallArea         DECIMAL(18,2) NULL,
      ExteriorGrossArea        DECIMAL(18,2) NULL,
      InteriorGrossArea        DECIMAL(18,2) NULL,
      AreaRentable             DECIMAL(18,2) NULL,
      AreaUsable               DECIMAL(18,2) NULL,
      DateStart                DATETIME2     NULL,
      DateEnd                  DATETIME2     NULL,
      BronzeBatchId            BIGINT        NOT NULL,
      BronzeLoadTs             DATETIME2(0)  NOT NULL,
      CONSTRAINT PK_silver_floor PRIMARY KEY ({paste(TARGET_PRIMARY_KEY, collapse = ', ')})
    );"
  )
  dbExecute(con, sql)
}

# Database Transaction ####
# Control database transaction to ensure all steps done together or not at all
if (is.null(etl_error)) {
  transaction_started <- FALSE

  tryCatch(
    {
      dbBegin(con)
      transaction_started <- TRUE

      prior_n <- dbGetQuery(
        con,
        glue::glue("SELECT COUNT(*) AS n FROM {SCHEMA_NAME}.{TABLE_NAME}")
      )$n

      # Guard 1: nothing came back from bronze
      if (nrow(data) == 0) {
        stop(
          "Bronze query returned 0 rows; aborting to protect the silver table."
        )
      }

      # Guard 2: suspiciously small load compared to what's there now
      # (skipped on the first run, when the table is empty)
      if (prior_n > 0 && nrow(data) < prior_n * MIN_ROW_RATIO) {
        stop(sprintf(
          "Partial load suspected: %d rows to load vs %d currently in silver (threshold %.0f%%).",
          nrow(data),
          prior_n,
          MIN_ROW_RATIO * 100
        ))
      }

      dbExecute(con, glue::glue("DELETE FROM {SCHEMA_NAME}.{TABLE_NAME}"))
      dbAppendTable(con, TARGET_TABLE, data)

      # Guard 3: confirm everything actually landed before committing
      new_n <- dbGetQuery(
        con,
        glue::glue("SELECT COUNT(*) AS n FROM {SCHEMA_NAME}.{TABLE_NAME}")
      )$n
      if (new_n != nrow(data)) {
        stop(sprintf(
          "Row count mismatch after insert: expected %d, found %d.",
          nrow(data),
          new_n
        ))
      }
      audit_row <<- tibble(
        load_ts = as.POSIXct(task_start, tz = "UTC"),
        batch_id = as.numeric(format(task_start, "%Y%m%d%H%M%S", tz = "UTC")),
        source_system = API_NAME,
        source_table = SOURCE_TABLE,
        output_table = TABLE_NAME,
        data_rows = nrow(data),
        etl_status = ETL_STATUS
      )

      # Complete the transaction
      dbCommit(con)
      transaction_started <- FALSE
      cat(
        "ETL complete — Audit Row Created:",
        audit_row$data_rows,
        " rows of data.",
        "\n"
      )
    },
    error = function(e) {
      etl_error <<- e

      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "database_transaction",
        condition = e
      )

      if (transaction_started) {
        tryCatch(
          dbRollback(con),
          error = function(rollback_error) {
            log_etl_error(
              api_name = API_NAME,
              script_name = SCRIPT_NAME,
              table_name = TABLE_NAME,
              step = "database_rollback",
              condition = rollback_error
            )
          }
        )
      }
    }
  )
}

task_end <- Sys.time()
task_duration <- interval(task_start, task_end) / dseconds()

audit_row <- audit_row |>
  mutate(Duration = round(task_duration, digits = 2))

DBI::dbAppendTable(con, AUDIT_TABLE, audit_row)

if (is.null(etl_error)) {
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = task_duration,
    status = "SUCCESS",
    n_inserted = nrow(data),
    n_updated = NA,
    n_deleted = NA,
    message = "ETL completed successfully"
  )
} else {
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    status = "FAILURE",
    message = substr(etl_error$message, 1, 500)
  )
  stop(etl_error)
}

if (exists("con", inherits = FALSE) && DBI::dbIsValid(con)) {
  DBI::dbDisconnect(con)
}
