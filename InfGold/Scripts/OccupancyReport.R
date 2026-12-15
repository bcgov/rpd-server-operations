# For server logging
# Begin timer
task_start <- Sys.time()
etl_error <- NULL

# Setup necessary variables
if (is.null(etl_error)) {
  tryCatch(
    {
      ETL_STATUS <- "TEST"
      SQL_SERVER <- if (ETL_STATUS == "PROD") {
        "dynamo.idir.bcgov\\CA_PRD"
      } else {
        "windfarm.idir.bcgov\\CA_TST"
      }
      DB_NAME <- "BuildingIntelligence"
      SCHEMA_NAME <- "InfGold"
      TABLE_NAME <- "OccupancyReport"
      TEMP_TABLE <- paste0("#", TABLE_NAME, "Temp")
      TARGET_TABLE <- DBI::Id(schema = SCHEMA_NAME, table = TABLE_NAME)
      SCRIPT_NAME <- "OccupancyReport"
      API_NAME <- "None"
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "setup_variables",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# Connect to SQL database
if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "Database_Connection",
    status = "START"
  )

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

if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "Database_Connection",
    status = "COMPLETE"
  )
}

# Query SQL Datasets ####
if (is.null(etl_error)) {
  tryCatch(
    {
      log_etl_process(
        script_name = SCRIPT_NAME,
        step = "Query_Datasets",
        status = "START"
      )

      query <- dbSendQuery(
        con,
        "SELECT BuildingId, FloorId, RoomId, RoomArea, LeaseId, DivisionId, DepartmentId, RoomCategory, RoomStatus, PoBCStatus
                     FROM InfSilver.ArchibusRoomPct WHERE RoomStatus IN ('Active', 'VBR') AND PoBCStatus = 'Active'"
      )
      RoomAllocatedData <- dbFetch(query, n = -1)
      dbClearResult(query)

      query <- dbSendQuery(
        con,
        "SELECT DivisionName, DivisionId FROM InfSilver.ArchibusDivision WHERE DivisionStatus = 'A'"
      )
      DivisionData <- dbFetch(query, n = -1)
      dbClearResult(query)

      query <- dbSendQuery(
        con,
        "SELECT DepartmentName, DepartmentId, DivisionId FROM InfSilver.ArchibusDepartment"
      ) # Should this have DepartmentStatus = 'A'? Only other option is 'I'
      DepartmentData <- dbFetch(query, n = -1)
      dbClearResult(query)
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "query_datasets",
        condition = e
      )
      etl_error <<- e
    }
  )
}

if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "Query_Datasets",
    status = "COMPLETE"
  )
}

# Data Wrangling ####
if (is.null(etl_error)) {
  tryCatch(
    {
      Data <- RoomAllocatedData |>
        left_join(DivisionData, by = join_by(DivisionId)) |>
        left_join(DepartmentData, by = join_by(DivisionId, DepartmentId)) |>
        select(
          -c(
            DivisionId,
            DepartmentId,
            PoBCStatus
          )
        ) |>
        relocate(
          DivisionName,
          DepartmentName,
          .before = LeaseId
        ) |>
        mutate(RefreshDate = Sys.time(), .before = everything())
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

# Setup Table Definitions ####
# dbRemoveTable(con, Id(schema = SCHEMA_NAME, table = TABLE_NAME))
col_defs <- "
  RefreshDate          DATETIME2(3)    NOT NULL,
  BuildingId           NVARCHAR(15)    NOT NULL,
  FloorId              NVARCHAR(15)    NOT NULL,
  RoomId               NVARCHAR(15)    NOT NULL,
  RoomArea             DECIMAL(18,2)   NULL,
  DivisionName         NVARCHAR(150)   NULL,
  DepartmentName       NVARCHAR(150)   NULL,
  LeaseId              NVARCHAR(35)    NULL,
  RoomCategory         NVARCHAR(25)    NULL,
  RoomStatus           NVARCHAR(25)    NULL
"

if (is.null(etl_error) && !dbExistsTable(con, TARGET_TABLE)) {
  dbExecute(
    con,
    paste0("CREATE TABLE ", SCHEMA_NAME, ".", TABLE_NAME, " (", col_defs, ");")
  )
}

if (is.null(etl_error)) {
  insert_cols <- paste(names(Data), collapse = ", ")
}

# Database Transaction ####
# Control database transaction to ensure all steps done together or not at all
if (is.null(etl_error)) {
  transaction_started <- FALSE

  tryCatch(
    {
      log_etl_process(
        script_name = SCRIPT_NAME,
        step = "Database_Transaction",
        status = "START"
      )

      dbBegin(con)
      transaction_started <- TRUE

      if (dbExistsTable(con, TEMP_TABLE)) {
        dbRemoveTable(con, TEMP_TABLE)
      }

      # Create temp table to hold new data
      dbExecute(
        con,
        paste0(
          "
    CREATE TABLE  ",
          SCHEMA_NAME,
          ".",
          TEMP_TABLE,
          " (",
          col_defs,
          ");"
        )
      )

      dbWriteTable(
        con,
        name = TEMP_TABLE,
        value = Data,
        append = TRUE,
        overwrite = FALSE
      )

      dbExecute(
        con,
        paste0(
          "DELETE FROM ",
          SCHEMA_NAME,
          ".",
          TABLE_NAME,
          ";"
        )
      )

      n_inserted <- dbExecute(
        con,
        paste0(
          "INSERT INTO ",
          SCHEMA_NAME,
          ".",
          TABLE_NAME,
          "(",
          insert_cols,
          ")
       SELECT * FROM ",
          TEMP_TABLE,
          ";"
        )
      )

      # Complete the transaction
      dbCommit(con)
      transaction_started <- FALSE

      log_etl_process(
        script_name = SCRIPT_NAME,
        step = "Database_Transaction",
        status = "COMPLETE"
      )

      n_inserted <<- n_inserted
      cat("ETL complete — inserted:", n_inserted, "\n")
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
        log_etl_process(
          script_name = SCRIPT_NAME,
          step = "Database_Rollback",
          status = "START"
        )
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

if (exists("con", inherits = FALSE) && DBI::dbIsValid(con)) {
  DBI::dbDisconnect(con)
}

if (is.null(etl_error)) {
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = task_duration,
    status = "SUCCESS",
    n_inserted = n_inserted,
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
