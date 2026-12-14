# Load helper functions
source(here::here("utilities/utilities.R"))

library(dplyr)
library(openxlsx2)
library(DBI)
library(odbc)

# Check timezone
warned <- FALSE
msg <- NA_character_
lt <- withCallingHandlers(
  as.POSIXlt(Sys.time()),
  warning = function(w) {
    warned <<- TRUE
    msg <<- conditionMessage(w)
    invokeRestart("muffleWarning")
  }
)

if (warned) {
  Sys.setenv(TZ = "Etc/GMT+7")
  log_etl_warning(
    api_name = "CBRE",
    script_name = "INF-BRONZE-ORCHESTRATOR",
    table_name = "NA",
    step = "Timezone Check",
    message = msg
  )
}

# Connect to SQL database
con <- dbConnect(
  odbc(),
  driver = "ODBC Driver 17 for SQL Server",
  server = "windfarm.idir.bcgov\\CA_TST",
  database = "BuildingIntelligence",
  Trusted_Connection = "Yes"
)

task_start <- Sys.time()

FileDate <- "2026-05-31"

input <- openxlsx2::read_xlsx(
  here::here(
    "input/CapitalAdditions",
    paste0(FileDate, " FS Capital Forecast.xlsx")
  ),
  sheet = "DATA",
  start_row = 9,
  col_names = TRUE
)

data <- input |>
  select(
    ProjectNumber = `K#`,
    CapitalAdditions = as.double(contains("Capital Additions To Date"))
  ) |>
  mutate(
    Date = as.Date(FileDate),
    .before = everything()
  ) |>
  filter(startsWith(ProjectNumber, "K"))

# dbRemoveTable(con, Id(schema = "InfBronze", table = "CapitalAdditions"))
if (!dbExistsTable(con, Id(schema = "InfBronze", table = "CapitalAdditions"))) {
  sql <- paste0(
    "CREATE TABLE ",
    "InfBronze",
    ".",
    "CapitalAdditions",
    " (
        Date                    DATE          NOT NULL,
        ProjectNumber           VARCHAR(50)   NOT NULL,
        CapitalAdditions        DECIMAL(18,2) NULL
      );"
  )
  dbExecute(con, sql)
}

etl_error <- NULL

# Control database transaction to ensure all steps done together or not at all
dbBegin(con)

# Begin error handling and rollback of transaction on failure
tryCatch(
  {
    if (dbExistsTable(con, paste0("#", "CapitalAdditions", "Temp"))) {
      dbRemoveTable(con, paste0("#", "CapitalAdditions", "Temp"))
    }

    dbExecute(
      con,
      paste0(
        "CREATE TABLE ",
        "#",
        "CapitalAdditions",
        "Temp",
        " (
         Date                    DATE          NOT NULL,
         ProjectNumber           VARCHAR(50)   NOT NULL,
         CapitalAdditions        DECIMAL(18,2) NULL
      );"
      )
    )

    dbWriteTable(
      con,
      name = paste0("#", "CapitalAdditions", "Temp"),
      value = data,
      append = TRUE,
      overwrite = FALSE
    )

    # -- Guard: catch duplicate keys in source data before touching target --
    dup_count <- dbGetQuery(
      con,
      paste0(
        "SELECT COUNT(*) AS n
         FROM (
           SELECT ProjectNumber
           FROM ",
        "#",
        "CapitalAdditions",
        "Temp",
        "
           GROUP BY ProjectNumber
           HAVING COUNT(*) > 1
         ) dupes;"
      )
    )$n

    if (dup_count > 0) {
      stop(paste0(
        "Duplicate ProjectNumber values detected in source data (",
        dup_count,
        " keys affected). Rolling back."
      ))
    }

    # -- Update matched rows --
    n_updated <- dbExecute(
      con,
      paste0(
        "UPDATE tgt
         SET
           tgt.Date              = src.Date,
           tgt.ProjectNumber     = src.ProjectNumber,
           tgt.CapitalAdditions  = src.CapitalAdditions
         FROM ",
        "InfBronze",
        ".",
        "CapitalAdditions",
        " tgt
         INNER JOIN ",
        "#",
        "CapitalAdditions",
        "Temp",
        " src
           ON tgt.Date = src.Date
           AND tgt.ProjectNumber = src.ProjectNumber;"
      )
    )

    n_inserted <- dbExecute(
      con,
      paste0(
        "
      INSERT INTO ",
        "InfBronze",
        ".",
        "CapitalAdditions",
        " (
        Date,
        ProjectNumber,
        CapitalAdditions
      )
      SELECT
        src.Date,
        src.ProjectNumber,
        src.CapitalAdditions
      FROM ",
        "#",
        "CapitalAdditions",
        "Temp",
        " src
      LEFT JOIN ",
        "InfBronze",
        ".",
        "CapitalAdditions",
        " tgt
        ON  tgt.Date          = src.Date
        AND tgt.ProjectNumber = src.ProjectNumber
      WHERE tgt.Date IS NULL
        AND tgt.ProjectNumber IS NULL;
      "
      )
    )

    dbCommit(con)

    # Hoist counts to outer scope for logging
    n_updated <<- n_updated
    n_inserted <<- n_inserted

    cat("ETL complete — updated:", n_updated, "| inserted:", n_inserted, "\n")
  },
  error = function(e) {
    dbRollback(con)
    etl_error <<- e
  }
)

task_end <- Sys.time()
task_duration <- lubridate::interval(task_start, task_end) /
  lubridate::dseconds()

if (is.null(etl_error)) {
  log_daily_etl_run(
    api_name = "None",
    script_name = "CapitalAdditions",
    table_name = "InfBronze.CapitalAdditions",
    duration = task_duration,
    status = "SUCCESS",
    n_inserted = n_inserted,
    n_updated = n_updated,
    n_deleted = NA,
    message = "ETL completed successfully"
  )
} else {
  log_daily_etl_run(
    api_name = "None",
    script_name = "CapitalAdditions",
    table_name = "InfBronze.CapitalAdditions",
    status = "FAILURE",
    message = substr(etl_error$message, 1, 500)
  )
  stop(etl_error)
}
