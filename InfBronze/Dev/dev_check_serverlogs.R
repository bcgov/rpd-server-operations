# Load helper functions
source(here::here("utilities/utilities.R"))

# Load libraries
library(base64enc, quietly = TRUE, warn.conflicts = FALSE)
library(dplyr, quietly = TRUE, warn.conflicts = FALSE)
library(here, quietly = TRUE, warn.conflicts = FALSE)
library(httr2, quietly = TRUE, warn.conflicts = FALSE)
library(jsonlite, quietly = TRUE, warn.conflicts = FALSE)
library(lubridate, quietly = TRUE, warn.conflicts = FALSE)
library(purrr, quietly = TRUE, warn.conflicts = FALSE)
library(tibble, quietly = TRUE, warn.conflicts = FALSE)
library(tidyr, quietly = TRUE, warn.conflicts = FALSE)

library(odbc, quietly = TRUE, warn.conflicts = FALSE)
library(DBI, quietly = TRUE, warn.conflicts = FALSE)

# Setup necessary variables
ETL_STATUS <- "TEST"
SQL_SERVER <- if (ETL_STATUS == "PROD") {
  "dynamo.idir.bcgov\\CA_PRD"
} else {
  "windfarm.idir.bcgov\\CA_TST"
}
DB_NAME <- "BuildingIntelligence"

# Connect to SQL database
con <- dbConnect(
  odbc(),
  driver = "ODBC Driver 17 for SQL Server",
  # driver = "ODBC Driver 18 for SQL Server",
  server = SQL_SERVER,
  database = DB_NAME,
  Trusted_Connection = "Yes",
  # TrustServerCertificate = "Yes"
)


# Query SQL Datasets ####
query <- dbSendQuery(
  con,
  "SELECT * FROM ServerLogs.InfBronze ORDER BY load_ts DESC"
)
InfBronze_logs <- dbFetch(query, n = -1)
dbClearResult(query)

query <- dbSendQuery(con, "SELECT * FROM ServerLogs.Tombstones")
InfTombstones_logs <- dbFetch(query, n = -1)
dbClearResult(query)

# dbExecute(con, "DELETE FROM ServerLogs.Tombstones WHERE tombstone_id >= 351")

# dbExecute(con, "ALTER TABLE ServerLogs.InfBronze ADD [date] AS CAST(load_ts AS DATE);")
# dbExecute(con, "ALTER TABLE ServerLogs.InfBronze ADD source_script VARCHAR(200) NULL;")
# dbExecute(con, "ALTER TABLE ServerLogs.InfBronze DROP COLUMN source_script;")
# dbExecute(con, "ALTER TABLE ServerLogs.InfBronze ADD etl_status VARCHAR(50) NULL;")

query <- dbSendQuery(
  con,
  "SELECT * FROM InfBronze.pjm_dim_project"
)
check_logs <- dbFetch(query, n = -1)
dbClearResult(query)

test <- check_logs |>
  group_by(project_skey) |>
  mutate(count = n()) |>
  filter(count > 1)

EXCLUDED_FROM_HASH <- c(
  "project_skey",
  "source_record_hash",
  "source_system_code",
  "source_client_name",
  "edp_delete_f",
  "edp_update_by",
  "edp_update_ts",
  "edp_create_ts"
)

# Additional ETL metadata to exclude
EXCLUDED <- c(
  EXCLUDED_FROM_HASH,
  "row_hash",
  "bronze_batch_id",
  "bronze_load_ts"
)

comparison <- test_one |>
  select(-any_of(EXCLUDED)) |>
  mutate(across(everything(), as.character)) |>
  mutate(record = paste0("Record_", row_number())) |>
  pivot_longer(
    cols = -record,
    names_to = "column",
    values_to = "value"
  ) |>
  group_by(column) |>
  filter(n_distinct(value, na.rm = FALSE) > 1) |>
  ungroup() |>
  pivot_wider(
    names_from = record,
    values_from = value
  )

View(comparison)

query <- dbSendQuery(
  con,
  "SELECT * FROM InfBronze.archibus_cost_tran_recur"
)
check_logs <- dbFetch(query, n = -1)
dbClearResult(query)

test <- check_logs |>
  group_by(cost_tran_recur_cost_tran_recur_id_key) |>
  mutate(count = n()) |>
  filter(count > 1)

test_one <- check_logs |>
  filter(cost_tran_recur_cost_tran_recur_id_key == "88960")
