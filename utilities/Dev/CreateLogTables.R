library(DBI)
library(odbc)
library(dplyr)

ETL_STATUS <- "PROD"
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
  server = SQL_SERVER,
  database = DB_NAME,
  Trusted_Connection = "Yes"
)


# ServerLogs.InfBronze ####
SCHEMA_NAME = "ServerLogs"
TABLE_NAME = "InfBronze"
TARGET_TABLE <- DBI::Id(schema = SCHEMA_NAME, table = TABLE_NAME)
# dbRemoveTable(con, TARGET_TABLE)
if (!dbExistsTable(con, TARGET_TABLE)) {
  sql <- glue::glue(
    "CREATE TABLE
    {SCHEMA_NAME}.{TABLE_NAME}
    (
      [Date]             AS CAST(load_ts AS DATE) PERSISTED,
      load_ts            DATETIME2(3)  NOT NULL,
      batch_id           BIGINT        NOT NULL,
      source_system      VARCHAR(200)  NOT NULL,
      source_table       VARCHAR(200)  NOT NULL,
      New                INT           NOT NULL,
      Changed            INT           NOT NULL,
      Unchanged          INT           NOT NULL,
      Missing            INT           NOT NULL,
      Duration           DECIMAL(10,2) NOT NULL,
      etl_status         VARCHAR(10)   NOT NULL
    );"
  )
  dbExecute(con, sql)
}

# ServerLogs.Tombstones ####
SCHEMA_NAME = "ServerLogs"
TABLE_NAME = "Tombstones"
TARGET_TABLE <- DBI::Id(schema = SCHEMA_NAME, table = TABLE_NAME)
# dbRemoveTable(con, TARGET_TABLE)
if (!dbExistsTable(con, TARGET_TABLE)) {
  sql <- glue::glue(
    "CREATE TABLE
    {SCHEMA_NAME}.{TABLE_NAME}
    (
      tombstone_id                  BIGINT IDENTITY(1,1) PRIMARY KEY,
      source_key                    VARCHAR(900) NOT NULL,
      source_key_values             VARCHAR(900) NOT NULL,
      source_system                 VARCHAR(900) NOT NULL,
      source_table                  VARCHAR(900) NOT NULL,
      last_status                   VARCHAR(50)  NULL,
      load_ts                       DATETIME2(3) NOT NULL,
      batch_id                      BIGINT       NOT NULL
    );"
  )
  dbExecute(con, sql)
}

# ServerLogs.InfSilver ####
SCHEMA_NAME = "ServerLogs"
TABLE_NAME = "InfSilver"
TARGET_TABLE <- DBI::Id(schema = SCHEMA_NAME, table = TABLE_NAME)
# dbRemoveTable(con, TARGET_TABLE)
if (!dbExistsTable(con, TARGET_TABLE)) {
  sql <- glue::glue(
    "CREATE TABLE
    {SCHEMA_NAME}.{TABLE_NAME}
    (
      [Date]             AS CAST(load_ts AS DATE) PERSISTED,
      load_ts            DATETIME2(3)  NOT NULL,
      batch_id           BIGINT        NOT NULL,
      source_system      VARCHAR(200)  NOT NULL,
      source_table       VARCHAR(200)  NOT NULL,
      output_table       VARCHAR(200)  NOT NULL,
      data_rows          INT           NOT NULL,
      duration           DECIMAL(10,2) NOT NULL,
      etl_status         VARCHAR(10)   NOT NULL
    );"
  )
  dbExecute(con, sql)
}
