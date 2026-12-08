# Setup necessary variables
ETL_STATUS <- "DEV"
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
query <- dbSendQuery(con, "SELECT * FROM ServerLogs.InfSilver")
InfSilver_logs <- dbFetch(query, n = -1)
dbClearResult(query)

query <- dbSendQuery(con, "SELECT * FROM ServerLogs.Tombstones")
InfTombstones_logs <- dbFetch(query, n = -1)
dbClearResult(query)

# dbExecute(con, "ALTER TABLE ServerLogs.InfSilver ADD [date] AS CAST(load_ts AS DATE);")
# dbExecute(con, "ALTER TABLE ServerLogs.InfSilver ADD etl_status VARCHAR(50) NULL;")
