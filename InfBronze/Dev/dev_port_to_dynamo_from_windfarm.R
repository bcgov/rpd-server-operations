# use actual scripts to populate variables and libraries

windfarm <- dbConnect(
  odbc(),
  driver = "ODBC Driver 17 for SQL Server",
  server = "windfarm.idir.bcgov\\CA_TST",
  database = "BuildingIntelligence",
  Trusted_Connection = "Yes"
)

query <- dbSendQuery(
  windfarm,
  glue::glue("SELECT * FROM {SCHEMA_NAME}.{TABLE_NAME}")
)
WindfarmData <- dbFetch(query, n = -1)
dbClearResult(query)

dbAppendTable(con, Id(SCHEMA_NAME, TABLE_NAME), WindfarmData)
