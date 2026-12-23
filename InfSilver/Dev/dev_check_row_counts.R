ETL_STATUS <- "PROD"
SQL_SERVER <- if (ETL_STATUS == "PROD") {
  "dynamo.idir.bcgov\\CA_PRD"
} else {
  "windfarm.idir.bcgov\\CA_TST"
}
DB_NAME <- "BuildingIntelligence"
SCHEMA_NAME <- "InfSilver"

# Connect to SQL database
con <- dbConnect(
  odbc(),
  driver = "ODBC Driver 17 for SQL Server",
  server = SQL_SERVER,
  database = DB_NAME,
  Trusted_Connection = "Yes"
)

BronzeRowCounts <- dbGetQuery(
  con,
  "
  SELECT
      s.name AS SchemaName,
      t.name AS TableName,
      SUM(p.rows) AS [RowCount]
  FROM sys.tables t
  INNER JOIN sys.schemas s
      ON t.schema_id = s.schema_id
  INNER JOIN sys.partitions p
      ON t.object_id = p.object_id
  WHERE
      s.name = 'InfBronze'
      AND p.index_id IN (0, 1)
  GROUP BY
      s.name,
      t.name
  ORDER BY
      [RowCount] DESC;
  "
)

SilverRowCounts <- dbGetQuery(
  con,
  "
  SELECT
      s.name AS SchemaName,
      t.name AS TableName,
      SUM(p.rows) AS [RowCount]
  FROM sys.tables t
  INNER JOIN sys.schemas s
      ON t.schema_id = s.schema_id
  INNER JOIN sys.partitions p
      ON t.object_id = p.object_id
  WHERE
      s.name = 'InfSilver'
      AND p.index_id IN (0, 1)
  GROUP BY
      s.name,
      t.name
  ORDER BY
      [RowCount] DESC;
  "
)

print(BronzeRowCounts, row.names = FALSE)
print(SilverRowCounts, row.names = FALSE)


# Review PjmDimProjectActivity for SQL server optimization

# Retrieve existing Silver records
silver_existing <- DBI::dbReadTable(con, TARGET_TABLE)

# Identify the business key
key <- "ProjectActivitySkey"

# Columns to compare
compare_cols <- setdiff(names(data), key)

# New records
silver_new <- data |>
  dplyr::anti_join(
    silver_existing,
    by = key
  )

# Deleted records
silver_deleted <- silver_existing |>
  dplyr::anti_join(
    data,
    by = key
  )

# Existing records
silver_matched <- data |>
  dplyr::inner_join(
    silver_existing,
    by = key,
    suffix = c("_New", "_Old")
  )

# Compare all non-key columns, treating matching NAs as equal
changed_rows <- rep(FALSE, nrow(silver_matched))

for (col in compare_cols) {
  new_value <- silver_matched[[paste0(col, "_New")]]
  old_value <- silver_matched[[paste0(col, "_Old")]]

  different <- !((is.na(new_value) & is.na(old_value)) |
    (!is.na(new_value) & !is.na(old_value) & new_value == old_value))

  changed_rows <- changed_rows | different
}

# Summarize
SilverChangeSummary <- tibble::tibble(
  ExistingRows = nrow(silver_existing),
  IncomingRows = nrow(data),
  Inserts = nrow(silver_new),
  Updates = sum(changed_rows),
  Deletes = nrow(silver_deleted),
  Unchanged = sum(!changed_rows)
)

print(SilverChangeSummary)
