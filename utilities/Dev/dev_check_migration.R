library(dplyr)
library(DBI)

GetTableCounts <- function(connection) {
  dbGetQuery(
    connection,
    "
    SELECT
        s.name AS SchemaName,
        t.name AS TableName,
        SUM(p.row_count) AS [RowCount]
    FROM sys.tables t
    JOIN sys.schemas s
        ON t.schema_id = s.schema_id
    JOIN sys.dm_db_partition_stats p
        ON t.object_id = p.object_id
    WHERE
        p.index_id IN (0, 1)
        AND s.name IN ('InfBronze')
    GROUP BY
        s.name,
        t.name
    "
  )
}

WindfarmCounts <- GetTableCounts(windfarm) |>
  rename(WindfarmRows = RowCount)

DynamoCounts <- GetTableCounts(con) |>
  rename(DynamoRows = RowCount)

MigrationComparison <- WindfarmCounts |>
  full_join(
    DynamoCounts,
    by = c("SchemaName", "TableName")
  ) |>
  mutate(
    WindfarmRows = coalesce(as.numeric(WindfarmRows), 0),
    DynamoRows = coalesce(as.numeric(DynamoRows), 0),
    Difference = WindfarmRows - DynamoRows
  ) |>
  arrange(desc(Difference))

MigrationComparison |>
  filter(Difference != 0)
