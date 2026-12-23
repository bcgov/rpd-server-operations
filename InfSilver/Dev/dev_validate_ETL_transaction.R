library(DBI)
library(dplyr)
library(glue)

# Create isolated test tables
dbExecute(
  con,
  "
  CREATE TABLE #SyncTarget (
    ProjectActivitySkey VARCHAR(20) NOT NULL PRIMARY KEY,
    Code VARCHAR(20) NULL,
    ActivityDescription VARCHAR(200) NULL
  )
"
)

dbExecute(
  con,
  "
  CREATE TABLE #SyncSource (
    ProjectActivitySkey VARCHAR(20) NOT NULL PRIMARY KEY,
    Code VARCHAR(20) NULL,
    ActivityDescription VARCHAR(200) NULL
  )
"
)

# Existing Silver-like records
dbExecute(
  con,
  "
  INSERT INTO #SyncTarget
    (ProjectActivitySkey, Code, ActivityDescription)
  VALUES
    ('1001', 'A', 'Unchanged activity'),
    ('1002', 'B', 'Original description'),
    ('1003', 'C', 'To be deleted'),
    ('1004', 'D', NULL),
    ('1005', 'E', 'Another unchanged activity')
"
)

# Incoming Bronze-like records
dbExecute(
  con,
  "
  INSERT INTO #SyncSource
    (ProjectActivitySkey, Code, ActivityDescription)
  VALUES
    ('1001', 'A', 'Unchanged activity'),
    ('1002', 'B', 'Updated description'),
    ('1004', 'D', 'Previously null description'),
    ('1005', 'E', 'Another unchanged activity'),
    ('1006', 'F', 'New activity')
"
)


dbBegin(con)

tryCatch(
  {
    updated_n <- dbExecute(
      con,
      "
      UPDATE target
      SET
        target.Code = source.Code,
        target.ActivityDescription = source.ActivityDescription
      FROM #SyncTarget AS target
      INNER JOIN #SyncSource AS source
        ON target.ProjectActivitySkey = source.ProjectActivitySkey
      WHERE EXISTS (
        SELECT source.Code, source.ActivityDescription
        EXCEPT
        SELECT target.Code, target.ActivityDescription
      )
    "
    )

    inserted_n <- dbExecute(
      con,
      "
      INSERT INTO #SyncTarget (
        ProjectActivitySkey,
        Code,
        ActivityDescription
      )
      SELECT
        source.ProjectActivitySkey,
        source.Code,
        source.ActivityDescription
      FROM #SyncSource AS source
      WHERE NOT EXISTS (
        SELECT 1
        FROM #SyncTarget AS target
        WHERE target.ProjectActivitySkey = source.ProjectActivitySkey
      )
    "
    )

    deleted_n <- dbExecute(
      con,
      "
      DELETE target
      FROM #SyncTarget AS target
      WHERE NOT EXISTS (
        SELECT 1
        FROM #SyncSource AS source
        WHERE source.ProjectActivitySkey = target.ProjectActivitySkey
      )
    "
    )

    stopifnot(
      updated_n == 2,
      inserted_n == 1,
      deleted_n == 1
    )

    # Verify that the resulting rows exactly match the source
    differences <- dbGetQuery(
      con,
      "
      SELECT COUNT(*) AS n
      FROM (
        SELECT * FROM #SyncTarget
        EXCEPT
        SELECT * FROM #SyncSource
      ) AS differences
    "
    )$n

    reverse_differences <- dbGetQuery(
      con,
      "
      SELECT COUNT(*) AS n
      FROM (
        SELECT * FROM #SyncSource
        EXCEPT
        SELECT * FROM #SyncTarget
      ) AS differences
    "
    )$n

    stopifnot(
      differences == 0,
      reverse_differences == 0
    )

    dbCommit(con)

    cat(
      "Synchronization validated:",
      inserted_n,
      "inserted,",
      updated_n,
      "updated,",
      deleted_n,
      "deleted.\n"
    )
  },
  error = function(e) {
    try(dbRollback(con), silent = TRUE)
    stop(e)
  }
)

# Capture the current state
before_rollback <- dbGetQuery(
  con,
  "SELECT * FROM #SyncTarget ORDER BY ProjectActivitySkey"
)

dbBegin(con)

tryCatch(
  {
    # Deliberately modify the test data
    dbExecute(
      con,
      "
      UPDATE #SyncTarget
      SET ActivityDescription = 'ROLLBACK TEST'
      WHERE ProjectActivitySkey = '1001'
    "
    )

    dbExecute(
      con,
      "
      DELETE FROM #SyncTarget
      WHERE ProjectActivitySkey = '1002'
    "
    )

    # Simulate an ETL failure
    stop("Simulated synchronization failure")
  },
  error = function(e) {
    dbRollback(con)
    cat("Expected error caught:", conditionMessage(e), "\n")
  }
)

# Confirm rollback restored the original state
after_rollback <- dbGetQuery(
  con,
  "SELECT * FROM #SyncTarget ORDER BY ProjectActivitySkey"
)

stopifnot(
  identical(before_rollback, after_rollback)
)

cat("Rollback validated: original records preserved.\n")
