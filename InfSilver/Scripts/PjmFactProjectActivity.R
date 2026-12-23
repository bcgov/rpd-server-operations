#' @title PJM Project Activity
#'
#' @description
#' Loads the current project activity fact dataset from
#' InfBronze.pjm_fact_project_activity into the Silver layer. The script
#' selects the latest version of each project activity record, applies
#' business-friendly naming and data-type conversions, and publishes a
#' current-state project financial activity dataset for reporting and
#' analytical consumption.
#'
#' @database BuildingIntelligence
#' @schema InfSilver
#' @table PjmFactProjectActivity
#'
#' @source InfBronze.pjm_fact_project_activity
#'
#' @databaselocation Dynamo
#'
#' @load_type Full refresh from latest Bronze records
#' @grain One row per project activity
#'
#' @filters Only the most recent Bronze record version is retained for each
#'   project activity identifier
#' @filters Records are excluded if no current version exists in Bronze
#'
#' @consumers InfGold.ActivityCodeReport
#'
#' @column ProjectActivitySkey Project activity surrogate key
#' @column ProjectSkey Associated project surrogate key
#' @column RecordType Project activity record classification
#' @column BalanceToComplete Remaining balance required to complete work
#' @column AwardedAmount Awarded contract amount
#' @column Paid Amount paid
#' @column Retained Amount retained
#' @column Invoiced Amount invoiced
#' @column PayablesRemaining Remaining unpaid commitments
#' @column CostProjectedChanges Projected change costs
#' @column CostPendingChanges Pending change costs
#' @column CostPendingCommitments Pending commitment costs
#' @column CostApproved Approved costs
#' @column CostApprovedChanges Approved change costs
#' @column CostOriginal Original project cost
#' @column CostEstimated Current estimated cost
#' @column BudgetApprovedChanges Approved budget changes
#' @column BudgetApprovedAdjustment Approved budget adjustments
#' @column BudgetApproved Approved budget amount
#' @column BudgetEstimated Estimated budget amount
#' @column BudgetContractApproved Approved contract budget amount
#' @column PaidAmount Total paid amount
#' @column RetainedAmount Total retained amount
#' @column InvoicedAmount Total invoiced amount
#' @column FinalCostAnticipated Anticipated final project cost
#' @column BronzeBatchId Source Bronze batch identifier
#' @column BronzeLoadTs Timestamp of the Bronze record version selected
#'
#' @notes
#' Data is sourced from InfBronze.pjm_fact_project_activity.
#'
#' This table represents the current-state project activity and financial
#' metrics associated with project management activities.
#'
#' Technical source-system attribute names are transformed into
#' business-oriented field names and financial measures are converted to
#' analytical numeric data types.
#'
#' Historical project activity versions are retained in the Bronze layer.
#' Only the most recent version of each project activity record is published
#' to Silver.
#'
#' The dataset contains project budget, commitment, invoicing, payment, and
#' cost-tracking measures used by downstream project reporting and analysis.
#'
#' @owner David Rattray
#' @last_reviewed 2026-12-04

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
TABLE_NAME <- "PjmFactProjectActivity"
SOURCE_SCHEMA <- "InfBronze"
SOURCE_TABLE <- "pjm_fact_project_activity"
SOURCE_PRIMARY_KEY <- c("project_activity_skey")
TARGET_PRIMARY_KEY <- c("ProjectActivitySkey")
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
      record_type,
      balance_to_complete,
      awarded_amount,
      paid,
      retained,
      invoiced,
      payables_remaining_total_value,
      cost_projected_changes_total_value,
      cost_pending_changes_total_value,
      cost_pending_commitments_total_value,
      cost_approved_total_value,
      cost_approved_changes_total_value,
      cost_original_total_value,
      cost_estimated_total_value,
      budget_approved_changes_total_value,
      budget_approved_adjustment_total_value,
      budget_approved_total_value,
      budget_estimated_total_value,
      project_skey,
      budget_contract_approved_total_value,
      paid_amount,
      retained_amount,
      invoiced_amount,
      budget_adjustments_total_value,
      anticipated_final_cost,
      row_hash,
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
      bronze_data <- dbFetch(query, n = -1)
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
      data <- bronze_data |>
        select(-c(rn)) |>
        # mutate(across(everything(), trimws)) |> # I haven't noticed any need to trim whitespace but maybe need at some point
        mutate(
          ProjectActivitySkey = as.character(project_activity_skey),
          ProjectSkey = as.character(project_skey),
          RecordType = record_type,
          BalanceToComplete = as.double(balance_to_complete),
          AwardedAmount = as.double(awarded_amount),
          Paid = as.double(paid),
          Retained = as.double(retained),
          Invoiced = as.double(invoiced),
          PayablesRemaining = as.double(payables_remaining_total_value),
          CostProjectedChanges = as.double(cost_projected_changes_total_value),
          CostPendingChanges = as.double(cost_pending_changes_total_value),
          CostPendingCommitments = as.double(
            cost_pending_commitments_total_value
          ),
          CostApproved = as.double(cost_approved_total_value),
          CostApprovedChanges = as.double(cost_approved_changes_total_value),
          CostOriginal = as.double(cost_original_total_value),
          CostEstimated = as.double(cost_estimated_total_value),
          BudgetApprovedChanges = as.double(
            budget_approved_changes_total_value
          ),
          BudgetApprovedAdjustment = as.double(
            budget_approved_adjustment_total_value
          ),
          BudgetApproved = as.double(budget_approved_total_value),
          BudgetEstimated = as.double(budget_estimated_total_value),
          BudgetContractApproved = as.double(
            budget_contract_approved_total_value
          ),
          FinalCostAnticipated = as.double(anticipated_final_cost),
          BronzeBatchId = as.numeric(bronze_batch_id),
          BronzeLoadTs = as.POSIXct(bronze_load_ts, tz = "UTC"),
          .keep = "none",
          .before = everything()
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
      ProjectActivitySkey        VARCHAR(10)    NOT NULL,
      ProjectSkey                VARCHAR(10)    NOT NULL,
      RecordType                 VARCHAR(10)    NULL,
      BalanceToComplete          DECIMAL(19,2)  NULL,
      AwardedAmount              DECIMAL(19,2)  NULL,
      Paid                       DECIMAL(19,2)  NULL,
      Retained                   DECIMAL(19,2)  NULL,
      Invoiced                   DECIMAL(19,2)  NULL,
      PayablesRemaining          DECIMAL(19,2)  NULL,
      CostProjectedChanges       DECIMAL(19,2)  NULL,
      CostPendingChanges         DECIMAL(19,2)  NULL,
      CostPendingCommitments     DECIMAL(19,2)  NULL,
      CostApproved               DECIMAL(19,2)  NULL,
      CostApprovedChanges        DECIMAL(19,2)  NULL,
      CostOriginal               DECIMAL(19,2)  NULL,
      CostEstimated              DECIMAL(19,2)  NULL,
      BudgetApprovedChanges      DECIMAL(19,2)  NULL,
      BudgetApprovedAdjustment   DECIMAL(19,2)  NULL,
      BudgetApproved             DECIMAL(19,2)  NULL,
      BudgetEstimated            DECIMAL(19,2)  NULL,
      BudgetContractApproved     DECIMAL(19,2)  NULL,
      FinalCostAnticipated       DECIMAL(19,2)  NULL,
      BronzeBatchId             BIGINT         NOT NULL,
      BronzeLoadTs              DATETIME2(0)   NOT NULL,
      CONSTRAINT PK_silver_fact_project_activity
        PRIMARY KEY CLUSTERED ({paste(TARGET_PRIMARY_KEY, collapse = ', ')})
    );"
  )

  dbExecute(con, sql)
}

# Database Staging Transaction ####
if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "Database_Staging",
    status = "START"
  )
}

if (is.null(etl_error)) {
  tryCatch(
    {
      # Guard 1: Reject empty incoming datasets
      if (nrow(data) == 0) {
        stop(
          "Bronze query returned 0 rows; aborting to protect the silver table."
        )
      }

      # Verify incoming business keys
      if (
        anyNA(data$ProjectActivitySkey) ||
          anyDuplicated(data$ProjectActivitySkey) > 0
      ) {
        stop(
          "Incoming data contains missing or duplicate ProjectActivitySkey values."
        )
      }

      # Create a connection-scoped temporary table
      stage_cols <- paste(
        DBI::dbQuoteIdentifier(con, names(data)),
        collapse = ", "
      )

      dbExecute(
        con,
        glue::glue(
          "SELECT TOP (0) {stage_cols}
           INTO {TEMP_TABLE}
           FROM {SCHEMA_NAME}.{TABLE_NAME}"
        )
      )

      # Populate staging with the complete incoming dataset
      dbAppendTable(
        con,
        TEMP_TABLE,
        data
      )

      # Validate staging before touching Silver
      staged_n <- dbGetQuery(
        con,
        glue::glue(
          "SELECT COUNT(*) AS n FROM {TEMP_TABLE}"
        )
      )$n

      if (staged_n != nrow(data)) {
        stop(sprintf(
          "Staging row count mismatch: expected %d, found %d.",
          nrow(data),
          staged_n
        ))
      }

      # Ensure incoming business keys are unique
      dbExecute(
        con,
        glue::glue(
          "CREATE UNIQUE CLUSTERED INDEX IX_Stage_ProjectActivitySkey
           ON {TEMP_TABLE} (ProjectActivitySkey)"
        )
      )

      cat(
        "Staging complete:",
        staged_n,
        "rows loaded.\n"
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "database_staging",
        condition = e
      )
      etl_error <<- e
    }
  )
}

if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "Database_Staging",
    status = "COMPLETE"
  )
}

# Database Transaction ####
# Control database transaction to ensure all steps done together or not at all
if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "Database_Transaction",
    status = "START"
  )
}

if (is.null(etl_error)) {
  transaction_started <- FALSE

  tryCatch(
    {
      # Build synchronization SQL from actual Silver columns
      key_col <- "ProjectActivitySkey"
      update_cols <- setdiff(names(data), key_col)

      quote_col <- function(x) {
        as.character(DBI::dbQuoteIdentifier(con, x))
      }

      quoted_cols <- vapply(
        names(data),
        quote_col,
        character(1)
      )

      update_set <- paste(
        vapply(
          update_cols,
          function(col) {
            q <- quote_col(col)
            paste0("target.", q, " = source.", q)
          },
          character(1)
        ),
        collapse = ",\n"
      )

      source_compare <- paste(
        paste0(
          "source.",
          vapply(
            update_cols,
            quote_col,
            character(1)
          )
        ),
        collapse = ", "
      )

      target_compare <- paste(
        paste0(
          "target.",
          vapply(
            update_cols,
            quote_col,
            character(1)
          )
        ),
        collapse = ", "
      )

      insert_cols <- paste(quoted_cols, collapse = ", ")

      source_insert_cols <- paste(
        paste0("source.", quoted_cols),
        collapse = ", "
      )

      # Start transaction
      dbBegin(con)
      transaction_started <- TRUE

      prior_n <- dbGetQuery(
        con,
        glue::glue(
          "SELECT COUNT(*) AS n
           FROM {SCHEMA_NAME}.{TABLE_NAME}"
        )
      )$n

      # Guard 2: Reject suspiciously small datasets
      if (
        prior_n > 0 &&
          nrow(data) < prior_n * MIN_ROW_RATIO
      ) {
        stop(sprintf(
          paste0(
            "Partial load suspected: %d rows to load ",
            "vs %d currently in silver (threshold %.0f%%)."
          ),
          nrow(data),
          prior_n,
          MIN_ROW_RATIO * 100
        ))
      }

      # UPDATE changed records
      updated_n <- dbExecute(
        con,
        glue::glue(
          "
          UPDATE target
          SET {update_set}
          FROM {SCHEMA_NAME}.{TABLE_NAME} AS target
          INNER JOIN {TEMP_TABLE} AS source
            ON target.ProjectActivitySkey = source.ProjectActivitySkey
          WHERE EXISTS (
            SELECT {source_compare}
            EXCEPT
            SELECT {target_compare}
          )
          "
        )
      )

      # INSERT new records
      inserted_n <- dbExecute(
        con,
        glue::glue(
          "
          INSERT INTO {SCHEMA_NAME}.{TABLE_NAME}
            ({insert_cols})
          SELECT {source_insert_cols}
          FROM {TEMP_TABLE} AS source
          WHERE NOT EXISTS (
            SELECT 1
            FROM {SCHEMA_NAME}.{TABLE_NAME} AS target
            WHERE target.ProjectActivitySkey = source.ProjectActivitySkey
          )
          "
        )
      )

      # DELETE records absent from incoming dataset
      deleted_n <- dbExecute(
        con,
        glue::glue(
          "
          DELETE target
          FROM {SCHEMA_NAME}.{TABLE_NAME} AS target
          WHERE NOT EXISTS (
            SELECT 1
            FROM {TEMP_TABLE} AS source
            WHERE source.ProjectActivitySkey = target.ProjectActivitySkey
          )
          "
        )
      )

      # Guard 3: Validate resulting row count
      new_n <- dbGetQuery(
        con,
        glue::glue(
          "SELECT COUNT(*) AS n
           FROM {SCHEMA_NAME}.{TABLE_NAME}"
        )
      )$n

      if (new_n != nrow(data)) {
        stop(sprintf(
          "Row count mismatch after synchronization: expected %d, found %d.",
          nrow(data),
          new_n
        ))
      }

      # Validate operation counts
      expected_n <- prior_n + inserted_n - deleted_n

      if (new_n != expected_n) {
        stop(sprintf(
          "Synchronization count mismatch: expected %d, found %d.",
          expected_n,
          new_n
        ))
      }

      # Guard 4: Validate target matches staging
      target_cols <- paste(
        paste0("target.", quoted_cols),
        collapse = ", "
      )

      stage_cols <- paste(
        paste0("source.", quoted_cols),
        collapse = ", "
      )

      mismatch_n <- dbGetQuery(
        con,
        glue::glue(
          "
          SELECT COUNT(*) AS n
          FROM (
            SELECT {target_cols}
            FROM {SCHEMA_NAME}.{TABLE_NAME} AS target

            EXCEPT

            SELECT {stage_cols}
            FROM {TEMP_TABLE} AS source
          ) AS differences
          "
        )
      )$n

      if (mismatch_n > 0) {
        stop(sprintf(
          "Silver contains %d rows differing from staging.",
          mismatch_n
        ))
      }

      reverse_mismatch_n <- dbGetQuery(
        con,
        glue::glue(
          "
          SELECT COUNT(*) AS n
          FROM (
            SELECT {stage_cols}
            FROM {TEMP_TABLE} AS source

            EXCEPT

            SELECT {target_cols}
            FROM {SCHEMA_NAME}.{TABLE_NAME} AS target
          ) AS differences
          "
        )
      )$n

      if (reverse_mismatch_n > 0) {
        stop(sprintf(
          "Staging contains %d rows differing from Silver.",
          reverse_mismatch_n
        ))
      }

      # Commit synchronization
      dbCommit(con)
      transaction_started <- FALSE

      # Create audit record after successful commit
      audit_row <- tibble(
        load_ts = as.POSIXct(task_start, tz = "UTC"),
        batch_id = BATCH_ID,
        source_system = API_NAME,
        source_table = SOURCE_TABLE,
        output_table = TABLE_NAME,
        data_rows = new_n,
        etl_status = ETL_STATUS
      )

      cat(
        "ETL complete:",
        inserted_n,
        "inserted,",
        updated_n,
        "updated,",
        deleted_n,
        "deleted.\n"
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

if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "Database_Transaction",
    status = "COMPLETE"
  )
}

task_end <- Sys.time()
task_duration <- interval(task_start, task_end) / dseconds()

if (is.null(etl_error)) {
  audit_row <- audit_row |>
    mutate(
      Duration = round(task_duration, digits = 2)
    )

  tryCatch(
    {
      DBI::dbAppendTable(
        con,
        AUDIT_TABLE,
        audit_row
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "audit_logging",
        condition = e
      )
      etl_error <<- e
    }
  )
}

if (is.null(etl_error)) {
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = task_duration,
    status = "SUCCESS",
    n_inserted = inserted_n,
    n_updated = updated_n,
    n_deleted = deleted_n,
    message = "ETL completed successfully"
  )

  if (exists("con", inherits = FALSE) && DBI::dbIsValid(con)) {
    DBI::dbDisconnect(con)
  }
} else {
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    status = "FAILURE",
    message = substr(etl_error$message, 1, 500)
  )

  if (exists("con", inherits = FALSE) && DBI::dbIsValid(con)) {
    DBI::dbDisconnect(con)
  }

  stop(etl_error)
}
