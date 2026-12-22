#' @title Activity Code Report
#'
#' @description
#' Produces a project financial reporting dataset at the detail activity-code
#' level using CBRE Project Management data. The report combines project
#' information, activity classifications, budget amounts, commitments,
#' projected costs, invoices, payments, and project manager details.
#'
#' Financial measures include the current budget, anticipated final cost,
#' variance against the current budget, and percentage variance.
#'
#' @database BuildingIntelligence
#' @schema InfGold
#' @table ActivityCodeReport
#'
#' @databaselocation Windfarm
#'
#' @source InfSilver.PjmFactProjectActivity Project activity financial measures
#' @source InfSilver.PjmDimProjectActivity Activity codes, classifications and descriptions
#' @source InfSilver.PjmFactProject Project status information
#' @source InfSilver.PjmDimProject Project numbers and names
#' @source InfSilver.PjmFactProjectRole Project role assignments
#' @source InfSilver.PjmDimProjectRole Project role classifications
#' @source InfSilver.PjmDimContact Project manager contact information
#'
#' @load_type Full refresh
#' @grain One row per project and retained detail activity code
#'
#' @filters Only activity codes classified as detail are included
#' @filters Where two or more detail codes share a project, parent code and
#' characters 5-6 of the activity code, records without characters 7-9
#' are excluded
#' @filters Records where PreliminaryBudget, CurrentBudget, CurrentCommitted,
#' Invoiced, Retained, Paid and Remaining are all zero are excluded
#' @filters Project manager assignments are selected using the
#' Project_Manager role classification
#'
#' @consumers Project financial reporting and analysis
#'
#' @column RefreshDate Timestamp when the dataset was refreshed
#' @column ProjectSkey Project surrogate key
#' @column ProjectNumber Project number
#' @column ProjectName Project name
#' @column ProjectStatus Project status
#' @column ProjectManager First and last name of the assigned project manager
#' @column ProjectManagerEmail Email address of the assigned project manager
#' @column ParentCode Parent activity code
#' @column ActivityCode Detail activity code
#' @column CodeType Activity code classification
#' @column Description Activity description
#' @column PreliminaryBudget Estimated activity budget
#' @column ApprovedBudget Approved activity budget
#' @column Adjustments Approved budget adjustments
#' @column ApprovedBudgetChanges Approved budget changes
#' @column CurrentBudget ApprovedBudget + Adjustments + ApprovedBudgetChanges
#' @column OriginalCommitted Original committed costs
#' @column ApprovedChanges Approved commitment changes
#' @column CurrentCommitted Awarded activity amount
#' @column PendingCommitments Pending financial commitments
#' @column PendingChanges Pending cost changes
#' @column ProjectedExposure Projected cost changes
#' @column AnticipatedFinalCost CurrentCommitted + ProjectedExposure
#' @column Variance AnticipatedFinalCost - CurrentBudget
#' @column VariancePercent Variance / CurrentBudget x 100
#' @column Invoiced Total invoiced amount
#' @column Retained Retained payment amount
#' @column Paid Total paid amount
#' @column Remaining Remaining payable amount
#'
#' @notes
#' Project manager information is obtained by joining project role
#' assignments to the role dimension and filtering for Project_Manager.
#' Contact details are subsequently joined using ContactSkey.
#'
#' Financial measures are calculated from the project activity fact table.
#' CurrentBudget and Variance are rounded to two decimal places.
#' VariancePercent is rounded to two decimal places and set to NULL
#' when the calculation produces infinity.
#'
#' Activity codes are filtered to detail records. Where multiple records
#' share a project, parent code and activity-code characters 5-6,
#' records without characters 7-9 are excluded.
#'
#' Each run creates a temporary staging table, deletes the existing target
#' records and inserts the refreshed dataset within a database transaction.
#' Failed transactions are rolled back to preserve the previously
#' published dataset.
#'
#' @owner David Rattray
#' @last_reviewed 2026-12-18

# For server logging
# Begin timer
task_start <- Sys.time()
etl_error <- NULL

# Setup necessary variables
ETL_STATUS <- "TEST"
SQL_SERVER <- if (ETL_STATUS == "PROD") {
  "dynamo.idir.bcgov\\CA_PRD"
} else {
  "windfarm.idir.bcgov\\CA_TST"
}
DB_NAME <- "BuildingIntelligence"
SCHEMA_NAME <- "InfGold"
TABLE_NAME <- "ActivityCodeReport"
TEMP_TABLE <- paste0("#", TABLE_NAME, "Temp")
TARGET_TABLE <- DBI::Id(schema = SCHEMA_NAME, table = TABLE_NAME)
SCRIPT_NAME <- "ActivityCodeReport"
API_NAME <- "None"

# Connect to SQL database ####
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

      # ProjectRoleData
      query <- dbSendQuery(
        con,
        "SELECT ContactSkey, FirstName, LastName, EmailId
         FROM InfSilver.PjmDimContact"
      )
      PjmDimContactData <- dbFetch(query, n = -1)
      dbClearResult(query)

      query <- dbSendQuery(
        con,
        "SELECT ProjectRoleSkey, ProjectRole
         FROM InfSilver.PjmDimProjectRole"
      )
      PjmDimProjectRoleData <- dbFetch(query, n = -1)
      dbClearResult(query)

      query <- dbSendQuery(
        con,
        "SELECT FactProjectRoleSkey, ProjectRoleSkey, ProjectSkey, ContactSkey
         FROM InfSilver.PjmFactProjectRole"
      )
      PjmFactProjectRoleData <- dbFetch(query, n = -1)
      dbClearResult(query)

      ProjectRoleData <- PjmFactProjectRoleData |>
        left_join(PjmDimProjectRoleData, by = join_by(ProjectRoleSkey)) |>
        filter(ProjectRole == "Project_Manager") |>
        left_join(PjmDimContactData, by = join_by(ContactSkey)) |>
        mutate(ProjectManager = paste(FirstName, LastName)) |>
        select(ProjectSkey, ProjectManager, ProjectManagerEmail = EmailId)

      # ProjectData
      query <- dbSendQuery(
        con,
        "SELECT ProjectSkey, ProjectStatus, ProjectPhase
         FROM InfSilver.PjmFactProject"
      )
      PjmFactProjectData <- dbFetch(query, n = -1)
      dbClearResult(query)

      query <- dbSendQuery(
        con,
        "SELECT ProjectSkey, ProjectNumber, ProjectName
         FROM InfSilver.PjmDimProject"
      )
      PjmDimProjectData <- dbFetch(query, n = -1)
      dbClearResult(query)

      ProjectData <- PjmFactProjectData |>
        left_join(PjmDimProjectData, by = join_by(ProjectSkey)) |>
        select(
          ProjectSkey,
          ProjectStatus,
          ProjectPhase,
          ProjectNumber,
          ProjectName
        )

      # Project Activity Data
      query <- dbSendQuery(
        con,
        "SELECT ProjectActivitySkey, Code, CodeType, CodeParent, ActivityDescription
         FROM InfSilver.PjmDimProjectActivity"
      )
      PjmDimProjectActivityData <- dbFetch(query, n = -1)
      dbClearResult(query)

      query <- dbSendQuery(
        con,
        "SELECT
         ProjectSkey,
         ProjectActivitySkey,
         Paid,
         Retained,
         Invoiced,
         AwardedAmount,
         BudgetEstimated,
         BudgetApprovedChanges,
         BudgetApprovedAdjustment,
         BudgetApproved,
         CostOriginal,
         CostApprovedChanges,
         CostPendingCommitments,
         CostPendingChanges,
         CostProjectedChanges,
         PayablesRemaining
         FROM InfSilver.PjmFactProjectActivity"
      )
      PjmFactProjectActivityData <- dbFetch(query, n = -1)
      dbClearResult(query)

      ProjectActivityData <- PjmFactProjectActivityData |>
        left_join(
          PjmDimProjectActivityData,
          by = join_by(ProjectActivitySkey)
        )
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

# Create ACR Report ####
if (is.null(etl_error)) {
  tryCatch(
    {
      AcrReport <- ProjectActivityData |>
        left_join(ProjectData, by = join_by(ProjectSkey)) |>
        left_join(ProjectRoleData, by = join_by(ProjectSkey)) |>
        mutate(
          CurrentBudget = round(
            BudgetApproved +
              BudgetApprovedAdjustment +
              BudgetApprovedChanges,
            digits = 2
          ),
          AnticipatedFinalCost = AwardedAmount +
            CostProjectedChanges,
          Variance = round(AnticipatedFinalCost - CurrentBudget, digits = 2),
          VariancePercent = round((Variance / CurrentBudget) * 100, digits = 2),
          code_sibling = stringr::str_sub(Code, start = 5, end = 6),
          code_cousin = stringr::str_sub(Code, start = 7, end = 9)
        ) |>
        mutate(
          VariancePercent = case_when(
            is.infinite(VariancePercent) ~ NA,
            .default = VariancePercent
          )
        ) |>
        select(
          ProjectSkey,
          ProjectNumber,
          ProjectName,
          ProjectStatus,
          ProjectManager,
          ProjectManagerEmail,
          ParentCode = CodeParent,
          code_sibling,
          code_cousin,
          ActivityCode = Code,
          CodeType,
          Description = ActivityDescription,
          PreliminaryBudget = BudgetEstimated,
          ApprovedBudget = BudgetApproved,
          Adjustments = BudgetApprovedAdjustment,
          ApprovedBudgetChanges = BudgetApprovedChanges,
          CurrentBudget,
          OriginalCommitted = CostOriginal,
          ApprovedChanges = CostApprovedChanges,
          CurrentCommitted = AwardedAmount,
          PendingCommitments = CostPendingCommitments,
          PendingChanges = CostPendingChanges,
          ProjectedExposure = CostProjectedChanges,
          AnticipatedFinalCost,
          Variance,
          VariancePercent,
          Invoiced,
          Retained,
          Paid,
          Remaining = PayablesRemaining
        ) |>
        filter(CodeType == "detail") |>
        group_by(ProjectSkey, ParentCode, code_sibling) |>
        mutate(count = n()) |>
        filter(!(count >= 2 & code_cousin == "")) |>
        ungroup() |>
        filter(
          !if_all(
            c(
              PreliminaryBudget,
              CurrentBudget,
              CurrentCommitted,
              Invoiced,
              Retained,
              Paid,
              Remaining
            ),
            ~ .x == 0
          )
        ) |>
        arrange(
          ProjectNumber,
          ActivityCode
        ) |>
        select(
          -c(
            code_sibling,
            code_cousin,
            count
          )
        ) |>
        mutate(RefreshDate = Sys.time(), .before = everything())
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "report_creation",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# dbRemoveTable(con, Id(schema = SCHEMA_NAME, table = TABLE_NAME))
if (is.null(etl_error) && !dbExistsTable(con, TARGET_TABLE)) {
  sql <- paste0(
    "CREATE TABLE ",
    SCHEMA_NAME,
    ".",
    TABLE_NAME,
    " (
      RefreshDate             DATETIME2(3)    NOT NULL,
      ProjectSkey             NVARCHAR(50)    NOT NULL,
      ProjectNumber           NVARCHAR(50)    NULL,
      ProjectName             NVARCHAR(255)   NULL,
      ProjectStatus           NVARCHAR(100)   NULL,
      ProjectManager          NVARCHAR(255)   NULL,
      ProjectManagerEmail     NVARCHAR(255)   NULL,
      ParentCode              NVARCHAR(50)    NULL,
      ActivityCode            NVARCHAR(50)    NULL,
      CodeType                NVARCHAR(50)    NULL,
      Description             NVARCHAR(255)   NULL,
      PreliminaryBudget       DECIMAL(18,2)   NULL,
      ApprovedBudget          DECIMAL(18,2)   NULL,
      Adjustments             DECIMAL(18,2)   NULL,
      ApprovedBudgetChanges   DECIMAL(18,2)   NULL,
      CurrentBudget           DECIMAL(18,2)   NULL,
      OriginalCommitted       DECIMAL(18,2)   NULL,
      ApprovedChanges         DECIMAL(18,2)   NULL,
      CurrentCommitted        DECIMAL(18,2)   NULL,
      PendingCommitments      DECIMAL(18,2)   NULL,
      PendingChanges          DECIMAL(18,2)   NULL,
      ProjectedExposure       DECIMAL(18,2)   NULL,
      AnticipatedFinalCost    DECIMAL(18,2)   NULL,
      Variance                DECIMAL(18,2)   NULL,
      VariancePercent         DECIMAL(18,2)   NULL,
      Invoiced                DECIMAL(18,2)   NULL,
      Retained                DECIMAL(18,2)   NULL,
      Paid                    DECIMAL(18,2)   NULL,
      Remaining               DECIMAL(18,2)   NULL
    );"
  )
  dbExecute(con, sql)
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
          "CREATE TABLE ",
          SCHEMA_NAME,
          ".",
          TEMP_TABLE,
          " (
          RefreshDate             DATETIME2(3)    NOT NULL,
          ProjectSkey             NVARCHAR(50)    NOT NULL,
          ProjectNumber           NVARCHAR(50)    NULL,
          ProjectName             NVARCHAR(255)   NULL,
          ProjectStatus           NVARCHAR(100)   NULL,
          ProjectManager          NVARCHAR(255)   NULL,
          ProjectManagerEmail     NVARCHAR(255)   NULL,
          ParentCode              NVARCHAR(50)    NULL,
          ActivityCode            NVARCHAR(50)    NULL,
          CodeType                NVARCHAR(50)    NULL,
          Description             NVARCHAR(255)   NULL,
          PreliminaryBudget       DECIMAL(18,2)   NULL,
          ApprovedBudget          DECIMAL(18,2)   NULL,
          Adjustments             DECIMAL(18,2)   NULL,
          ApprovedBudgetChanges   DECIMAL(18,2)   NULL,
          CurrentBudget           DECIMAL(18,2)   NULL,
          OriginalCommitted       DECIMAL(18,2)   NULL,
          ApprovedChanges         DECIMAL(18,2)   NULL,
          CurrentCommitted        DECIMAL(18,2)   NULL,
          PendingCommitments      DECIMAL(18,2)   NULL,
          PendingChanges          DECIMAL(18,2)   NULL,
          ProjectedExposure       DECIMAL(18,2)   NULL,
          AnticipatedFinalCost    DECIMAL(18,2)   NULL,
          Variance                DECIMAL(18,2)   NULL,
          VariancePercent         DECIMAL(18,2)   NULL,
          Invoiced                DECIMAL(18,2)   NULL,
          Retained                DECIMAL(18,2)   NULL,
          Paid                    DECIMAL(18,2)   NULL,
          Remaining               DECIMAL(18,2)   NULL
        );"
        )
      )

      dbWriteTable(
        con,
        name = TEMP_TABLE,
        value = AcrReport,
        append = TRUE,
        overwrite = FALSE
      )

      dbExecute(
        con,
        paste0("DELETE FROM ", SCHEMA_NAME, ".", TABLE_NAME, ";")
      )

      n_inserted <- dbExecute(
        con,
        paste0(
          "INSERT INTO ",
          SCHEMA_NAME,
          ".",
          TABLE_NAME,
          " (
          RefreshDate,
          ProjectSkey,
          ProjectNumber,
          ProjectName,
          ProjectStatus,
          ProjectManager,
          ProjectManagerEmail,
          ParentCode,
          ActivityCode,
          CodeType,
          Description,
          PreliminaryBudget,
          ApprovedBudget,
          Adjustments,
          ApprovedBudgetChanges,
          CurrentBudget,
          OriginalCommitted,
          ApprovedChanges,
          CurrentCommitted,
          PendingCommitments,
          PendingChanges,
          ProjectedExposure,
          AnticipatedFinalCost,
          Variance,
          VariancePercent,
          Invoiced,
          Retained,
          Paid,
          Remaining
        )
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

      cat("ETL complete — inserted:", n_inserted, "\n")

      # rollback transaction on failure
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
