#' @title PJM Project Dimension
#'
#' @description
#' Loads the current project dimension dataset from InfBronze.pjm_dim_project
#' into the Silver layer. The script selects the latest version of each project
#' record and is intended to transform source-system project attributes into
#' a current-state project dimension for reporting and analytical consumption.
#'
#' @database BuildingIntelligence
#' @schema InfSilver
#' @table PjmDimProject
#'
#' @source InfBronze.pjm_dim_project
#'
#' @databaselocation Dynamo
#'
#' @load_type Full refresh from latest Bronze records
#' @grain One row per project
#'
#' @filters Only the most recent Bronze record version is retained for each
#' project surrogate key
#'
#' @consumers InfGold.ActivityCodeReport
#'
#' @column ProjectSkey Project surrogate key
#' @column BronzeBatchId Source Bronze batch identifier
#' @column BronzeLoadTs Timestamp of the Bronze record version selected
#'
#' @notes
#' Data is sourced from InfBronze.pjm_dim_project.
#'
#' This dataset contains project-level descriptive and classification
#' attributes, including project identification, organizational information,
#' project type, scope, status, health indicators, and related administrative
#' information.
#'
#' Historical project versions are retained in the Bronze layer. The Silver
#' transformation is intended to retain only the most recent version of each
#' project record.
#'
#' ProjectSkey is the intended primary key and provides a relationship to
#' project-level fact and project role datasets.
#'
#' The final Silver column definitions and data-type conversions remain
#' to be completed and validated against the source dataset.
#'
#' @owner David Rattray
#' @last_reviewed 2026-12-15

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
TABLE_NAME <- "PjmDimProject"
SOURCE_SCHEMA <- "InfBronze"
SOURCE_TABLE <- "pjm_dim_project"
SOURCE_PRIMARY_KEY <- c("project_skey")
TARGET_PRIMARY_KEY <- c("ProjectSkey")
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
      csf_ytdworkcomplete,
      csf_wsiregion,
      csf_workcomplete,
      csf_totalforecastfinalcost,
      csf_servicetype,
      csf_proposeduseagreement,
      csf_projecttype,
      csf_projectsubtype,
      csf_programtype,
      csf_previouslyreportedcurrentfyytdvowcomplete,
      csf_pmosource,
      csf_pjmfeepercentage,
      csf_ministryparentorg,
      csf_leaseid,
      csf_id,
      csf_fundingtype,
      csf_estimatetype,
      csf_complexity,
      csf_chargeaction,
      csf_branchchildorg,
      csf_aresnumber,
      csf_agreementnumber,
      charter_approved_offline_f,
      risks_assumptions_constraints,
      is_active,
      client_project_status,
      sub_industry_type,
      risk_status,
      schedule_health,
      budget_health,
      overall_project_health,
      project_id,
      client_industry,
      client_project_number,
      project_comment,
      project_type,
      scope_desc,
      project_number,
      project_name,
      project_management_deliverables,
      project_decision_framework,
      communications,
      core_project_team,
      project_schedule,
      project_budget,
      project_scope,
      project_objective,
      standard_project_type,
      qualify_for_fusion_f,
      fusion_project_type,
      risk_comments,
      schedule_comments,
      budget_comments,
      csf_scopehealthcomments,
      csf_projectadministrationnotes,
      csf_rpdlaborrecoverypercent,
      csf_scopehealth,
      csf_clientbillingstatus,
      record_type,
      fusion_enabled_f,
      csf_fyclosed,
      csf_capitalplanningreference,
      csf_revenuerecovery,
      csf_accountingnotes,
      csf_erprojectcategory,
      csf_psrapplicable,
      csf_parentprojectnumber,
      csf_gl2,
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
          ProjectSkey = as.character(project_skey),
          YtdWorkComplete = as.double(csf_ytdworkcomplete),
          WsiRegion = csf_wsiregion,
          WorkComplete = as.double(csf_workcomplete),
          TotalForecastCost = as.double(csf_totalforecastfinalcost),
          ServiceType = csf_servicetype,
          ProposedUseAgreement = csf_proposeduseagreement,
          ProjectType = csf_projecttype,
          ProjectSubType = csf_projectsubtype,
          ProgramType = csf_programtype,
          FyYtdVoWCompleted = as.double(
            csf_previouslyreportedcurrentfyytdvowcomplete
          ),
          PmoSource = csf_pmosource,
          PjmFeePercentage = as.double(gsub("%", "", csf_pjmfeepercentage)),
          Organization = csf_ministryparentorg,
          LeaseId = csf_leaseid,
          Id = as.character(csf_id),
          FundingType = csf_fundingtype,
          EstimateType = csf_estimatetype,
          Complexity = csf_complexity,
          ChargeAction = csf_chargeaction,
          SubOrganization = csf_branchchildorg,
          AresNumber = csf_aresnumber,
          AgreementNumber = csf_agreementnumber,
          CharterAgreed = charter_approved_offline_f,
          RisksAssumptionsConstraints = risks_assumptions_constraints,
          IsActive = is_active,
          ProjectStatus = client_project_status,
          SubIndustryType = sub_industry_type,
          RiskStatus = risk_status,
          ScheduleHealth = schedule_health,
          BudgetHealth = budget_health,
          OverallProjectHealth = overall_project_health,
          Industry = client_industry,
          ProjectNumber = client_project_number,
          ProjectComment = project_comment,
          ProjectType = project_type,
          ScopeDescription = scope_desc,
          ProjectName = project_name,
          ProjMgmtDeliverables = project_management_deliverables,
          ProjDecisionFramework = project_decision_framework,
          Communications = communications,
          CoreProjTeam = core_project_team,
          ProjectSchedule = project_schedule,
          ProjectBudget = project_budget,
          ProjectScope = project_scope,
          ProjectObjective = project_objective,
          ProjectType = standard_project_type,
          QualifyFusion = qualify_for_fusion_f,
          FusionProjectType = fusion_project_type,
          RiskComments = risk_comments,
          ScheduleComments = schedule_comments,
          BudgetComments = budget_comments,
          ScopeHealthComments = csf_scopehealthcomments,
          ProjAdminNotes = csf_projectadministrationnotes,
          ScopeHealth = csf_scopehealth,
          ClientBillingStatus = csf_clientbillingstatus,
          FyClosed = csf_fyclosed,
          CapitalPlanningRef = csf_capitalplanningreference,
          PSRApplicable = csf_psrapplicable,
          ERProjectCategory = csf_erprojectcategory,
          ParentProjectNumber = csf_parentprojectnumber,
          GL2 = csf_gl2,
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
    ProjectSkey                   VARCHAR(10)   NOT NULL,
    YtdWorkComplete               DECIMAL(18,2) NULL,
    WsiRegion                     VARCHAR(100)  NULL,
    WorkComplete                  DECIMAL(18,2) NULL,
    TotalForecastCost             DECIMAL(18,2) NULL,
    ServiceType                   VARCHAR(100)  NULL,
    ProposedUseAgreement          VARCHAR(50)   NULL,
    ProjectType                   VARCHAR(50)   NULL,
    ProjectSubType                VARCHAR(25)   NULL,
    ProgramType                   VARCHAR(75)   NULL,
    FyYtdVoWCompleted             DECIMAL(18,2) NULL,
    PmoSource                     VARCHAR(50)   NULL,
    PjmFeePercentage              DECIMAL(18,2) NULL,
    Organization                  VARCHAR(150)  NULL,
    LeaseId                       VARCHAR(30)   NULL,
    Id                            VARCHAR(30)   NULL,
    FundingType                   VARCHAR(30)   NULL,
    EstimateType                  VARCHAR(30)   NULL,
    Complexity                    VARCHAR(30)   NULL,
    ChargeAction                  VARCHAR(30)   NULL,
    SubOrganization               VARCHAR(100)  NULL,
    AresNumber                    VARCHAR(50)   NULL,
    AgreementNumber               VARCHAR(100)  NULL,
    CharterAgreed                 VARCHAR(9)    NULL,
    RisksAssumptionsConstraints   VARCHAR(900)  NULL,
    IsActive                      VARCHAR(9)    NULL,
    ProjectStatus                 VARCHAR(150)  NULL,
    SubIndustryType               VARCHAR(100)  NULL,
    RiskStatus                    VARCHAR(20)   NULL,
    ScheduleHealth                VARCHAR(20)   NULL,
    BudgetHealth                  VARCHAR(20)   NULL,
    OverallProjectHealth          VARCHAR(20)   NULL,
    Industry                      VARCHAR(50)   NULL,
    ProjectNumber                 VARCHAR(50)   NULL,
    ProjectComment                VARCHAR(MAX)  NULL,
    ScopeDescription              VARCHAR(MAX)  NULL,
    ProjectName                   VARCHAR(250)  NULL,
    ProjMgmtDeliverables          VARCHAR(250)  NULL,
    ProjDecisionFramework         VARCHAR(250)  NULL,
    Communications                VARCHAR(500)  NULL,
    CoreProjTeam                  VARCHAR(MAX)  NULL,
    ProjectSchedule               VARCHAR(750)  NULL,
    ProjectBudget                 VARCHAR(750)  NULL,
    ProjectScope                  VARCHAR(MAX)  NULL,
    ProjectObjective              VARCHAR(MAX)  NULL,
    QualifyFusion                 VARCHAR(1)    NULL,
    FusionProjectType             VARCHAR(100)  NULL,
    RiskComments                  VARCHAR(MAX)  NULL,
    ScheduleComments              VARCHAR(MAX)  NULL,
    BudgetComments                VARCHAR(MAX)  NULL,
    ScopeHealthComments           VARCHAR(MAX)  NULL,
    ProjAdminNotes                VARCHAR(MAX)  NULL,
    ScopeHealth                   VARCHAR(MAX)  NULL,
    ClientBillingStatus           VARCHAR(50)   NULL,
    FyClosed                      VARCHAR(10)   NULL,
    CapitalPlanningRef            VARCHAR(MAX)  NULL,
    PSRApplicable                 VARCHAR(10)   NULL,
    ERProjectCategory             VARCHAR(50)   NULL,
    ParentProjectNumber           VARCHAR(50)   NULL,
    GL2                           VARCHAR(50)   NULL,
    BronzeBatchId                 BIGINT        NOT NULL,
    BronzeLoadTs                  DATETIME2(0)  NOT NULL,
    CONSTRAINT PK_silver_dim_project
          PRIMARY KEY CLUSTERED ({paste({TARGET_PRIMARY_KEY}, collapse = ', ')})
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
      dbBegin(con)
      transaction_started <- TRUE

      prior_n <- dbGetQuery(
        con,
        glue::glue("SELECT COUNT(*) AS n FROM {SCHEMA_NAME}.{TABLE_NAME}")
      )$n

      # Guard 1: nothing came back from bronze
      if (nrow(data) == 0) {
        stop(
          "Bronze query returned 0 rows; aborting to protect the silver table."
        )
      }

      # Guard 2: suspiciously small load compared to what's there now
      # (skipped on the first run, when the table is empty)
      if (prior_n > 0 && nrow(data) < prior_n * MIN_ROW_RATIO) {
        stop(sprintf(
          "Partial load suspected: %d rows to load vs %d currently in silver (threshold %.0f%%).",
          nrow(data),
          prior_n,
          MIN_ROW_RATIO * 100
        ))
      }

      dbExecute(con, glue::glue("DELETE FROM {SCHEMA_NAME}.{TABLE_NAME}"))
      dbAppendTable(con, TARGET_TABLE, data)

      # Guard 3: confirm everything actually landed before committing
      new_n <- dbGetQuery(
        con,
        glue::glue("SELECT COUNT(*) AS n FROM {SCHEMA_NAME}.{TABLE_NAME}")
      )$n
      if (new_n != nrow(data)) {
        stop(sprintf(
          "Row count mismatch after insert: expected %d, found %d.",
          nrow(data),
          new_n
        ))
      }
      audit_row <<- tibble(
        load_ts = as.POSIXct(task_start, tz = "UTC"),
        batch_id = as.numeric(format(task_start, "%Y%m%d%H%M%S", tz = "UTC")),
        source_system = API_NAME,
        source_table = SOURCE_TABLE,
        output_table = TABLE_NAME,
        data_rows = nrow(data),
        etl_status = ETL_STATUS
      )

      # Complete the transaction
      dbCommit(con)
      transaction_started <- FALSE
      cat(
        "ETL complete — Audit Row Created:",
        audit_row$data_rows,
        " rows of data.",
        "\n"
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

task_end <- Sys.time()
task_duration <- interval(task_start, task_end) / dseconds()

audit_row <- audit_row |>
  mutate(Duration = round(task_duration, digits = 2))

DBI::dbAppendTable(con, AUDIT_TABLE, audit_row)

if (is.null(etl_error)) {
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = task_duration,
    status = "SUCCESS",
    n_inserted = nrow(data),
    n_updated = NA,
    n_deleted = NA,
    message = "ETL completed successfully"
  )
} else {
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    status = "FAILURE",
    message = substr(etl_error$message, 1, 500)
  )
  stop(etl_error)
}

if (exists("con", inherits = FALSE) && DBI::dbIsValid(con)) {
  DBI::dbDisconnect(con)
}
