#' @title pjm_dim_project
#'
#' @description
#' Loads project dimension records from the CBRE EDP API into the Bronze
#' layer. The script extracts project reference information, including
#' project identifiers, classifications, organizational relationships,
#' status indicators, financial attributes, and project health assessments.
#' Row-level hashes are computed to detect changes, incoming records are
#' classified as new, changed, or unchanged, and historical versions are
#' retained to support Bronze layer auditing and change tracking.
#'
#' @database BuildingIntelligence
#' @schema InfBronze
#' @table pjm_dim_project
#'
#' @source CBRE EDP API pjm_dim_project_vw entity
#'
#' @databaselocation Dynamo
#'
#' @load_type Incremental append with hash-based change detection
#' @grain One row per project dimension record version per bronze load timestamp
#'
#' @filters Records are retrieved only for the configured ETL extraction window
#' @filters Technical metadata fields are excluded from row-hash calculations
#'   to avoid false-positive change detection
#' @filters Missing records from the current source extract are identified and
#'   logged separately for downstream processing
#'
#' @consumers InfSilver.PjmDimProject
#'
#' @column project_skey Project surrogate key
#' @column project_id Source project identifier
#' @column source_unique_id Source-system unique identifier
#' @column project_number Project number
#' @column project_name Project name
#' @column project_type Project type classification
#' @column standard_project_type Standardized project type classification
#' @column project_currency Project currency code
#' @column project_created_date Project creation date
#' @column client_project_number Client-assigned project number
#' @column client_project_status Client project status
#' @column client_skey Associated client surrogate key
#' @column source_client_name Source client name
#' @column csf_id Source CSF identifier
#' @column csf_projecttype CSF project type classification
#' @column csf_projectsubtype CSF project subtype classification
#' @column csf_programtype CSF program type classification
#' @column csf_fundingtype CSF funding type
#' @column csf_fundingsource CSF funding source
#' @column csf_percentcomplete Project completion percentage
#' @column csf_totalforecastfinalcost Total forecast final project cost
#' @column csf_pjmfeepercentage Project management fee percentage
#' @column csf_scopehealth Scope health classification
#' @column risk_status Project risk status
#' @column schedule_health Project schedule health assessment
#' @column budget_health Project budget health assessment
#' @column overall_project_health Overall project health assessment
#' @column project_budget Project budget information
#' @column project_schedule Project schedule information
#' @column risks_assumptions_constraints Project risks, assumptions, and constraints
#' @column is_active Source project active indicator
#' @column record_type Project record classification
#' @column source_record_hash Source-system supplied record hash
#' @column edp_delete_f Source deletion indicator
#' @column row_hash MD5 hash of tracked business attributes used for change detection
#' @column bronze_batch_id ETL batch identifier for the load execution
#' @column bronze_load_ts UTC timestamp when the Bronze record version was loaded
#'
#' @notes
#' Data is sourced from the CBRE EDP API rather than directly from a
#' database table.
#'
#' This entity contains project reference and administrative information
#' associated with CBRE project management activities, including project
#' classifications, client relationships, organizational attributes,
#' financial information, and project health assessments.
#'
#' Large descriptive fields, including project comments, objectives, scope,
#' schedules, budgets, administration notes, and risk assessments, are
#' preserved without business transformations in the Bronze layer.
#'
#' A hash-gating process classifies rows as New, Changed, or Unchanged before
#' loading. Historical versions are retained through the composite primary key
#' of (project_skey, bronze_load_ts).
#'
#' Source-system audit metadata and the project surrogate key are excluded
#' from row-hash calculations.
#'
#' Missing records from the source extract are identified during processing
#' and recorded for downstream auditing and soft-delete workflows.
#'
#' @owner David Rattray
#' @last_reviewed 2026-12-03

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
SCHEMA_NAME <- "InfBronze"
TABLE_NAME <- "pjm_dim_project"
CBRE_TABLE_NAME <- "pjm_dim_project_vw"
PRIMARY_KEY <- "project_skey"
STATUS_VALUE <- NULL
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
CHECK_MISSING <- FALSE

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

# Query CBRE API ####
if (is.null(etl_error)) {
  raw_data <- tryCatch(
    {
      call_cbre_api(
        CBRE_TABLE_NAME,
        start_time = etl_window$cbre_start_time,
        end_time = etl_window$cbre_end_time
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "API_Extraction",
        condition = e
      )
      stop(e)
    }
  )
}

# Handle responses
if (raw_data$status == "partial") {
  # True API/network failure
  error_msg <- paste0(
    "API extraction failed for table '",
    CBRE_TABLE_NAME,
    "' ",
    "(window ",
    etl_window$start_time,
    " to ",
    etl_window$end_time,
    "): ",
    raw_data$error
  )
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = as.numeric(difftime(Sys.time(), task_start, units = "secs")),
    status = "FAILURE",
    message = error_msg
  )
  stop(error_msg)
}

if (raw_data$status == "no_data") {
  # API succeeded, nothing to load
  no_data_msg <- paste0(
    "No data returned from API for window ",
    etl_window$start_time,
    " to ",
    etl_window$end_time
  )
  cat(no_data_msg, "— nothing to load. Exiting gracefully.\n")
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = as.numeric(difftime(Sys.time(), task_start, units = "secs")),
    status = "NO_DATA",
    message = no_data_msg
  )
  cond <- structure(
    class = c("no_data_condition", "condition"),
    list(message = no_data_msg)
  )
  stop(cond)
}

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

# dbRemoveTable(con, TARGET_TABLE)
if (is.null(etl_error) && !dbExistsTable(con, TARGET_TABLE)) {
  sql <- glue::glue(
    "CREATE TABLE
    {SCHEMA_NAME}.{TABLE_NAME}
    (
    client_project_type                    VARCHAR(100)  NULL,
    csf_ytdworkcomplete                    VARCHAR(25)   NULL,
    csf_wsiregion                          VARCHAR(50)   NULL,
    csf_workcomplete                       VARCHAR(25)   NULL,
    csf_transaction_flag                   VARCHAR(5)    NULL,
    csf_totalforecastfinalcost             VARCHAR(25)   NULL,
    csf_source_system                      VARCHAR(10)   NULL,
    csf_source_account_name                VARCHAR(255)  NULL,
    csf_servicetype                        VARCHAR(50)   NULL,
    csf_proposeduseagreement               VARCHAR(20)   NULL,
    csf_projecttype                        VARCHAR(25)   NULL,
    csf_projectsubtype                     VARCHAR(20)   NULL,
    csf_programtype                        VARCHAR(50)   NULL,
    csf_previouslyreportedcurrentfyytdvowcomplete VARCHAR(25) NULL,
    csf_pmosource                          VARCHAR(30)   NULL,
    csf_pjmfeepercentage                   VARCHAR(20)   NULL,
    csf_percentcomplete                    INT           NULL,
    csf_partitionid                        INT           NULL,
    csf_modifieddatetime                   VARCHAR(30)   NULL,
    csf_ministryparentorg                  VARCHAR(100)  NULL,
    csf_migratedprojectid                  VARCHAR(150)  NULL,
    csf_md5_hash                           CHAR(32)      NULL,
    csf_leaseid                            VARCHAR(30)   NULL,
    csf_identifiedproject                  VARCHAR(50)   NULL,
    csf_id                                 INT           NULL,
    csf_fundingtype                        VARCHAR(20)   NULL,
    csf_fundingsource                      VARCHAR(20)   NULL,
    csf_estimatetype                       VARCHAR(20)   NULL,
    csf_edp_last_updated_timestamp         VARCHAR(30)   NULL,
    csf_domainpartitionid                  INT           NULL,
    csf_createddatetime                    VARCHAR(30)   NULL,
    csf_complexity                         VARCHAR(20)   NULL,
    csf_clientrecoverable                  VARCHAR(50)   NULL,
    csf_chargeaction                       VARCHAR(10)   NULL,
    csf_branchchildorg                     VARCHAR(100)  NULL,
    csf_aresnumber                         VARCHAR(30)   NULL,
    csf_agreementnumber                    VARCHAR(100)  NULL,
    source_record_hash                     CHAR(32)      NULL,
    charter_approved_offline_f             VARCHAR(5)    NULL,
    bypass_online_client_approval_f        VARCHAR(5)    NULL,
    internal_engagement_letter_executed_f  VARCHAR(5)    NULL,
    edp_delete_f                           VARCHAR(5)    NULL,
    risks_assumptions_constraints          VARCHAR(1000) NULL,
    client_additional_dataset              VARCHAR(255)  NULL,
    client_additional_attrib               VARCHAR(MAX)  NULL,
    is_active                              VARCHAR(5)    NULL,
    transaction_manager_id                 VARCHAR(100)  NULL,
    client_project_status                  VARCHAR(100)  NULL,
    source_client_name                     VARCHAR(25)   NULL,
    client_skey                            INT           NULL,
    parent_project_id                      VARCHAR(100)  NULL,
    ownership_type                         VARCHAR(50)   NULL,
    source_modified_ts                     VARCHAR(30)   NULL,
    source_created_ts                      VARCHAR(30)   NULL,
    source_unique_id                       VARCHAR(20)   NULL,
    source_system_code                     VARCHAR(20)   NULL,
    edp_update_ts                          VARCHAR(30)   NULL,
    edp_update_by                          VARCHAR(20)   NULL,
    source_partition_id                    INT           NULL,
    line_of_business                       VARCHAR(100)  NULL,
    client_branch_name                     VARCHAR(255)  NULL,
    affiliated_sites                       VARCHAR(255)  NULL,
    ssd_fm_requestor_name                  VARCHAR(255)  NULL,
    project_created_date                   VARCHAR(30)   NULL,
    facility_cost_center                   VARCHAR(100)  NULL,
    project_category                       VARCHAR(100)  NULL,
    project_cancelled_year                 VARCHAR(20)   NULL,
    project_cancelled_month                VARCHAR(20)   NULL,
    program                                VARCHAR(100)  NULL,
    priority_level                         VARCHAR(100)  NULL,
    plan_on_type_of_project                VARCHAR(255)  NULL,
    planned_project                        VARCHAR(50)   NULL,
    plan_year                              VARCHAR(20)   NULL,
    plan_month                             VARCHAR(20)   NULL,
    pjm_fm                                 VARCHAR(255)  NULL,
    primary_use                            VARCHAR(100)  NULL,
    sub_industry_type                      VARCHAR(50)   NULL,
    risk_status                            VARCHAR(10)   NULL,
    schedule_health                        VARCHAR(10)   NULL,
    budget_health                          VARCHAR(10)   NULL,
    overall_project_health                 VARCHAR(10)   NULL,
    project_id                             INT           NULL,
    owner_id                               VARCHAR(100)  NULL,
    client_industry                        VARCHAR(30)   NULL,
    client_section                         VARCHAR(255)  NULL,
    client_project_number                  VARCHAR(25)   NULL,
    client_po_for_services                 VARCHAR(255)  NULL,
    client_po_for_fees                     VARCHAR(255)  NULL,
    cbre_organization                      VARCHAR(20)   NULL,
    cbre_contract_number                   VARCHAR(255)  NULL,
    cbre_project_number                    VARCHAR(255)  NULL,
    cbre_operating_model                   VARCHAR(20)   NULL,
    land_lord_building                     VARCHAR(255)  NULL,
    sector                                 VARCHAR(255)  NULL,
    project_complexity                     VARCHAR(255)  NULL,
    peoplesoft_number                      VARCHAR(255)  NULL,
    transaction_project_number             VARCHAR(255)  NULL,
    lease_number                           VARCHAR(255)  NULL,
    project_area                           VARCHAR(255)  NULL,
    asset_type                             VARCHAR(255)  NULL,
    po_number                              VARCHAR(255)  NULL,
    car_number                             VARCHAR(255)  NULL,
    car_status                             VARCHAR(255)  NULL,
    project_comment                        VARCHAR(MAX)  NULL,
    legal_entity                           VARCHAR(255)  NULL,
    project_type                           VARCHAR(25)   NULL,
    project_currency                       VARCHAR(10)   NULL,
    scope_desc                             VARCHAR(MAX)  NULL,
    project_number                         VARCHAR(20)   NULL,
    project_name                           VARCHAR(200)  NULL,
    it_required                            VARCHAR(50)   NULL,
    metric_tracking                        VARCHAR(50)   NULL,
    service_line_lead                      VARCHAR(255)  NULL,
    business_unit_level_3                  VARCHAR(255)  NULL,
    business_unit_level_2                  VARCHAR(255)  NULL,
    business_unit_level_1                  VARCHAR(255)  NULL,
    metro_planning                         VARCHAR(255)  NULL,
    construction_level                     VARCHAR(255)  NULL,
    furniture_type                         VARCHAR(255)  NULL,
    delivery_account                       VARCHAR(100)  NULL,
    project_quality                        VARCHAR(200)  NULL,
    project_management_deliverables        VARCHAR(500)  NULL,
    project_decision_framework             VARCHAR(500)  NULL,
    communications                         VARCHAR(1000) NULL,
    core_project_team                      VARCHAR(MAX)  NULL,
    project_schedule                       VARCHAR(1000) NULL,
    project_budget                         VARCHAR(1000) NULL,
    project_scope                          VARCHAR(MAX)  NULL,
    project_objective                      VARCHAR(MAX)  NULL,
    project_skey                           INT           NOT NULL,
    standard_project_type                  VARCHAR(50)   NULL,
    fusion_director_response               VARCHAR(255)  NULL,
    qualify_for_fusion_f                   VARCHAR(5)    NULL,
    fusion_director_response_status        VARCHAR(20)   NULL,
    fusion_explanation                     VARCHAR(255)  NULL,
    fusion_project_type                    VARCHAR(50)   NULL,
    csf_livelinkurl                        VARCHAR(500)  NULL,
    risk_comments                          VARCHAR(MAX)  NULL,
    schedule_comments                      VARCHAR(MAX)  NULL,
    budget_comments                        VARCHAR(MAX)  NULL,
    csf_scopehealthcomments                VARCHAR(2000) NULL,
    csf_projectadministrationnotes         VARCHAR(MAX)  NULL,
    csf_rpdlaborrecoverypercent            VARCHAR(20)   NULL,
    csf_scopehealth                        VARCHAR(10)   NULL,
    csf_clientbillingstatus                VARCHAR(50)   NULL,
    record_type                            VARCHAR(20)   NULL,
    fusion_enabled_f                       VARCHAR(5)    NULL,
    confidential_f                         VARCHAR(50)   NULL,
    csf_fyclosed                           VARCHAR(10)   NULL,
    csf_greenhousegassavings               VARCHAR(255)  NULL,
    csf_capitalplanningreference           VARCHAR(1000) NULL,
    csf_energysavings                      VARCHAR(255)  NULL,
    csf_revenuerecovery                    VARCHAR(255)  NULL,
    csf_sustainabilityreference            VARCHAR(255)  NULL,
    csf_accountingnotes                    VARCHAR(50)   NULL,
    csf_psrapplicable                      VARCHAR(10)   NULL,
    csf_erprojectcategory                  VARCHAR(50)   NULL,
    edp_create_ts                          VARCHAR(30)   NULL,
    csf_parentprojectnumber                VARCHAR(25)   NULL,
    csf_gl2                                VARCHAR(50)   NULL,
    row_hash                               CHAR(32)      NOT NULL,
    bronze_batch_id                        BIGINT        NOT NULL,
    bronze_load_ts                         DATETIME2(0)  NOT NULL,
    CONSTRAINT PK_bronze_pjm_dim_project PRIMARY KEY CLUSTERED ({PRIMARY_KEY}, bronze_load_ts)
    );"
  )
  dbExecute(con, sql)
}

# Hash and Classify Data ####
if (is.null(etl_error)) {
  tryCatch(
    {
      data <- raw_data |>
        purrr::pluck("data")

      tracked_cols <- get_tracked_cols(data, EXCLUDED_FROM_HASH)

      hashed <- data |>
        add_row_hash(PRIMARY_KEY, tracked_cols) |>
        mutate(
          bronze_load_ts = as.POSIXct(task_start, tz = "UTC"),
          bronze_batch_id = BATCH_ID
        )

      classified_data <- classify_incoming(
        hashed,
        con,
        SCHEMA_NAME,
        TABLE_NAME,
        PRIMARY_KEY
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "hash_classify",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# Check for Existing Data not in current API pull ####
if (is.null(etl_error) && CHECK_MISSING) {
  tryCatch(
    {
      missing <- find_missing_from_pull(
        hashed,
        con,
        SCHEMA_NAME,
        TABLE_NAME,
        PRIMARY_KEY,
        status_col = STATUS_VALUE,
        task_start,
        BATCH_ID
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "find_missing",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# Apply Gate Hash ####
if (is.null(etl_error)) {
  tryCatch(
    {
      log_row <- apply_hash_gate(
        con,
        classified_data,
        TARGET_TABLE,
        API_NAME,
        CBRE_TABLE_NAME,
        BATCH_ID,
        task_start,
        ETL_STATUS
      )

      if (!CHECK_MISSING) {
        audit_row <- log_row |>
          mutate(
            Missing = 0,
            Duration = round(
              (interval(task_start, Sys.time()) / dseconds()),
              digits = 2
            )
          )
      } else {
        audit_row <- log_row |>
          mutate(
            Missing = nrow(missing),
            Duration = round(
              (interval(task_start, Sys.time()) / dseconds()),
              digits = 2
            )
          )
      }
      DBI::dbAppendTable(con, AUDIT_TABLE, audit_row)

      cat(
        "ETL complete — Audit Row Written:",
        audit_row$New,
        " new, ",
        audit_row$Changed,
        " changed, and ",
        audit_row$Unchanged,
        " unchanged.",
        "\n"
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "apply_hash_gate",
        condition = e
      )
      etl_error <<- e
    }
  )
}

task_end <- Sys.time()
task_duration <- interval(task_start, task_end) / dseconds()

if (is.null(etl_error)) {
  if(!CHECK_MISSING) {
    log_daily_etl_run(
      api_name = API_NAME,
      script_name = SCRIPT_NAME,
      table_name = TABLE_NAME,
      duration = task_duration,
      status = "SUCCESS",
      n_inserted = audit_row$New,
      n_updated = audit_row$Changed,
      n_deleted = 0,
      message = "ETL completed successfully"
    )
  } else {
    log_daily_etl_run(
      api_name = API_NAME,
      script_name = SCRIPT_NAME,
      table_name = TABLE_NAME,
      duration = task_duration,
      status = "SUCCESS",
      n_inserted = audit_row$New,
      n_updated = audit_row$Changed,
      n_deleted = nrow(missing),
      message = "ETL completed successfully"
    )
  }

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

