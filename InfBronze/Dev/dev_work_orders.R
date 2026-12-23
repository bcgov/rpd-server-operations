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
SCHEMA_NAME <- "InfBronze"
TABLE_NAME <- "fm_fact_workorder"
CBRE_TABLE_NAME <- "fm_fact_workorder_vw"
PRIMARY_KEY <- "workorder_skey"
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
  "workorder_skey", # natural key itself — not a "value" to hash
  "source_record_hash",
  "edp_update_ts",
  "edp_update_by"
)


# dbRemoveTable(con, TARGET_TABLE)
if (is.null(etl_error) && !dbExistsTable(con, TARGET_TABLE)) {
  sql <- glue::glue(
    "CREATE TABLE
    {SCHEMA_NAME}.{TABLE_NAME}
    (
      estimated_completion_date_ts                  VARCHAR(30)   NULL,
      parent_workorder_skey                         INT           NULL,
      source_created_ts                             VARCHAR(30)   NULL,
      source_created_by                             VARCHAR(50)   NULL,
      status_code_desc                              VARCHAR(100)  NULL,
      actual_cost                                   VARCHAR(50)   NULL,
      client_purchase_order                         VARCHAR(100)  NULL,
      employee_cost_center                          VARCHAR(50)   NULL,
      jcistatutory_f                                VARCHAR(10)   NULL,
      edp_update_by                                 VARCHAR(50)   NULL,
      edp_update_ts                                 VARCHAR(30)   NULL,
      source_system_code                            VARCHAR(50)   NULL,
      source_unique_id                              VARCHAR(50)   NULL,
      source_client_name                            VARCHAR(100)  NULL,
      client_skey                                   INT           NULL,
      edp_delete_f                                  VARCHAR(10)   NULL,
      status_code                                   VARCHAR(50)   NULL,
      activity_desc                                 VARCHAR(1500) NULL,
      activity_name                                 VARCHAR(1500) NULL,
      asset_sub_category_code_desc                  VARCHAR(100)  NULL,
      asset_sub_category_code                       VARCHAR(50)   NULL,
      asset_category_code_desc                      VARCHAR(100)  NULL,
      asset_category_code                           VARCHAR(50)   NULL,
      actual_arrival_ts                             VARCHAR(30)   NULL,
      actual_completed_ts                           VARCHAR(30)   NULL,
      target_completed_ts                           VARCHAR(30)   NULL,
      actual_start_ts                               VARCHAR(30)   NULL,
      target_start_ts                               VARCHAR(30)   NULL,
      due_date_ts                                   VARCHAR(30)   NULL,
      scheduled_total_duration                      VARCHAR(50)   NULL,
      scheduled_labor_hours_duration                VARCHAR(50)   NULL,
      scheduled_finish_ts                           VARCHAR(30)   NULL,
      scheduled_start_ts                            VARCHAR(30)   NULL,
      first_sent_to_provider_ts                     VARCHAR(30)   NULL,
      first_assigned_ts                             VARCHAR(30)   NULL,
      total_labor_logged_hours                      VARCHAR(50)   NULL,
      completion_notes                              VARCHAR(1000) NULL,
      created_by_user                               VARCHAR(50)   NULL,
      generated_by_system                           VARCHAR(50)   NULL,
      repair_code_desc                              VARCHAR(100)  NULL,
      maintenance_skey                              INT           NULL,
      worker_skey                                   INT           NULL,
      property_skey                                 INT           NULL,
      equipment_skey                                INT           NULL,
      vendor_skey                                   INT           NULL,
      workorder_creation_date_ts                    VARCHAR(30)   NULL,
      workorder_dispatched_date_ts                  VARCHAR(30)   NULL,
      estimated_response_date_ts                    VARCHAR(30)   NULL,
      actual_response_date_ts                       VARCHAR(30)   NULL,
      workorder_number                              VARCHAR(50)   NULL,
      actual_completion_date_ts                     VARCHAR(30)   NULL,
      estimated_wrench_time                         VARCHAR(50)   NULL,
      actual_wrench_time                            VARCHAR(50)   NULL,
      workorder_desc                                VARCHAR(1500) NULL,
      workorder_comments                            VARCHAR(1000) NULL,
      priority_code                                 VARCHAR(50)   NULL,
      priority_code_desc                            VARCHAR(100)  NULL,
      type_code                                     VARCHAR(50)   NULL,
      type_code_desc                                VARCHAR(100)  NULL,
      category_code                                 VARCHAR(50)   NULL,
      category_code_desc                            VARCHAR(100)  NULL,
      sub_category_code                             VARCHAR(50)   NULL,
      sub_category_code_desc                        VARCHAR(100)  NULL,
      repair_category_code                          VARCHAR(50)   NULL,
      repair_category_code_desc                     VARCHAR(100)  NULL,
      repair_code                                   VARCHAR(50)   NULL,
      vendor_site_skey                              INT           NULL,
      customer_order_number                         VARCHAR(100)  NULL,
      source_record_hash                            CHAR(32)      NULL,
      client_additional_dataset                     VARCHAR(100)  NULL,
      client_additional_attrib                      VARCHAR(100)  NULL,
      assigned_name                                 VARCHAR(100)  NULL,
      reference_08                                  VARCHAR(50)   NULL,
      reference_07                                  VARCHAR(50)   NULL,
      reference_06                                  VARCHAR(50)   NULL,
      reference_05                                  VARCHAR(50)   NULL,
      reference_04                                  VARCHAR(50)   NULL,
      reference_03                                  VARCHAR(50)   NULL,
      reference_02                                  VARCHAR(50)   NULL,
      reference_01                                  VARCHAR(50)   NULL,
      time_zone                                     VARCHAR(50)   NULL,
      bid_amount                                    VARCHAR(50)   NULL,
      problem_code_skey                             INT           NULL,
      caller_skey                                   INT           NULL,
      requested_by_type_id                          INT           NULL,
      created_on_behalf_of                          VARCHAR(100)  NULL,
      parent_workorder_number                       VARCHAR(50)   NULL,
      region_skey                                   INT           NULL,
      campus_skey                                   INT           NULL,
      neighbourhood_skey                            INT           NULL,
      business_unit_skey                            INT           NULL,
      parent_workorder_configuration_f              VARCHAR(10)   NULL,
      has_children_f                                VARCHAR(10)   NULL,
      service_request_number                        VARCHAR(100)  NULL,
      is_out_of_scope_f                             VARCHAR(10)   NULL,
      class_code                                    VARCHAR(50)   NULL,
      parent_workorder_relationship_name            VARCHAR(100)  NULL,
      activity_change_date                          VARCHAR(30)   NULL,
      workorder_skey                                INT           NOT NULL,
      activity_status_date                          VARCHAR(30)   NULL,
      property_hierarchy_skey                       INT           NULL,
      local_workorder_creation_date_ts              VARCHAR(30)   NULL,
      local_activity_status_date                    VARCHAR(30)   NULL,
      local_activity_change_date                    VARCHAR(30)   NULL,
      local_actual_response_date_ts                 VARCHAR(30)   NULL,
      local_target_start_ts                         VARCHAR(30)   NULL,
      local_workorder_dispatched_date_ts            VARCHAR(30)   NULL,
      local_first_sent_to_provider_ts               VARCHAR(30)   NULL,
      local_scheduled_finish_ts                     VARCHAR(30)   NULL,
      local_actual_completion_date_ts               VARCHAR(30)   NULL,
      local_target_completed_ts                     VARCHAR(30)   NULL,
      local_estimated_response_date_ts              VARCHAR(30)   NULL,
      local_actual_arrival_ts                       VARCHAR(30)   NULL,
      local_actual_completed_ts                     VARCHAR(30)   NULL,
      local_estimated_completion_date_ts            VARCHAR(30)   NULL,
      local_scheduled_start_ts                      VARCHAR(30)   NULL,
      local_first_assigned_ts                       VARCHAR(30)   NULL,
      local_due_date_ts                             VARCHAR(30)   NULL,
      local_actual_start_ts                         VARCHAR(30)   NULL,
      local_source_created_ts                       VARCHAR(30)   NULL,
      local_currency_skey                           INT           NULL,
      workorder_type_skey                           INT           NULL,
      actual_finish_ts                              VARCHAR(30)   NULL,
      status_code_skey                              INT           NULL,
      maintenance_plan_skey                         INT           NULL,
      repair_code_skey                              INT           NULL,
      equipment_sub_category_skey                   INT           NULL,
      priority_code_skey                            INT           NULL,
      closed_date                                   VARCHAR(30)   NULL,
      history_f                                     VARCHAR(10)   NULL,
      wo_request_id                                 VARCHAR(50)   NULL,
      request_skey                                  INT           NULL,
      cbre_standardized_cost_sub_category_skey      INT           NULL,
      cbre_standardized_workorder_type_code         VARCHAR(50)   NULL,
      service_classification_skey                   INT           NULL,
      cbre_standardized_cost_category_code          VARCHAR(50)   NULL,
      cbre_standardized_workorder_sub_category_skey INT           NULL,
      cbre_standardized_workorder_type_skey         INT           NULL,
      cbre_standardized_workorder_category_code     VARCHAR(50)   NULL,
      cbre_standardized_workorder_sub_category_code VARCHAR(50)   NULL,
      team_skey                                     INT           NULL,
      cbre_standardized_cost_sub_category_code      VARCHAR(50)   NULL,
      cbre_standardized_cost_category_skey          INT           NULL,
      cbre_standardized_workorder_category_skey     INT           NULL,
      budget_reference                              VARCHAR(100)  NULL,
      contract_line_skey                            INT           NULL,
      row_hash                                      CHAR(32)      NOT NULL,
      bronze_batch_id                               BIGINT        NOT NULL,
      bronze_load_ts                                DATETIME2(0)  NOT NULL,
      CONSTRAINT PK_bronze_workorder
        PRIMARY KEY CLUSTERED (workorder_skey, bronze_load_ts)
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
        status_col = "bl_status",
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

# Apply Hash Gate ####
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
