# For server logging
# Begin timer
task_start <- Sys.time()

# Set necessary variables
etl_status <- "PROD"
sql_server <- if (etl_status == "PROD") {
  "dynamo.idir.bcgov\\CA_PRD"
} else {
  "windfarm.idir.bcgov\\CA_TST"
}
db_name <- "BuildingIntelligence"
schema_name <- "Jira"
dry_run <- FALSE # TRUE = preview only, nothing written to SQL

# Connect to SQL database
con <- dbConnect(
  odbc(),
  driver = "ODBC Driver 17 for SQL Server",
  server = sql_server,
  database = db_name,
  Trusted_Connection = "Yes"
)

dashboard_id <- "EMS"
target_table <- DBI::Id(schema = schema_name, table = dashboard_id)
temp_table <- paste0("#", dashboard_id, "Temp")
api_name <- "Jira"
script_name <- "PROD_Jira_EMS"

# Setup API parameters ####
expand_opts <- c("names", "fields")
max_results <- 100

# EMS is small, so a dry run (and the first load) can take everything.
# For the first real load, temporarily hardcode an early date instead of the window.
if (dry_run) {
  start_time <- etl_window$jira_start_time
} else {
  start_time <- etl_window$jira_start_time
}

# Issues Loop ####
data <- call_jira_api(
  api_name,
  script_name,
  dashboard_id,
  query_url,
  expand_opts,
  max_results,
  token_string,
  start_time
)

if (length(data$issues) == 0) {
  # API succeeded, nothing to load
  no_data_msg <- paste0(
    "No data returned from API for window ",
    start_time,
    " to ",
    format(Sys.time(), tz = "UTC"),
    " UTC"
  )

  cat(no_data_msg, "— nothing to load. Exiting gracefully.\n")

  log_daily_etl_run(
    api_name = api_name,
    script_name = script_name,
    table_name = dashboard_id,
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

# Helper functions ####
parse_jira_dt <- function(x) {
  as.POSIXct(x, tz = "UTC", format = "%Y-%m-%dT%H:%M:%OS%z")
}

# Convert Jira's rich-text (Atlassian Document Format) to plain text
adf_to_text <- function(node) {
  if (is.null(node)) {
    return(NA_character_)
  }
  if (is.character(node)) {
    return(paste(node, collapse = ""))
  }
  type <- node$type
  if (is.null(type)) {
    return("")
  }

  # Leaf nodes (no children to read)
  if (identical(type, "text")) {
    return(node$text %||% "")
  }
  if (identical(type, "hardBreak")) {
    return("\n")
  }
  if (identical(type, "mention")) {
    return(node$attrs$text %||% "")
  }
  if (identical(type, "emoji")) {
    # plain-text name (e.g. ":thumbsup:") rather than the emoji character
    return(node$attrs$shortName %||% "")
  }
  if (identical(type, "status")) {
    return(node$attrs$text %||% "")
  }
  # Smart links: keep the issue key if there is one, otherwise the URL
  if (type %in% c("inlineCard", "blockCard", "embedCard")) {
    url <- node$attrs$url %||% ""
    key <- regmatches(url, regexpr("[A-Z][A-Z0-9]+-[0-9]+", url))
    return(if (length(key) > 0) key else url)
  }
  # Images / files: mark that an attachment was here
  if (identical(type, "media")) {
    return(paste0("[", node$attrs$alt %||% "attachment", "]"))
  }

  # Container nodes: read the children first
  kids <- purrr::map_chr(node$content %||% list(), adf_to_text)

  # Tables: one line per row, cells separated by " | "
  if (type %in% c("tableCell", "tableHeader")) {
    cell <- gsub("\\s*\n\\s*", " ", trimws(paste(kids, collapse = "")))
    return(paste0(cell, " | "))
  }
  if (identical(type, "tableRow")) {
    return(paste0(sub(" \\| $", "", paste(kids, collapse = "")), "\n"))
  }

  out <- paste(kids, collapse = "")
  if (type %in% c("paragraph", "heading", "listItem", "codeBlock")) {
    out <- paste0(out, "\n")
  }
  out
}

# Rich-text column -> plain text (NA where the field is empty on that issue)
adf_col <- function(col) {
  purrr::map_chr(col, \(x) {
    if (is.list(x)) trimws(adf_to_text(x)) else NA_character_
  })
}

# Wrangling ####
tryCatch(
  {
    field_names <- data |>
      purrr::pluck("names") |>
      tibble::enframe() |>
      safe_hoist(value, Value = 1L) |>
      group_by(Value) |>
      mutate(
        row_name = row_number(),
        row_count = n()
      ) |>
      mutate(
        Value = case_when(
          row_count > 1 ~ paste0(Value, "-", row_name),
          .default = Value
        )
      ) |>
      select(-c(row_name, row_count)) |>
      tibble::deframe()

    tmp <- data |>
      purrr::pluck("issues") |>
      tibble::enframe() |>
      tidyr::unnest_wider(value) |>
      tidyr::unnest_wider(fields) |>
      plyr::rename(field_names) |>
      rename_with(~ gsub(" ", "", .))

    required_cols <- c(
      "Parent",
      "TypeofFinding",
      "TypeofAction",
      "CategoryAssessment",
      "FindingStatus"
    )

    for (col in required_cols) {
      if (!col %in% names(tmp)) {
        tmp[[col]] <- NA
      }
    }

    Issues <- tmp |>
      select(
        IssueKey = key,
        IssueType,
        Parent,
        Status,
        Resolution,
        Created,
        Updated,
        Resolved,
        Assignee,
        Reporter,
        RequestedBy,
        Summary,
        Standard,
        ISO14001 = `ISO14001StandardRequirement(s)`,
        ISO45001 = `ISO45001StandardRequirement(s)`,
        Division,
        InfTeam = `INFDivision/Branch`,
        AssessmentTitle,
        AssessmentDate,
        CategoryAssessment,
        FindingTitle,
        FindingStatus,
        TypeOfFinding = TypeofFinding,
        FindingDescription,
        FindingRecommendation,
        FindingProgressStatus,
        NeedsRootCauseEvaluation = `Doesthisfindingneedrootcauseevaluation?`,
        UnderlyingCause = `Underlyingcause-Askthewhyquestions`,
        NeedsEffectivenessReview = `Doesthisclosedfindingneedaneffectivenessverificationreview?`,
        ExternalAuditorComments,
        InternalAuditorStatusComments,
        InternalAuditorStatusRecommendation,
        ActionTitle,
        TypeOfAction = TypeofAction,
        ActionStatus,
        ActionDescription,
        ActionProgressStatus,
        ActionsTaken = `Action(s)Taken`,
        ActionDueDate,
        ActionCompletionDate,
        ActionClosedDate
      )

    Issues <- Issues |>
      safe_hoist(IssueType, IssueType = "name", .remove = FALSE) |>
      safe_hoist(Parent, ParentKey = "key", .remove = FALSE) |>
      safe_hoist(Status, Status = "name", .remove = FALSE) |>
      safe_hoist(Resolution, Resolution = "name", .remove = FALSE) |>
      safe_hoist(Assignee, Assignee = "displayName", .remove = FALSE) |>
      safe_hoist(Reporter, Reporter = "displayName", .remove = FALSE) |>
      safe_hoist(RequestedBy, RequestedBy = "value", .remove = FALSE) |>
      safe_hoist(Standard, Standard = "value", .remove = FALSE) |>
      safe_hoist(
        CategoryAssessment,
        CategoryAssessment = "value",
        .remove = FALSE
      ) |>
      safe_hoist(FindingStatus, FindingStatus = "value", .remove = FALSE) |>
      safe_hoist(TypeOfFinding, TypeOfFinding = "value", .remove = FALSE) |>
      safe_hoist(
        NeedsRootCauseEvaluation,
        NeedsRootCauseEvaluation = "value",
        .remove = FALSE
      ) |>
      safe_hoist(
        NeedsEffectivenessReview,
        NeedsEffectivenessReview = "value",
        .remove = FALSE
      ) |>
      safe_hoist(TypeOfAction, TypeOfAction = "value", .remove = FALSE) |>
      safe_hoist(ActionStatus, ActionStatus = "value", .remove = FALSE) |>
      safe_hoist(InfTeam, InfBranch = list("child", "value"), .remove = FALSE) |>
      safe_hoist(InfTeam, InfDivision = "value", .remove = FALSE) |>
      safe_hoist(
        ISO14001,
        ISO14001Detail = list("child", "value"),
        .remove = FALSE
      ) |>
      safe_hoist(ISO14001, ISO14001 = "value", .remove = FALSE) |>
      safe_hoist(ISO45001, ISO45001 = "value", .remove = FALSE) |>
      mutate(
        across(
          c(
            FindingDescription,
            FindingRecommendation,
            FindingProgressStatus,
            UnderlyingCause,
            ExternalAuditorComments,
            InternalAuditorStatusComments,
            InternalAuditorStatusRecommendation,
            ActionDescription,
            ActionProgressStatus,
            ActionsTaken
          ),
          adf_col
        )
      ) |>
      mutate(
        across(c(Created, Updated, Resolved), parse_jira_dt),
        across(
          c(
            AssessmentDate,
            ActionDueDate,
            ActionCompletionDate,
            ActionClosedDate
          ),
          \(x) as.Date(x, format = "%Y-%m-%d")
        ),
        RefreshDate = Sys.time()
      ) |>
      select(
        RefreshDate,
        IssueKey,
        IssueType,
        ParentKey,
        Status,
        Resolution,
        Created,
        Updated,
        Resolved,
        Assignee,
        Reporter,
        RequestedBy,
        Summary,
        Standard,
        ISO14001,
        ISO14001Detail,
        ISO45001,
        Division,
        InfDivision,
        InfBranch,
        AssessmentTitle,
        AssessmentDate,
        CategoryAssessment,
        FindingTitle,
        FindingStatus,
        TypeOfFinding,
        FindingDescription,
        FindingRecommendation,
        FindingProgressStatus,
        NeedsRootCauseEvaluation,
        UnderlyingCause,
        NeedsEffectivenessReview,
        ExternalAuditorComments,
        InternalAuditorStatusComments,
        InternalAuditorStatusRecommendation,
        ActionTitle,
        TypeOfAction,
        ActionStatus,
        ActionDescription,
        ActionProgressStatus,
        ActionsTaken,
        ActionDueDate,
        ActionCompletionDate,
        ActionClosedDate
      )
  },
  error = function(e) {
    log_daily_etl_run(
      api_name = api_name,
      script_name = script_name,
      table_name = dashboard_id,
      status = "FAILURE",
      message = paste0(
        "Data wrangling failure: ",
        substr(conditionMessage(e), 1, 500)
      )
    )
    stop(e) # rethrow so Task Scheduler/Nagios still flags it
  }
)

# Dry run preview ####
if (dry_run) {
  cat("DRY RUN:", nrow(Issues), "rows,", ncol(Issues), "columns\n")
  str(Issues)
  View(Issues)

  # Hierarchy checks: expect Task -> Epic and Sub-task -> Task
  print(count(Issues, IssueType))
  print(
    Issues |>
      left_join(
        select(Issues, ParentKey = IssueKey, ParentType = IssueType),
        by = "ParentKey"
      ) |>
      count(IssueType, ParentType)
  )

  stop("Dry run finished. Nothing was written to the database.")
}

# Start database transaction ####
full_target <- paste0(schema_name, ".", dashboard_id)

col_defs <- "
  RefreshDate                          DATETIME2(3)    NOT NULL,
  IssueKey                             NVARCHAR(25)    NOT NULL,
  IssueType                            NVARCHAR(100)   NULL,
  ParentKey                            NVARCHAR(25)    NULL,
  Status                               NVARCHAR(100)   NULL,
  Resolution                           NVARCHAR(100)   NULL,
  Created                              DATETIME2(3)    NULL,
  Updated                              DATETIME2(3)    NULL,
  Resolved                             DATETIME2(3)    NULL,
  Assignee                             NVARCHAR(100)   NULL,
  Reporter                             NVARCHAR(100)   NULL,
  RequestedBy                          NVARCHAR(250)   NULL,
  Summary                              NVARCHAR(1000)  NULL,
  Standard                             NVARCHAR(250)   NULL,
  ISO14001                             NVARCHAR(250)   NULL,
  ISO14001Detail                       NVARCHAR(250)   NULL,
  ISO45001                             NVARCHAR(250)   NULL,
  Division                             NVARCHAR(250)   NULL,
  InfDivision                          NVARCHAR(250)   NULL,
  InfBranch                            NVARCHAR(250)   NULL,
  AssessmentTitle                      NVARCHAR(500)   NULL,
  AssessmentDate                       DATE            NULL,
  CategoryAssessment                   NVARCHAR(250)   NULL,
  FindingTitle                         NVARCHAR(500)   NULL,
  FindingStatus                        NVARCHAR(250)   NULL,
  TypeOfFinding                        NVARCHAR(250)   NULL,
  FindingDescription                   NVARCHAR(MAX)   NULL,
  FindingRecommendation                NVARCHAR(MAX)   NULL,
  FindingProgressStatus                NVARCHAR(MAX)   NULL,
  NeedsRootCauseEvaluation             NVARCHAR(50)    NULL,
  UnderlyingCause                      NVARCHAR(MAX)   NULL,
  NeedsEffectivenessReview             NVARCHAR(50)    NULL,
  ExternalAuditorComments              NVARCHAR(MAX)   NULL,
  InternalAuditorStatusComments        NVARCHAR(MAX)   NULL,
  InternalAuditorStatusRecommendation  NVARCHAR(MAX)   NULL,
  ActionTitle                          NVARCHAR(500)   NULL,
  TypeOfAction                         NVARCHAR(250)   NULL,
  ActionStatus                         NVARCHAR(250)   NULL,
  ActionDescription                    NVARCHAR(MAX)   NULL,
  ActionProgressStatus                 NVARCHAR(MAX)   NULL,
  ActionsTaken                         NVARCHAR(MAX)   NULL,
  ActionDueDate                        DATE            NULL,
  ActionCompletionDate                 DATE            NULL,
  ActionClosedDate                     DATE            NULL
"

if (!dbExistsTable(con, target_table)) {
  dbExecute(con, paste0("CREATE TABLE ", full_target, " (", col_defs, ");"))
}

etl_error <- NULL

# Control database transaction to ensure all steps done together or not at all
dbBegin(con)

# Begin error handling and rollback of transaction on failure
tryCatch(
  {
    if (dbExistsTable(con, temp_table)) {
      dbRemoveTable(con, temp_table)
    }

    # Create temp table to hold new data
    dbExecute(con, paste0("CREATE TABLE ", temp_table, " (", col_defs, ");"))

    # Write into temp table the current Issues
    dbWriteTable(
      con,
      name = temp_table,
      value = Issues,
      append = TRUE,
      overwrite = FALSE
    )

    # Guard: catch duplicate keys in source data before touching target
    dup_count <- dbGetQuery(
      con,
      paste0(
        "SELECT COUNT(*) AS n FROM (SELECT IssueKey FROM ",
        temp_table,
        " GROUP BY IssueKey HAVING COUNT(*) > 1) dupes;"
      )
    )$n

    if (dup_count > 0) {
      stop(paste0(
        "Duplicate IssueKey values detected (",
        dup_count,
        " keys). Rolling back."
      ))
    }

    # Update existing rows
    non_key_cols <- setdiff(names(Issues), "IssueKey")
    set_clause <- paste0(
      "tgt.",
      non_key_cols,
      " = src.",
      non_key_cols,
      collapse = ",\n"
    )

    n_updated <- dbExecute(
      con,
      paste0(
        "UPDATE tgt SET ",
        set_clause,
        " FROM ",
        full_target,
        " tgt INNER JOIN ",
        temp_table,
        " src ON tgt.IssueKey = src.IssueKey;"
      )
    )

    # Insert new rows
    all_cols <- paste(names(Issues), collapse = ", ")
    src_cols <- paste0("src.", names(Issues), collapse = ", ")

    n_inserted <- dbExecute(
      con,
      paste0(
        "INSERT INTO ",
        full_target,
        " (",
        all_cols,
        ") SELECT ",
        src_cols,
        " FROM ",
        temp_table,
        " src LEFT JOIN ",
        full_target,
        " tgt ON tgt.IssueKey = src.IssueKey WHERE tgt.IssueKey IS NULL;"
      )
    )

    # Complete the transaction
    dbCommit(con)

    # Hoist counts to outer scope for logging
    n_updated <<- n_updated
    n_inserted <<- n_inserted

    cat(
      script_name,
      " ETL complete — updated:",
      n_updated,
      "| inserted:",
      n_inserted,
      "\n"
    )
    # rollback transaction on fail, completion of error handling
  },
  error = function(e) {
    dbRollback(con)
    etl_error <<- e
  }
)

task_end <- Sys.time()
task_duration <- interval(task_start, task_end) / dseconds()

if (is.null(etl_error)) {
  log_daily_etl_run(
    api_name = api_name,
    script_name = script_name,
    table_name = dashboard_id,
    duration = task_duration,
    status = "SUCCESS",
    n_inserted = n_inserted,
    n_updated = n_updated,
    n_deleted = NA,
    message = "ETL completed successfully"
  )
} else {
  log_daily_etl_run(
    api_name = api_name,
    script_name = script_name,
    table_name = dashboard_id,
    status = "FAILURE",
    message = substr(etl_error$message, 1, 500)
  )
  stop(etl_error)
}
