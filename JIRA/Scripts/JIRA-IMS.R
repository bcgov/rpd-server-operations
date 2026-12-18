# For server logging
# Begin timer
task_start <- Sys.time()
etl_error <- NULL

# Set necessary variables
if (is.null(etl_error)) {
  tryCatch(
    {
      etl_status <- "PROD"
      sql_server <- if (etl_status == "PROD") {
        "dynamo.idir.bcgov\\CA_PRD"
      } else {
        "windfarm.idir.bcgov\\CA_TST"
      }
      db_name <- "BuildingIntelligence"
      schema_name <- "Jira"
      dashboard_id <- "IMS"
      api_name <- "Jira"
      script_name <- "PROD_Jira_IMS"
      target_table <- DBI::Id(schema = schema_name, table = dashboard_id)
      temp_table <- paste0("#", dashboard_id, "Temp")
      dry_run <- FALSE # TRUE = preview only, nothing written to SQL
      options(scipen = 999)
    },
    error = function(e) {
      log_etl_error(
        api_name = api_name,
        script_name = script_name,
        table_name = dashboard_id,
        step = "setup_variables",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# Connect to SQL database
if (is.null(etl_error)) {
  tryCatch(
    {
      con <- dbConnect(
      odbc(),
      driver = "ODBC Driver 17 for SQL Server",
      server = sql_server,
      database = db_name,
      Trusted_Connection = "Yes"
      )
    },
    error = function(e) {
      log_etl_error(
        api_name = api_name,
        script_name = script_name,
        table_name = dashboard_id,
        step = "database_connection",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# Make start_time conditional on dry_run
if (dry_run) {
  start_time <- "2026-10-26 00:00"
} else {
  start_time <- etl_window$jira_start_time
}

# Issues Loop ####
if (is.null(etl_error)) {
  tryCatch(
    {
      expand_opts <- c("names", "fields")
      max_results <- 100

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
          etl_window$jira_start_time,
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
        stop(cond) }
      },
      error = function(e) {

        if (inherits(e, "no_data_condition")) {
          stop(e)
        }

        etl_error <<- e

        log_etl_error(
          api_name = api_name,
          script_name = script_name,
          table_name = dashboard_id,
          step = "api_call",
          condition = e
        )
    }
  )
}

# Wrangling ####
if (is.null(etl_error)) {
  tryCatch(
    {
      field_names <- data |>
    purrr::pluck("names") |>
    tibble::enframe() |>
    safe_hoist(value, Value = 1L) |>
    group_by(Value) |>
    mutate(row_name = row_number(), row_count = n()) |>
    mutate(
      Value = case_when(
        row_count > 1 ~ paste0(Value, "-", row_name),
        .default = Value
      )
    ) |>
    select(-c(row_name, row_count)) |>
    tibble::deframe()

  Issues <- data |>
    purrr::pluck("issues") |>
    tibble::enframe() |>
    tidyr::unnest_wider(value) |>
    tidyr::unnest_wider(fields) |>
    plyr::rename(field_names) |>
    rename_with(~ gsub(" ", "", .)) |>
    select(
      Assignee,
      IssueKey = key,
      IssueType,
      RequestType,
      Resolution,
      Reporter,
      Created,
      Updated,
      Resolved,
      Duedate,
      Status,
      StatusCategory = Statuscategory,
      StatusCategoryChanged = Statuscategorychanged,
      InterfaceType,
      InfTeam = `INFDivision/Branch`,
      KahuaRef = `KahuaReference#`,
      RequestParticipants = Requestparticipants,
      Urgency,
      PONumber,
      InvoiceNumber,
      Comment,
      Labels,
      Summary
    ) |>
    safe_hoist(InterfaceType, InterfaceType = "value", .remove = FALSE) |>
    filter(InterfaceType %in% c("D10", "D11")) |>
    safe_hoist(Assignee, Assignee = "displayName", .remove = FALSE) |>
    safe_hoist(IssueType, IssueType = "name", .remove = FALSE) |>
    safe_hoist(
      RequestType,
      RequestType = list("requestType", "name"),
      .remove = FALSE
    ) |>
    safe_hoist(Resolution, Resolution = "name", .remove = FALSE) |>
    safe_hoist(Reporter, Reporter = "displayName", .remove = FALSE) |>
    safe_hoist(StatusCategory, StatusCategory = "name", .remove = FALSE) |>
    safe_hoist(Status, Status = "name", .remove = FALSE) |>
    safe_hoist(InfTeam, InfDivision = "value", .remove = FALSE) |>
    safe_hoist(InfTeam, InfBranch = c("child", "value"), .remove = FALSE) |>
    safe_hoist(Urgency, Urgency = "value", .remove = FALSE) |>
    safe_hoist_all(
      RequestParticipants,
      RequestParticipants = list("displayName"),
      .remove = FALSE
    ) |>
    # Labels are plain strings, so safe_hoist_all can't read them
    mutate(
      Labels = purrr::map_chr(Labels, \(x) {
        n <- unlist(x)
        if (length(n) == 0) NA_character_ else paste(n, collapse = "; ")
      })
    ) |>
    select(-c(InfTeam)) |>
    ensure_columns(c("InfDivision", "InfBranch"))

linked_issues <- purrr::map_dfr(
  data$issues,
  function(issue) {

    if (length(issue$fields$issuelinks) == 0) {
      return(NULL)
    }

    purrr::map_dfr(
      issue$fields$issuelinks,
      function(link) {

        if (!is.null(link$outwardIssue)) {

          related_key <- link$outwardIssue$key
          relationship <- link$type$outward

        } else if (!is.null(link$inwardIssue)) {

          related_key <- link$inwardIssue$key
          relationship <- link$type$inward

        } else {

          related_key <- NA_character_
          relationship <- link$type$name

        }

        tibble(
          IssueKey = issue$key,
          LinkType = link$type$name,
          Direction = relationship,
          RelatedIssueKey = related_key
        )
      }
    )
  }
)

# issues   must have: IssueKey, Assignee, Created, Resolved
# comments must have: IssueKey, Author, Created, IsPublic
# team_members: character vector of names. NULL = "team" is the ticket's Assignee
calc_response_metrics <- function(
    issues,
    comments,
    team_members = NULL,
    public_only = FALSE,
    now = Sys.time()
) {
  stopifnot(
    all(c("IssueKey", "Assignee", "Created", "Resolved") %in% names(issues)),
    all(c("IssueKey", "Author", "Created", "IsPublic") %in% names(comments))
  )

  base <- issues |>
    select(IssueKey, Assignee, IssueCreated = Created, Resolved) |>
    mutate(EndTime = coalesce(Resolved, now))

  # Comments between ticket creation and its end
  ev <- comments |>
    select(IssueKey, Author, Created, IsPublic) |>
    inner_join(base, by = "IssueKey") |>
    filter(Created >= IssueCreated, Created <= EndTime)

  if (public_only) {
    ev <- filter(ev, IsPublic %in% TRUE)
  }

  ev <- ev |>
    mutate(
      Side = if (is.null(team_members)) {
        if_else(!is.na(Assignee) & Author == Assignee, "Team", "External")
      } else {
        if_else(Author %in% team_members, "Team", "External")
      }
    )

  first_or_na <- function(x) {
    if (length(x) == 0) as.POSIXct(NA, tz = "UTC") else min(x)
  }

  first <- ev |>
    group_by(IssueKey) |>
    summarise(
      FirstTeamResp = first_or_na(Created[Side == "Team"]),
      FirstExternalResp = first_or_na(Created[Side == "External"]),
      .groups = "drop"
    )

  # Timeline per ticket: creation (external), each comment, then the end.
  # Each gap is credited to the side of the EARLIER event.
  events <- bind_rows(
    base |>
      transmute(
        IssueKey,
        EventTime = IssueCreated,
        Side = "External",
        Seq = 0L
      ),
    ev |> transmute(IssueKey, EventTime = Created, Side, Seq = 1L),
    base |> transmute(IssueKey, EventTime = EndTime, Side = "End", Seq = 2L)
  ) |>
    arrange(IssueKey, EventTime, Seq) |>
    group_by(IssueKey) |>
    mutate(
      GapDays = as.numeric(difftime(lead(EventTime), EventTime, units = "days"))
    ) |>
    ungroup() |>
    filter(!is.na(GapDays))

  waits <- events |>
    group_by(IssueKey) |>
    summarise(
      WaitingOnTeam_Days = sum(GapDays[Side == "External"]),
      WaitingOnExternal_Days = sum(GapDays[Side == "Team"]),
      .groups = "drop"
    )

  base |>
    select(IssueKey, IssueCreated) |>
    left_join(first, by = "IssueKey") |>
    left_join(waits, by = "IssueKey") |>
    transmute(
      IssueKey,
      FirstRespTeam_Days = as.numeric(
        difftime(FirstTeamResp, IssueCreated, units = "days")
      ),
      FirstRespExternal_Days = as.numeric(
        difftime(FirstExternalResp, IssueCreated, units = "days")
      ),
      WaitingOnTeam_Days,
      WaitingOnExternal_Days
    )
}

# Comments: must run BEFORE the Comment column is dropped below ####
Comments <- Issues |>
  select(IssueKey, Comment) |>
  mutate(Comment = purrr::map(Comment, "comments")) |>
  tidyr::unnest_longer(Comment) |>
  mutate(
    CommentID = purrr::map_chr(Comment, \(x) {
      purrr::pluck(x, "id", .default = NA_character_)
    }),
    Author = purrr::map_chr(Comment, \(x) {
      purrr::pluck(x, "author", "displayName", .default = NA_character_)
    }),
    Created = parse_jira_dt(purrr::map_chr(Comment, \(x) {
      purrr::pluck(x, "created", .default = NA_character_)
    })),
    Updated = parse_jira_dt(purrr::map_chr(Comment, \(x) {
      purrr::pluck(x, "updated", .default = NA_character_)
    })),
    IsPublic = purrr::map_lgl(Comment, \(x) {
      purrr::pluck(x, "jsdPublic", .default = NA)
    }),
    CommentBody = trimws(purrr::map_chr(Comment, \(x) adf_to_text(x$body))),
    RefreshDate = Sys.time()
  ) |>
  select(
    RefreshDate,
    CommentID,
    IssueKey,
    Author,
    Created,
    Updated,
    IsPublic,
    CommentBody
  )

Issues <- Issues |>
  select(-any_of(c("Comment"))) |>
  mutate(
    across(c(Created, Updated, Resolved, StatusCategoryChanged), parse_jira_dt),
    Duedate = as.Date(Duedate, format = "%Y-%m-%d"),
    TimeToCompletion = as.numeric(difftime(Resolved, Created, units = "days")),
    RefreshDate = Sys.time()
  ) |>
  select(
    RefreshDate,
    IssueKey,
    IssueType,
    RequestType,
    Status,
    StatusCategory,
    StatusCategoryChanged,
    Created,
    Updated,
    Resolved,
    Duedate,
    Assignee,
    Reporter,
    RequestParticipants,
    Resolution,
    InterfaceType,
    InfDivision,
    InfBranch,
    KahuaRef,
    Urgency,
    PONumber,
    InvoiceNumber,
    Labels,
    Summary,
    TimeToCompletion
  )

# Response-time metrics ####
Issues <- Issues |>
  left_join(
    calc_response_metrics(
      Issues,
      Comments,
      team_members = NULL,
      public_only = FALSE
    ),
    by = "IssueKey"
  ) |>
  mutate(across(
    c(
      FirstRespTeam_Days,
      FirstRespExternal_Days,
      WaitingOnTeam_Days,
      WaitingOnExternal_Days
    ),
    \(x) round(x, 2)## Remove scientific notation
  ))

Issues <- Issues |>
  mutate(RefreshDate = Sys.time(), .before = everything())
    },
error = function(e) {
  etl_error <<- e

  try(
    log_etl_error(
      api_name = api_name,
      script_name = script_name,
      table_name = dashboard_id,
      step = "data_wrangling",
      condition = e
    ),
    silent = TRUE
  )
}
  )
}

if (dry_run && is.null(etl_error)) {
  cat("DRY RUN:", nrow(Issues), "rows,", ncol(Issues), "columns\n")
  str(Issues)
  print(head(Issues, 20))
  View(Issues)
  print(head(Comments, 20))
  View(Comments)
  cat("Linked Issues:\n")
  print(linked_issues)
  View(linked_issues)
  stop("Dry run finished. Nothing was written to the database.")
}

# Database table setup ####
if (is.null(etl_error)) {
  tryCatch(
    {
      full_target <- paste0(schema_name, ".", dashboard_id)


  col_defs <- "
    RefreshDate            DATETIME2(3)    NOT NULL,
    IssueKey               NVARCHAR(20)    NOT NULL,
    IssueType              NVARCHAR(100)   NULL,
    RequestType            NVARCHAR(100)   NULL,
    Status                 NVARCHAR(100)   NULL,
    StatusCategory         NVARCHAR(100)   NULL,
    StatusCategoryChanged  DATETIME2(3)    NULL,
    Created                DATETIME2(3)    NULL,
    Updated                DATETIME2(3)    NULL,
    Resolved               DATETIME2(3)    NULL,
    Duedate                DATE            NULL,
    Assignee               NVARCHAR(100)   NULL,
    Reporter               NVARCHAR(100)   NULL,
    RequestParticipants    NVARCHAR(1000)  NULL,
    Resolution             NVARCHAR(100)   NULL,
    InterfaceType          NVARCHAR(50)    NULL,
    InfDivision            NVARCHAR(100)   NULL,
    InfBranch              NVARCHAR(100)   NULL,
    KahuaRef               NVARCHAR(100)   NULL,
    Urgency                NVARCHAR(100)   NULL,
    PONumber               NVARCHAR(100)   NULL,
    InvoiceNumber          NVARCHAR(100)   NULL,
    Labels                 NVARCHAR(1000)  NULL,
    Summary                NVARCHAR(1000)  NULL,
    TimeToCompletion       DECIMAL(18,7)   NULL,
    FirstRespTeam_Days      DECIMAL(18,7)   NULL,
    FirstRespExternal_Days  DECIMAL(18,7)   NULL,
    WaitingOnTeam_Days      DECIMAL(18,7)   NULL,
    WaitingOnExternal_Days  DECIMAL(18,7)   NULL
  "

  if (!dbExistsTable(con, target_table)) {
    dbExecute(con, paste0("CREATE TABLE ", full_target, " (", col_defs, ");"))
  }

  # ---- Linked Issues table setup ----

  linked_issues_table <- paste0(dashboard_id, "_LinkedIssues")
  target_table2 <- DBI::Id(schema = schema_name, table = linked_issues_table)
  full_linked_issues <- paste0(schema_name, ".", linked_issues_table)
  temp_linked_issues <- paste0("#", linked_issues_table, "Temp")

  linked_issues <- ensure_columns(
    linked_issues,
    c("IssueKey", "LinkType", "Direction", "RelatedIssueKey")
  )

  linked_issues <- linked_issues |>
    mutate(
      RefreshDate = Sys.time(),
      .before = everything()
    )

  linked_issues_col_defs <- "

 RefreshDate DATETIME2(3) NOT NULL,
 IssueKey NVARCHAR(20) NOT NULL,
 LinkType NVARCHAR(100) NULL,
 Direction NVARCHAR(100) NULL,
 RelatedIssueKey NVARCHAR(20) NULL

"

  if (!dbExistsTable(con, target_table2)) {

    dbExecute(
      con,
      paste0(
        "CREATE TABLE ",
        full_linked_issues,
        " (",
        linked_issues_col_defs,
        ");"
      )
    )

  }

  # ---- Comments table setup ----
  comments_table <- "IMS_Comments"
  full_comments <- paste0(schema_name, ".", comments_table)
  temp_comments <- paste0("#", comments_table, "Temp")

  comment_col_defs <- "
    RefreshDate   DATETIME2(3)   NOT NULL,
    CommentID     NVARCHAR(20)   NOT NULL,
    IssueKey      NVARCHAR(20)   NOT NULL,
    Author        NVARCHAR(100)  NULL,
    Created       DATETIME2(3)   NULL,
    Updated       DATETIME2(3)   NULL,
    IsPublic      BIT            NULL,
    CommentBody   NVARCHAR(MAX)  NULL
  "

  if (
    !dbExistsTable(con, DBI::Id(schema = schema_name, table = comments_table))
  ) {
    dbExecute(
      con,
      paste0(
        "CREATE TABLE ",
        full_comments,
        " (",
        comment_col_defs,
        ", CONSTRAINT PK_",
        comments_table,
        " PRIMARY KEY (CommentID));"
      )
    )
  }

    },
  error = function(e) {
    etl_error <<- e

    try(
      log_etl_error(
        api_name = api_name,
        script_name = script_name,
        table_name = dashboard_id,
        step = "database_table_setup",
        condition = e
      ),
      silent = TRUE
    )
  }
  )
}

# Control database transaction to ensure all steps succeed together
if (is.null(etl_error)) {

  transaction_started <- FALSE

  tryCatch(
    {
      dbBegin(con)
      transaction_started <- TRUE

      if (dbExistsTable(con, temp_table)) {
        dbRemoveTable(con, temp_table)
      }

    dbExecute(con, paste0("CREATE TABLE ", temp_table, " (", col_defs, ");"))

    dbWriteTable(
      con,
      name = temp_table,
      value = Issues,
      append = TRUE,
      overwrite = FALSE
    )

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

    # ---- Linked Issues ----

    n_links_updated <- 0
    n_links_inserted <- 0

    if (nrow(linked_issues) > 0) {

      if (dbExistsTable(con, temp_linked_issues)) {
        dbRemoveTable(con, temp_linked_issues)
      }

      dbExecute(
        con,
        paste0(
          "CREATE TABLE ",
          temp_linked_issues,
          " (",
          linked_issues_col_defs,
          ");"
        )
      )

      dbWriteTable(
        con,
        name = temp_linked_issues,
        value = linked_issues,
        append = TRUE,
        overwrite = FALSE
      )

      n_links_updated <- dbExecute(
        con,
        paste0(
          "UPDATE tgt
       SET
         tgt.RefreshDate = src.RefreshDate,
         tgt.Direction = src.Direction
       FROM ",
          full_linked_issues,
          " tgt
       INNER JOIN ",
          temp_linked_issues,
          " src
       ON tgt.IssueKey = src.IssueKey
       AND tgt.LinkType = src.LinkType
       AND tgt.RelatedIssueKey = src.RelatedIssueKey;"
        )
      )

      n_links_inserted <- dbExecute(
        con,
        paste0(
          "INSERT INTO ",
          full_linked_issues,
          "
      (
        RefreshDate,
        IssueKey,
        LinkType,
        Direction,
        RelatedIssueKey
      )
      SELECT
        src.RefreshDate,
        src.IssueKey,
        src.LinkType,
        src.Direction,
        src.RelatedIssueKey
      FROM ",
          temp_linked_issues,
          " src
      LEFT JOIN ",
          full_linked_issues,
          " tgt
      ON tgt.IssueKey = src.IssueKey
      AND tgt.LinkType = src.LinkType
      AND tgt.RelatedIssueKey = src.RelatedIssueKey
      WHERE tgt.IssueKey IS NULL;"
        )
      )
    }

    # ---- Comments (same transaction as Issues) ----
    n_comments_updated <- 0
    n_comments_inserted <- 0

    if (nrow(Comments) > 0) {
      if (dbExistsTable(con, temp_comments)) {
        dbRemoveTable(con, temp_comments)
      }
      dbExecute(
        con,
        paste0("CREATE TABLE ", temp_comments, " (", comment_col_defs, ");")
      )
      dbWriteTable(
        con,
        name = temp_comments,
        value = Comments,
        append = TRUE,
        overwrite = FALSE
      )

      c_cols <- setdiff(names(Comments), "CommentID")
      c_set <- paste0("tgt.", c_cols, " = src.", c_cols, collapse = ",\n")

      n_comments_updated <- dbExecute(
        con,
        paste0(
          "UPDATE tgt SET ",
          c_set,
          " FROM ",
          full_comments,
          " tgt INNER JOIN ",
          temp_comments,
          " src ON tgt.CommentID = src.CommentID;"
        )
      )

      n_comments_inserted <- dbExecute(
        con,
        paste0(
          "INSERT INTO ",
          full_comments,
          " (",
          paste(names(Comments), collapse = ", "),
          ") ",
          "SELECT ",
          paste0("src.", names(Comments), collapse = ", "),
          " FROM ",
          temp_comments,
          " src LEFT JOIN ",
          full_comments,
          " tgt ON tgt.CommentID = src.CommentID WHERE tgt.CommentID IS NULL;"
        )
      )
    }

    # Complete the transaction
    dbCommit(con)
    transaction_started <- FALSE

    # Hoist counts to outer scope for logging
    n_updated <<- n_updated
    n_inserted <<- n_inserted

    cat(
      script_name,
      " ETL complete - updated:",
      n_updated,
      "| inserted:",
      n_inserted,
      "| links updated:",
      n_links_updated,
      "| links inserted:",
      n_links_inserted,
      "| comments updated:",
      n_comments_updated,
      "| comments inserted:",
      n_comments_inserted,
      "\n"
    )
  },
  error = function(e) {

    # Preserve the original error
    etl_error <<- e

    # Roll back only if the transaction started
    if (transaction_started) {
      try(dbRollback(con), silent = TRUE)
    }

    # Log the failure
    try(
      log_etl_error(
        api_name = api_name,
        script_name = script_name,
        table_name = dashboard_id,
        step = "database_transaction",
        condition = e
      ),
      silent = TRUE
    )
  }
)
}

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
