# issues must have: IssueKey, Assignee, Created, Resolved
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
