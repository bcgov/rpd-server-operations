log_etl_process <- function(
    script_name,
    step,
    message = "",
    status = "START"
) {
  tryCatch(
    {
      log_dir <- here::here("logs", "progress")

      if (!dir.exists(log_dir)) {
        dir.create(log_dir, recursive = TRUE)
      }

      log_file <- file.path(
        log_dir,
        paste0("etl_progress_", Sys.Date(), ".csv")
      )

      log_entry <- tibble::tibble(
        run_timestamp = format(
          Sys.time(),
          "%Y-%m-%d %H:%M:%S"
        ),
        etl_env = Sys.getenv("ETL_ENV", unset = "UNKNOWN"),
        host = Sys.info()[["nodename"]],
        script_name = script_name,
        step = step,
        status = status,
        message = message
      )


      if (!file.exists(log_file)) {
        readr::write_csv(log_entry, log_file)
      } else {
        readr::write_csv(
          log_entry,
          log_file,
          append = TRUE,
          col_names = FALSE
        )
      }
    },
    error = function(e) {
      warning(
        "Unable to write ETL progress log: ",
        conditionMessage(e)
      )
    }
  )

  invisible(NULL)
}
