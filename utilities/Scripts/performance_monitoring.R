# I want to see during a run which scripts are consuming the most memory
get_memory_usage <- function() {
  memory <- gc()

  tibble(
    memory_used_mb = round(sum(memory[, 2]), 2),
    memory_trigger_mb = round(sum(memory[, 4]), 2),
    memory_max_mb = round(sum(memory[, 6]), 2)
  )
}

run_etl_script <- function(
  script_path,
  orchestrator_name = NA_character_,
  log_performance = TRUE,
  print_console = FALSE
) {
  script_start <- Sys.time()

  # Capture baseline memory
  memory_before <- get_memory_usage()

  # Reset garbage collector peak statistics
  invisible(gc(reset = TRUE))

  # Create isolated environment
  etl_env <- new.env(parent = globalenv())

  # Execute script
  result <- tryCatch(
    {
      source(script_path, local = etl_env)

      list(
        status = "SUCCESS",
        message = NA_character_
      )
    },
    no_data_condition = function(e) {
      list(
        status = "NO_DATA",
        message = conditionMessage(e)
      )
    },
    error = function(e) {
      list(
        status = "ERROR",
        message = conditionMessage(e)
      )
    }
  )

  # Capture peak memory BEFORE cleanup
  memory_peak <- get_memory_usage()

  # Remove environment and reclaim memory
  rm(etl_env)
  invisible(gc())

  # Capture memory after cleanup
  memory_after <- get_memory_usage()

  # Calculate duration
  duration <- as.numeric(
    difftime(Sys.time(), script_start, units = "secs")
  )

  # Build result
  output <- list(
    status = result$status,
    message = result$message,
    duration = duration,
    memory_before_mb = memory_before$memory_used_mb,
    memory_peak_mb = memory_peak$memory_max_mb,
    memory_after_mb = memory_after$memory_used_mb,
    memory_change_mb = round(
      memory_after$memory_used_mb -
        memory_before$memory_used_mb,
      2
    )
  )

  # Log performance to CSV
  if (log_performance) {
    log_dir <- here::here("logs", "performance")
    dir.create(log_dir, recursive = TRUE, showWarnings = FALSE)

    log_file <- file.path(
      log_dir,
      paste0("etl_performance-", Sys.Date(), ".csv")
    )

    log_row <- data.frame(
      run_timestamp = script_start,
      orchestrator_name = orchestrator_name,
      script_name = basename(script_path),
      status = output$status,
      duration = output$duration,
      memory_before_mb = output$memory_before_mb,
      memory_peak_mb = output$memory_peak_mb,
      memory_after_mb = output$memory_after_mb,
      memory_change_mb = output$memory_change_mb,
      message = output$message
    )

    write.table(
      log_row,
      file = log_file,
      sep = ",",
      row.names = FALSE,
      col.names = !file.exists(log_file),
      append = file.exists(log_file),
      na = "",
      qmethod = "double"
    )
  }

  # Optional console output
  if (print_console) {
    cat(
      "\n",
      basename(script_path),
      " | Status: ",
      output$status,
      " | Duration: ",
      round(output$duration, 2),
      "s",
      " | Memory before: ",
      output$memory_before_mb,
      " MB",
      " | Memory peak: ",
      output$memory_peak_mb,
      " MB",
      " | Memory after: ",
      output$memory_after_mb,
      " MB",
      " | Change: ",
      output$memory_change_mb,
      " MB\n",
      sep = ""
    )

    if (output$status != "SUCCESS") {
      cat("Message:", output$message, "\n")
    }
  }

  return(output)
}
