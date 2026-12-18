# I want to see during a run which scripts are consuming the most memory
get_memory_usage <- function() {
  memory <- gc()

  tibble(
    memory_used_mb = round(sum(memory[, 2]), 2),
    memory_trigger_mb = round(sum(memory[, 4]), 2),
    memory_max_mb = round(sum(memory[, 6]), 2)
  )
}


run_etl_script <- function(script_path) {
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

  # Return result
  list(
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
}
