# orchestrator_staging.R
# Sourced by Task Scheduler via Rscript.exe
# Runs all CBRE staging scripts, continues on error
source(here::here("renv/activate.R"))

# Load helper functions
source(here::here("utilities/utilities.R"))

# Set options
options(scipen = 999)

# Load libraries
library(base64enc, quietly = TRUE, warn.conflicts = FALSE)
library(dplyr, quietly = TRUE, warn.conflicts = FALSE)
library(here, quietly = TRUE, warn.conflicts = FALSE)
library(httr2, quietly = TRUE, warn.conflicts = FALSE)
library(jsonlite, quietly = TRUE, warn.conflicts = FALSE)
library(lubridate, quietly = TRUE, warn.conflicts = FALSE)
library(purrr, quietly = TRUE, warn.conflicts = FALSE)
library(tibble, quietly = TRUE, warn.conflicts = FALSE)
library(tidyr, quietly = TRUE, warn.conflicts = FALSE)
library(stringr, quietly = TRUE, warn.conflicts = FALSE)
library(openxlsx2, quietly = TRUE, warn.conflicts = FALSE)
library(odbc, quietly = TRUE, warn.conflicts = FALSE)
library(DBI, quietly = TRUE, warn.conflicts = FALSE)

# Check timezone
warned <- FALSE
msg <- NA_character_
lt <- withCallingHandlers(
  as.POSIXlt(Sys.time()),
  warning = function(w) {
    warned <<- TRUE
    msg <<- conditionMessage(w)
    invokeRestart("muffleWarning")
  }
)

if (warned) {
  Sys.setenv(TZ = "Etc/GMT+7")
  log_etl_warning(
    api_name = "CBRE",
    script_name = "INF-SILVER-Orchestrator",
    table_name = "NA",
    step = "Timezone Check",
    message = msg
  )
}
# Start orchestrator
orchestrator_start <- Sys.time()
ORCHESTRATOR_NAME <- "INF-GOLD-ORCHESTRATOR"

scripts <- c(
  "InfGold/Scripts/ActivityCodeReport.R",
  "InfGold/Scripts/FacilityDetail.R",
  "InfGold/Scripts/OccupancyReport.R",
  "InfGold/Scripts/ORG2000.R",
  "InfGold/Scripts/SpaceAllocation.R"
)

# -- Per-script result tracking --
results <- vector("list", length(scripts))
names(results) <- scripts

for (script in scripts) {
  script_path <- here::here(script)

  results[[script]] <- run_etl_script(script_path)

  cat(
    "\n",
    basename(script),
    " | Status: ",
    results[[script]]$status,
    " | Duration: ",
    round(results[[script]]$duration, 2),
    "s",
    " | Memory before: ",
    results[[script]]$memory_before_mb,
    " MB",
    " | Memory peak: ",
    results[[script]]$memory_peak_mb,
    " MB",
    " | Memory after: ",
    results[[script]]$memory_after_mb,
    " MB",
    " | Change: ",
    results[[script]]$memory_change_mb,
    " MB\n",
    sep = ""
  )

  if (results[[script]]$status == "ERROR") {
    cat("Error:", results[[script]]$message, "\n")
  }
}

# -- Rollup --
orchestrator_duration <- as.numeric(
  difftime(Sys.time(), orchestrator_start, units = "secs")
)

n_success <- sum(sapply(results, \(r) r$status == "SUCCESS"))
n_error <- sum(sapply(results, \(r) r$status == "ERROR"))
overall_status <- if (n_error == 0) "SUCCESS" else "PARTIAL_FAILURE"

failed_scripts <- names(Filter(\(r) r$status == "ERROR", results))
rollup_message <- if (n_error == 0) {
  paste0(
    n_success,
    " script(s) succeeded in ",
    round(orchestrator_duration, 1),
    "s"
  )
} else {
  paste0(
    n_success,
    " succeeded, ",
    n_error,
    " failed in ",
    round(orchestrator_duration, 1),
    "s. Failed: ",
    paste(failed_scripts, collapse = "; ")
  )
}

log_daily_etl_run(
  api_name = ORCHESTRATOR_NAME,
  script_name = ORCHESTRATOR_NAME,
  status = overall_status,
  message = substr(rollup_message, 1, 500)
)
