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
    script_name = "INF-SILVER-ORCHESTRATOR",
    table_name = "NA",
    step = "Timezone Check",
    message = msg
  )
}

# Start orchestrator
orchestrator_start <- Sys.time()
ORCHESTRATOR_NAME <- "INF-SILVER-ORCHESTRATOR"


scripts <- c(
  "InfSilver/Scripts/ArchibusBuilding.R",
  "InfSilver/Scripts/ArchibusDepartment.R",
  "InfSilver/Scripts/ArchibusDivision.R",
  "InfSilver/Scripts/ArchibusFloors.R",
  "InfSilver/Scripts/ArchibusLease.R",
  "InfSilver/Scripts/ArchibusProperty.R",
  "InfSilver/Scripts/ArchibusRoom.R",
  "InfSilver/Scripts/ArchibusRoomPct.R",
  "InfSilver/Scripts/PjmDimContact.R",
  "InfSilver/Scripts/PjmDimProject.R",
  "InfSilver/Scripts/PjmDimProjectActivity.R",
  "InfSilver/Scripts/PjmDimProjectRole.R",
  "InfSilver/Scripts/PjmFactProject.R",
  "InfSilver/Scripts/PjmFactProjectActivity.R",
  "InfSilver/Scripts/PjmFactProjectRole.R"
)

# -- Per-script result tracking --
results <- vector("list", length(scripts))
names(results) <- scripts

for (script in scripts) {
  script_path <- here::here(script)

  results[[script]] <- run_etl_script(
    script_path,
    "INF-SILVER-ORCHESTRATOR",
    log_performance = TRUE,
    print_console = TRUE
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
