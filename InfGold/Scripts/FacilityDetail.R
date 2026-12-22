#' @title Facility Detail Report
#'
#' @description
#' Produces a consolidated inventory of buildings and properties within the
#' Real Property portfolio. The table combines facility characteristics,
#' location information, ownership attributes, and space metrics from the
#' Silver layer and enriches address data using the BC Address Geocoder to
#' validate and improve location quality.
#'
#' @database  BuildingIntelligence
#' @schema    InfGold
#' @table     FacilityDetail
#'
#' @databaselocation Windfarm
#'
#' @source    InfSilver.ArchibusBuilding Archibus building information
#' @source    InfSilver.ArchibusProperty Archibus property information
#' @source    DATA_OWNER.RPD_LAND lat/lon information for properties from GIS Team
#'
#' @load_type Full reload
#' @grain     One row per reportable facility identifier
#'
#' @filters   Only active status buildings and properties
#' @filters   Only actual properties, remove any internal dummy locations for financial processing
#'
#' @consumers InfGold.SpaceAllocation
#'
#' @column    RefreshDate  Time the table was last reloaded
#' @column    Identifier
#' @column    BuildingId
#' @column    PropertyId
#' @column    SiteId
#' @column    Name
#' @column    GeoFlag Indicates whether BC Geocoder results were accepted as the preferred address
#' @column    Address
#' @column    City
#' @column    Tenure
#' @column    PrimaryUse
#' @column    FacilityType
#' @column    StrategicClassification
#' @column    BuildingUsableArea
#' @column    BuildingRentableArea
#' @column    BuildingDate
#' @column    PropertyArea
#' @column    linkAddress
#' @column    linkCity
#' @column    geoAddress
#' @column    geoCity
#' @column    Precision BC Geocoder precision score
#' @column    Score BC Geocoder match score
#' @column    Latitude
#' @column    Longitude
#'
#' @notes    Each run builds the result in a temp table, then deletes all rows from the target and inserts the new rows inside one transaction, so a failed run leaves the previous data in place.
#' Latitude and longitude values for properties are sourced from the GIS-managed
#' DATA_OWNER.RPD_LAND dataset because geographic coordinates maintained in
#' Archibus are not consistently populated. Building latitude and longitude is sourced from Archibus.
#'
#' Address quality is validated using the BC Address Geocoder. When geocoder
#' confidence thresholds are met, corrected address values are published and
#' the original source values are retained in linkAddress and linkCity.
#'
#' @owner    David Rattray
#' @last_reviewed 2026-11-23

# For server logging
# Begin timer
task_start <- Sys.time()
etl_error <- NULL

# Setup necessary variables ####
ETL_STATUS <- "TEST"
SQL_SERVER <- if (ETL_STATUS == "PROD") {
  "dynamo.idir.bcgov\\CA_PRD"
} else {
  "windfarm.idir.bcgov\\CA_TST"
}
DB_NAME <- "BuildingIntelligence"
SCHEMA_NAME <- "InfGold"
TABLE_NAME <- "FacilityDetail"
TEMP_TABLE <- paste0("#", TABLE_NAME, "Temp")
TARGET_TABLE <- DBI::Id(schema = SCHEMA_NAME, table = TABLE_NAME)
SCRIPT_NAME <- "FacilityDetail"
API_NAME <- "BC Geocoder"

options(scipen = 999)
options(digits = 7)

# Connect to SQL database ####
if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "Database_Connection",
    status = "START"
  )

  tryCatch(
    {
      con <- dbConnect(
        odbc(),
        driver = "ODBC Driver 17 for SQL Server",
        server = SQL_SERVER,
        database = DB_NAME,
        Trusted_Connection = "Yes"
      )

      if (ETL_STATUS == "TEST") {
        dynamo <- dbConnect(
          odbc(),
          driver = "ODBC Driver 17 for SQL Server",
          server = "dynamo.idir.bcgov\\CA_PRD",
          database = "RPD",
          Trusted_Connection = "Yes"
        )
      }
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

if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "Database_Connection",
    status = "COMPLETE"
  )
}

# Query SQL Datasets ####
if (is.null(etl_error)) {
  tryCatch(
    {
      log_etl_process(
        script_name = SCRIPT_NAME,
        step = "Query_Datasets",
        status = "START"
      )

      query <- dbSendQuery(con, "SELECT * FROM InfSilver.ArchibusBuilding")
      BuildingData <- dbFetch(query, n = -1)
      dbClearResult(query)

      query <- dbSendQuery(con, "SELECT * FROM InfSilver.ArchibusProperty")
      PropertyData <- dbFetch(query, n = -1)
      dbClearResult(query)

      if (ETL_STATUS == "PROD") {
        query <- dbSendQuery(con, "SELECT * FROM DATA_OWNER.RPD_LAND")
        LandData <- dbFetch(query, n = -1)
        dbClearResult(query)
      } else {
        query <- dbSendQuery(dynamo, "SELECT * FROM DATA_OWNER.RPD_LAND")
        LandData <- dbFetch(query, n = -1)
        dbClearResult(query)
      }

      Lands <- LandData |>
        select(
          PropertyId = LAND_NUMBER,
          Latitude = LATITUDE,
          Longitude = LONGITUDE,
        ) |>
        group_by(PropertyId) |>
        summarise(
          Latitude = first(Latitude),
          Longitude = first(Longitude)
        )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "query_datasets",
        condition = e
      )
      etl_error <<- e
    }
  )
}

if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "Query_Datasets",
    status = "COMPLETE"
  )
}

# Data Wrangling ####
if (is.null(etl_error)) {
  tryCatch(
    {
      Building <- BuildingData |>
        filter(PoBCStatus == "Active") |>
        filter(BuildingId != "TBD") |>
        filter(Address != "Dummy Building") |>
        mutate(Identifier = BuildingId, PropertyArea = NA) |>
        select(
          Identifier,
          BuildingId,
          PropertyId,
          SiteId,
          Name,
          Address,
          City,
          Tenure,
          PrimaryUse,
          FacilityType,
          StrategicClass,
          BuildingUsableArea = AreaUsable,
          BuildingRentableArea = AreaRentable,
          DateBuilding,
          PropertyArea,
          Comments,
          Latitude,
          Longitude
        )

      Property <- PropertyData |>
        mutate(
          Identifier = PropertyId,
          BuildingId = NA,
          FacilityType = NA,
          BuildingUsableArea = NA,
          BuildingRentableArea = NA,
          DateBuilding = NA
        ) |>
        select(
          Identifier,
          BuildingId,
          PropertyId,
          SiteId,
          Name = PropertyName,
          Address,
          City,
          Tenure,
          PrimaryUse,
          FacilityType,
          StrategicClass,
          BuildingUsableArea,
          BuildingRentableArea,
          DateBuilding,
          PropertyArea = LandArea,
          Comments
        ) |>
        left_join(Lands, by = join_by(PropertyId))

      Table <- Building |>
        union(Property) |>
        mutate(
          PropertyId = case_when(
            startsWith(BuildingId, "N") & is.na(PropertyId) ~ BuildingId,
            .default = PropertyId
          )
        ) |>
        group_by(PropertyId) |>
        tidyr::fill(PropertyArea, .direction = "updown") |>
        ungroup()

      AddressList <- Table |>
        select(Address, City) |>
        distinct() |>
        mutate(
          geo_name = "",
          score = "",
          precision = ""
        )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "data_wrangling",
        condition = e
      )
      etl_error <<- e
    }
  )
}


# Query BC Geocoder ####
if (is.null(etl_error)) {
  tryCatch(
    {
      log_etl_process(
        script_name = SCRIPT_NAME,
        step = "BC_Geocoder",
        status = "START",
        message = paste("Processing", nrow(AddressList), "addresses")
      )

      API_KEY <- keyring::key_get(service = "BCGEOCODER_API")

      query_url = 'https://geocoder.api.gov.bc.ca/addresses.geojson?addressString='

      for (ii in 1:nrow(AddressList)) {
        location <- paste0(
          stringr::str_replace_all(AddressList[ii, "Address"], " ", "%20"),
          "%20",
          stringr::str_replace_all(AddressList[ii, "City"], " ", "%20")
        )
        req <- request(paste0(query_url, location)) |>
          req_headers(API_KEY = API_KEY) |>
          req_timeout(30) |>
          # req_options(resolve = "geocoder.api.gov.bc.ca:443:142.34.229.4") |>
          # req_retry(
          #   max_tries = 3,
          #   backoff = ~ 10,
          #   is_transient = \(resp) resp_status(resp) %in% c(429, 500, 502, 503, 504)
          # ) |>
          # req_perform(verbosity = 3)
          req_perform()
        resp <- req |> resp_body_json()
        AddressList$geo_name[ii] <- resp$features[[1]]$properties$fullAddress
        AddressList$precision[ii] <- resp$features[[
          1
        ]]$properties$precisionPoints
        AddressList$score[ii] <- resp$features[[1]]$properties$score

        if (ii %% 100 == 0) {
          log_etl_process(
            script_name = SCRIPT_NAME,
            step = "BC_Geocoder",
            status = "PROGRESS",
            message = paste(
              "Processed",
              ii,
              "of",
              nrow(AddressList),
              "addresses"
            )
          )
        }
      }
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "BC_Geocoder",
        condition = e
      )
      etl_error <<- e
    }
  )
}

if (is.null(etl_error)) {
  log_etl_process(
    script_name = SCRIPT_NAME,
    step = "BC_Geocoder",
    status = "COMPLETE",
    message = paste("Processed", nrow(AddressList), "addresses")
  )
}

# Assemble FacilityDetail ####
if (is.null(etl_error)) {
  tryCatch(
    {
      AddressListFinal <- AddressList |>
        separate_wider_delim(
          geo_name,
          delim = ",",
          names = c("geoAddress", "geoCity", "Province"),
          too_few = "align_start"
        ) |>
        mutate(
          geoAddress = trimws(geoAddress),
          geoCity = trimws(geoCity),
          Province = trimws(Province),
          score = as.numeric(score),
          precision = as.numeric(precision)
        ) |>
        mutate(
          geoAddress = gsub("--", "-", geoAddress),
        ) |>
        mutate(
          BestAddress = case_when(
            score >= 85 & precision >= 99 ~ geoAddress,
            .default = Address
          ),
          BestCity = case_when(
            score >= 85 & precision >= 99 ~ geoCity,
            .default = City
          ),
          GeoFlag = case_when(
            score >= 85 & precision >= 99 ~ TRUE,
            .default = FALSE
          )
        )

      FacilityDetail <- Table |>
        left_join(AddressListFinal, by = join_by(Address, City)) |>
        mutate(
          RefreshDate = as.POSIXct(Sys.time()),
          linkAddress = Address,
          linkCity = City,
          Address = BestAddress,
          City = BestCity
        ) |>
        select(
          RefreshDate,
          Identifier,
          BuildingId,
          PropertyId,
          SiteId,
          Name,
          GeoFlag,
          Address,
          City,
          Tenure,
          PrimaryUse,
          FacilityType,
          StrategicClassification = StrategicClass,
          BuildingUsableArea,
          BuildingRentableArea,
          BuildingDate = DateBuilding,
          PropertyArea,
          linkAddress,
          linkCity,
          geoAddress,
          geoCity,
          Precision = precision,
          Score = score,
          OpenData = Comments,
          Latitude,
          Longitude
        ) |>
        group_by(Identifier) |>
        mutate(count = n()) |>
        ungroup() |>
        filter(count == 1 | (count == 2 & !is.na(BuildingId))) |>
        select(-count) |>
        mutate(
          OpenData = case_when(
            str_detect(OpenData, "Excluded from Open Data") ~ OpenData,
            .default = ""
          )
        )
    },
    error = function(e) {
      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "BC_Geocoder",
        condition = e
      )
      etl_error <<- e
    }
  )
}

# dbRemoveTable(con, Id(schema = SCHEMA_NAME, table = TABLE_NAME))
if (is.null(etl_error) && !dbExistsTable(con, TARGET_TABLE)) {
  sql <- paste0(
    " CREATE TABLE ",
    SCHEMA_NAME,
    ".",
    TABLE_NAME,
    " (
    RefreshDate             DATETIME2(3)    NOT NULL,
    Identifier              NVARCHAR(50)    NOT NULL,
    BuildingId              NVARCHAR(50)    NULL,
    PropertyId              NVARCHAR(50)    NULL,
    SiteId                  NVARCHAR(50)    NULL,
    Name                    NVARCHAR(255)   NULL,
    GeoFlag                 BIT             NULL,
    Address                 NVARCHAR(255)   NULL,
    City                    NVARCHAR(100)   NULL,
    Tenure                  NVARCHAR(50)    NULL,
    PrimaryUse              NVARCHAR(100)   NULL,
    FacilityType            NVARCHAR(100)   NULL,
    StrategicClassification NVARCHAR(100)   NULL,
    BuildingUsableArea      DECIMAL(18,2)   NULL,
    BuildingRentableArea    DECIMAL(18,2)   NULL,
    BuildingDate            DATETIME2(3)    NULL,
    PropertyArea            DECIMAL(18,2)   NULL,
    linkAddress             NVARCHAR(255)   NULL,
    linkCity                NVARCHAR(100)   NULL,
    geoAddress              NVARCHAR(255)   NULL,
    geoCity                 NVARCHAR(100)   NULL,
    Precision               DECIMAL(5,2)    NULL,
    Score                   DECIMAL(5,2)    NULL,
    OpenData                NVARCHAR(100)   NULL,
    Latitude                DECIMAL(9,6)    NULL,
    Longitude               DECIMAL(9,6)    NULL
  );
  "
  )

  dbExecute(con, sql)
}

# Database Transaction ####
# Control database transaction to ensure all steps done together or not at all
if (is.null(etl_error)) {
  transaction_started <- FALSE

  tryCatch(
    {
      log_etl_process(
        script_name = SCRIPT_NAME,
        step = "Database_Transaction",
        status = "START"
      )

      dbBegin(con)
      transaction_started <- TRUE

      if (dbExistsTable(con, TEMP_TABLE)) {
        dbRemoveTable(con, TEMP_TABLE)
      }

      # Create temp table to hold new data
      dbExecute(
        con,
        paste0(
          "
      CREATE TABLE  ",
          SCHEMA_NAME,
          ".",
          TEMP_TABLE,
          " (
          RefreshDate             DATETIME2(3)    NOT NULL,
          Identifier              NVARCHAR(50)    NOT NULL,
          BuildingId              NVARCHAR(50)    NULL,
          PropertyId              NVARCHAR(50)    NULL,
          SiteId                  NVARCHAR(50)    NULL,
          Name                    NVARCHAR(255)   NULL,
          GeoFlag                 BIT             NULL,
          Address                 NVARCHAR(255)   NULL,
          City                    NVARCHAR(100)   NULL,
          Tenure                  NVARCHAR(50)    NULL,
          PrimaryUse              NVARCHAR(100)   NULL,
          FacilityType            NVARCHAR(100)   NULL,
          StrategicClassification NVARCHAR(100)   NULL,
          BuildingUsableArea      DECIMAL(18,2)   NULL,
          BuildingRentableArea    DECIMAL(18,2)   NULL,
          BuildingDate            DATETIME2(3)    NULL,
          PropertyArea            DECIMAL(18,2)   NULL,
          linkAddress             NVARCHAR(255)   NULL,
          linkCity                NVARCHAR(100)   NULL,
          geoAddress              NVARCHAR(255)   NULL,
          geoCity                 NVARCHAR(100)   NULL,
          Precision               DECIMAL(5,2)    NULL,
          Score                   DECIMAL(5,2)    NULL,
          OpenData                NVARCHAR(100)   NULL,
          Latitude                DECIMAL(9,6)    NULL,
          Longitude               DECIMAL(9,6)    NULL
          );
        "
        )
      )

      dbWriteTable(
        con,
        name = TEMP_TABLE,
        value = FacilityDetail,
        append = TRUE,
        overwrite = FALSE
      )

      dbExecute(
        con,
        paste0(
          "DELETE FROM ",
          SCHEMA_NAME,
          ".",
          TABLE_NAME,
          ";"
        )
      )

      n_inserted <- dbExecute(
        con,
        paste0(
          "INSERT INTO ",
          SCHEMA_NAME,
          ".",
          TABLE_NAME,
          "(
        RefreshDate,
        Identifier,
        BuildingId,
        PropertyId,
        SiteId,
        Name,
        GeoFlag,
        Address,
        City,
        Tenure,
        PrimaryUse,
        FacilityType,
        StrategicClassification,
        BuildingUsableArea,
        BuildingRentableArea,
        BuildingDate,
        PropertyArea,
        linkAddress,
        linkCity,
        geoAddress,
        geoCity,
        Precision,
        Score,
        OpenData,
        Latitude,
        Longitude
      )
      SELECT * FROM ",
          TEMP_TABLE,
          ";"
        )
      )

      # Complete the transaction
      dbCommit(con)
      transaction_started <- FALSE

      log_etl_process(
        script_name = SCRIPT_NAME,
        step = "Database_Transaction",
        status = "COMPLETE"
      )

      cat("ETL complete — inserted:", n_inserted, "\n")

      # rollback transaction on failure
    },
    error = function(e) {
      etl_error <<- e

      log_etl_error(
        api_name = API_NAME,
        script_name = SCRIPT_NAME,
        table_name = TABLE_NAME,
        step = "database_transaction",
        condition = e
      )

      if (transaction_started) {
        log_etl_process(
          script_name = SCRIPT_NAME,
          step = "Database_Rollback",
          status = "START"
        )
        tryCatch(
          dbRollback(con),
          error = function(rollback_error) {
            log_etl_error(
              api_name = API_NAME,
              script_name = SCRIPT_NAME,
              table_name = TABLE_NAME,
              step = "database_rollback",
              condition = rollback_error
            )
          }
        )
      }
    }
  )
}

task_end <- Sys.time()
task_duration <- interval(task_start, task_end) / dseconds()

if (is.null(etl_error)) {
  log_daily_etl_run(
    api_name = API_NAME,
    script_name = SCRIPT_NAME,
    table_name = TABLE_NAME,
    duration = task_duration,
    status = "SUCCESS",
    n_inserted = n_inserted,
    n_updated = NA,
    n_deleted = NA,
    message = "ETL completed successfully"
  )

  if (exists("con", inherits = FALSE) && DBI::dbIsValid(con)) {
    DBI::dbDisconnect(con)
  }

  if (exists("dynamo", inherits = FALSE) && DBI::dbIsValid(dynamo)) {
    DBI::dbDisconnect(dynamo)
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

  if (exists("dynamo", inherits = FALSE) && DBI::dbIsValid(dynamo)) {
    DBI::dbDisconnect(dynamo)
  }

  stop(etl_error)
}

# https://geocoder.api.gov.bc.ca/sites/nearest.xhtml?point=-122.8491387,49.1914645
# Reverse geocoder
