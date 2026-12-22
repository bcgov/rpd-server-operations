ETL_STATUS <- "TEST"
SQL_SERVER <- if (ETL_STATUS == "PROD") {
  "dynamo.idir.bcgov\\CA_PRD"
} else {
  "windfarm.idir.bcgov\\CA_TST"
}
DB_NAME <- "BuildingIntelligence"
SCHEMA_NAME <- "InfGold"

con <- dbConnect(
  odbc(),
  driver = "ODBC Driver 17 for SQL Server",
  server = SQL_SERVER,
  database = DB_NAME,
  Trusted_Connection = "Yes"
)

query <- dbSendQuery(con, "SELECT * FROM InfGold.SpaceAllocation")
GoldSpace <- dbFetch(query, n = -1)
dbClearResult(query)

query <- dbSendQuery(con, "SELECT * FROM RealProperty.SpaceAllocation")
CbreSpace <- dbFetch(query, n = -1)
dbClearResult(query)

GoldCompare <- GoldSpace |>
  select(
    -RefreshDate,
    -Latitude,
    -Longitude,
    -LeaseMultiTenant,
    -LeaseNonStandard
  )

CbreCompare <- CbreSpace |>
  select(
    -RefreshDate,
    -lat,
    -lon,
    -LeaseMultiTenant,
    -LeaseNonStandard
  )

GoldOnly <- GoldCompare |>
  anti_join(CbreCompare, by = names(GoldCompare))

CbreOnly <- CbreCompare |>
  anti_join(GoldCompare, by = names(CbreCompare))

nrow(GoldOnly)
nrow(CbreOnly)

n_distinct(GoldSpace$BuildingLandKey)
n_distinct(CbreSpace$BuildingLandKey)

sum(duplicated(GoldSpace))
sum(duplicated(CbreSpace))

# Buildings present only in Gold
setdiff(
  unique(GoldSpace$BuildingLandKey),
  unique(CbreSpace$BuildingLandKey)
)

# Buildings present only in CBRE
setdiff(
  unique(CbreSpace$BuildingLandKey),
  unique(GoldSpace$BuildingLandKey)
)

BuildingComparison <- GoldSpace |>
  count(BuildingLandKey, name = "GoldCount") |>
  full_join(
    CbreSpace |>
      count(BuildingLandKey, name = "CbreCount"),
    by = "BuildingLandKey"
  ) |>
  mutate(
    GoldCount = coalesce(GoldCount, 0L),
    CbreCount = coalesce(CbreCount, 0L),
    Difference = GoldCount - CbreCount
  ) |>
  filter(Difference != 0) |>
  arrange(desc(Difference))

BuildingComparison

AllocationColumns <- c(
  "BuildingLandKey",
  "SpaceStatus",
  "ContractCode",
  "ParentLease",
  "LeaseVersion",
  "LeaseStatus",
  "CustomerCategory",
  "DivisionName",
  "DepartmentName",
  "AllocatedChargableArea"
)

GoldAllocations <- GoldSpace |>
  filter(BuildingLandKey %in% BuildingComparison$BuildingLandKey) |>
  select(all_of(AllocationColumns))

CbreAllocations <- CbreSpace |>
  filter(BuildingLandKey %in% BuildingComparison$BuildingLandKey) |>
  select(all_of(AllocationColumns))

# Issue was a handful of SpaceStatus (formerly RoomStatus from ArchibusRoomPct) values were Retired/Rejected.
# Set a filter for it to be IN Active or VBR

# Check
SpaceAllocation |>
  count(BuildingLandKey, name = "GoldCount") |>
  full_join(
    CbreSpace |>
      count(BuildingLandKey, name = "CbreCount"),
    by = "BuildingLandKey"
  ) |>
  mutate(
    GoldCount = coalesce(GoldCount, 0L),
    CbreCount = coalesce(CbreCount, 0L)
  ) |>
  filter(GoldCount != CbreCount)
# output of zero is what we want

AllocationMeasures <- c(
  "AllocatedChargableArea",
  "AllocatedParkingStalls",
  "LeaseLandAppropriated",
  "PercentAreaAllocated",
  "PercentParkingAllocated",
  "PercentLandAllocated"
)

GoldTotals <- SpaceAllocation |>
  group_by(BuildingLandKey) |>
  summarise(
    across(
      all_of(AllocationMeasures),
      ~ sum(.x, na.rm = TRUE)
    ),
    .groups = "drop"
  )

CbreTotals <- CbreSpace |>
  group_by(BuildingLandKey) |>
  summarise(
    across(
      all_of(AllocationMeasures),
      ~ sum(.x, na.rm = TRUE)
    ),
    .groups = "drop"
  )

AllocationDifferences <- GoldTotals |>
  pivot_longer(
    cols = all_of(AllocationMeasures),
    names_to = "Measure",
    values_to = "GoldValue"
  ) |>
  full_join(
    CbreTotals |>
      pivot_longer(
        cols = all_of(AllocationMeasures),
        names_to = "Measure",
        values_to = "CbreValue"
      ),
    by = c("BuildingLandKey", "Measure")
  ) |>
  mutate(
    Difference = GoldValue - CbreValue
  ) |>
  filter(
    is.na(GoldValue) != is.na(CbreValue) |
      (!is.na(Difference) & abs(Difference) > 0.000001)
  )

n_distinct(AllocationDifferences$BuildingLandKey)

nrow(AllocationDifferences)

GoldValues <- SpaceAllocation |>
  select(BuildingLandKey, all_of(AllocationMeasures)) |>
  mutate(
    across(
      all_of(AllocationMeasures),
      ~ round(as.numeric(.x), 6)
    )
  )

CbreValues <- CbreSpace |>
  select(BuildingLandKey, all_of(AllocationMeasures)) |>
  mutate(
    across(
      all_of(AllocationMeasures),
      ~ round(as.numeric(.x), 6)
    )
  )

GoldCounts <- GoldValues |>
  count(across(everything()), name = "GoldCount")

CbreCounts <- CbreValues |>
  count(across(everything()), name = "CbreCount")

RecordDifferences <- GoldCounts |>
  full_join(
    CbreCounts,
    by = c("BuildingLandKey", AllocationMeasures)
  ) |>
  mutate(
    GoldCount = coalesce(GoldCount, 0L),
    CbreCount = coalesce(CbreCount, 0L)
  ) |>
  filter(GoldCount != CbreCount)

nrow(RecordDifferences)

n_distinct(RecordDifferences$BuildingLandKey)

RelationshipColumns <- c(
  "BuildingLandKey",
  "ContractCode",
  "LeaseVersion",
  "CustomerCategory",
  "DivisionName",
  "DepartmentName"
)

GoldRelationships <- SpaceAllocation |>
  select(
    all_of(RelationshipColumns),
    all_of(AllocationMeasures)
  ) |>
  mutate(
    across(
      all_of(AllocationMeasures),
      ~ round(as.numeric(.x), 6)
    )
  ) |>
  count(across(everything()), name = "GoldCount")

CbreRelationships <- CbreSpace |>
  select(
    all_of(RelationshipColumns),
    all_of(AllocationMeasures)
  ) |>
  mutate(
    across(
      all_of(AllocationMeasures),
      ~ round(as.numeric(.x), 6)
    )
  ) |>
  count(across(everything()), name = "CbreCount")

RelationshipDifferences <- GoldRelationships |>
  full_join(
    CbreRelationships,
    by = c(RelationshipColumns, AllocationMeasures)
  ) |>
  mutate(
    GoldCount = coalesce(GoldCount, 0L),
    CbreCount = coalesce(CbreCount, 0L)
  ) |>
  filter(GoldCount != CbreCount)

nrow(RelationshipDifferences)
