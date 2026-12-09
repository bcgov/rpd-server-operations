query <- dbSendQuery(
  con,
  glue::glue("SELECT * FROM {SOURCE_SCHEMA}.{SOURCE_TABLE}")
)
bronze_data <- dbFetch(query, n = -1)
dbClearResult(query)

test <- bronze_data |>
  group_by(contact_skey) |>
  mutate(count = n()) |>
  filter(count > 1)

colnames(bronze_data)


CBRE_TABLE_NAME <- "dim_project_role_vw"

# Query API
chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2026-12-12T00:00:00Z"
)

reg_data <- chunk_1$data
# fact_proj_role <- chunk_1$data
# dim_proj_role <- chunk_1$data
CBRE_TABLE_NAME <- "pjm_dim_project_vw"

# Query API
chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2026-12-12T00:00:00Z"
)

pjm_data <- chunk_1$data


colnames(reg_data)
colnames(pjm_data)
ncol(reg_data)
ncol(pjm_data)
nrow(reg_data)
nrow(pjm_data)

key <- "project_skey"

reg_data |> group_by(project_skey) |> mutate(count = n()) |> filter(count > 1)

# Columns exclusive to each dataset
setdiff(names(reg_data), names(pjm_data))
setdiff(names(pjm_data), names(reg_data))

# Columns shared by both
common_cols <- intersect(names(reg_data), names(pjm_data))

length(common_cols)

# type comparison
type_comparison <- tibble::tibble(
  column = common_cols,
  reg_type = sapply(reg_data[common_cols], class),
  pjm_type = sapply(pjm_data[common_cols], class)
)

type_comparison |>
  dplyr::filter(reg_type != pjm_type)

reg_data |>
  dplyr::summarise(
    rows = dplyr::n(),
    distinct_keys = dplyr::n_distinct(key),
    null_keys = sum(is.na(key))
  )

pjm_data |>
  dplyr::summarise(
    rows = dplyr::n(),
    distinct_keys = dplyr::n_distinct(key),
    null_keys = sum(is.na(key))
  )

# Contacts exclusive to regular dataset
dplyr::anti_join(
  reg_data,
  pjm_data,
  by = key
)

# Contacts exclusive to PJM dataset
dplyr::anti_join(
  pjm_data,
  reg_data,
  by = key
)

reg_compare <- reg_data |>
  dplyr::select(dplyr::all_of(common_cols)) |>
  dplyr::arrange(key)

pjm_compare <- pjm_data |>
  dplyr::select(dplyr::all_of(common_cols)) |>
  dplyr::arrange(key)

identical(reg_compare, pjm_compare)

range(reg_data$edp_update_ts)
range(pjm_data$edp_update_ts)

reg_data |>
  count(source_system_code, sort = TRUE)

pjm_data |>
  count(source_system_code, sort = TRUE)

reg_only <- reg_data |>
  anti_join(pjm_data, by = key)

pjm_only <- pjm_data |>
  anti_join(reg_data, by = key)

reg_only |>
  count(source_system_code, sort = TRUE)

pjm_only |>
  count(source_system_code, sort = TRUE)

identical(reg_compare, pjm_compare)
# FALSE

reg_shared <- reg_data |>
  semi_join(pjm_data, by = "project_role_skey") |>
  select(all_of(common_cols)) |>
  arrange(project_role_skey)

pjm_shared <- pjm_data |>
  semi_join(reg_data, by = "project_role_skey") |>
  select(all_of(common_cols)) |>
  arrange(project_role_skey)

identical(reg_shared, pjm_shared)

# check extras

pjm_dim_proj <- pjm_data
dim_proj <- reg_data

table(reg_only$project_created_date)
table(reg_only$is_active)
table(reg_only$record_type)

test <- dim_proj |>
  group_by(project_number) |>
  mutate(count = n()) |>
  filter(count > 1)
