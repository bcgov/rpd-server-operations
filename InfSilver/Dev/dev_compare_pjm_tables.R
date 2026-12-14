# dim contact ####
CBRE_TABLE_NAME <- "dim_contact_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2026-12-12T00:00:00Z"
)

dim_contact <- chunk_1$data

CBRE_TABLE_NAME <- "pjm_dim_contact_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2026-12-12T00:00:00Z"
)

pjm_dim_contact <- chunk_1$data

# dim role ####
CBRE_TABLE_NAME <- "dim_project_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2026-12-12T00:00:00Z"
)

dim_project <- chunk_1$data

CBRE_TABLE_NAME <- "pjm_dim_project_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2026-12-12T00:00:00Z"
)

pjm_dim_project <- chunk_1$data

# dim project role ####
CBRE_TABLE_NAME <- "dim_project_role_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2026-12-12T00:00:00Z"
)

dim_project_role <- chunk_1$data

CBRE_TABLE_NAME <- "pjm_dim_project_role_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2026-12-12T00:00:00Z"
)

pjm_dim_project_role <- chunk_1$data

# fact project role ####
CBRE_TABLE_NAME <- "fact_project_role_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2026-12-12T00:00:00Z"
)

fact_project_role <- chunk_1$data

CBRE_TABLE_NAME <- "pjm_fact_project_role_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2026-12-12T00:00:00Z"
)

pjm_fact_project_role <- chunk_1$data

# dim project activity ####
CBRE_TABLE_NAME <- "dim_project_activity_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2026-06-01T00:00:00Z",
  end_time = "2026-12-14T00:00:00Z"
)

dim_project_activity <- chunk_1$data

CBRE_TABLE_NAME <- "pjm_dim_project_activity_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2026-06-01T00:00:00Z",
  end_time = "2026-12-14T00:00:00Z"
)

pjm_dim_project_activity <- chunk_1$data

# fact project activity ####
CBRE_TABLE_NAME <- "fact_project_activity_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2026-06-01T00:00:00Z",
  end_time = "2026-12-14T00:00:00Z"
)

fact_project_activity <- chunk_1$data

CBRE_TABLE_NAME <- "pjm_fact_project_activity_vw"

chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2026-06-01T00:00:00Z",
  end_time = "2026-12-14T00:00:00Z"
)

pjm_fact_project_activity <- chunk_1$data

# dim_contact and pjm_dim_contact are essentially identical
# dim_project has a bunch of extra roles from source system Kahua and expesite, whereas they overlap for 56/57 KAHUA_CANADA
# Be interesting to see what the extra project roles link to.

# referring to check_entities, project_role exists in the 4 project role tables, plus kahua_roles

test_dim_proj_k_num <- dim_project |>
  group_by(project_number) |>
  mutate(count = n()) |>
  filter(count > 1)
table(test_dim_proj_k_num$count)
# shows that 5324 or 10,648 of 10,976 records have duplicate project numbers.

not_in_pjm <- dim_project |>
  select(project_skey) |>
  anti_join(pjm_dim_project |> select(project_skey), by = join_by(project_skey))


current <- not_in_pjm |>
  left_join(pjm_fact_project_activity, by = join_by(project_skey))
