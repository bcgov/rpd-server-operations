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
