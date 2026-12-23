CBRE_TABLE_NAME <- "fm_fact_workorder_vw"

# Query API
chunk_1 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2010-06-01T00:00:00Z",
  end_time = "2020-01-01T00:00:00Z"
)

chunk_2 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2020-01-01T00:00:00Z",
  end_time = "2023-06-01T00:00:00Z"
)

chunk_3 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2023-06-01T00:00:00Z",
  end_time = "2024-06-01T00:00:00Z"
)
# up to here for fm_fact_workorder_vw
chunk_4 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2024-06-01T00:00:00Z",
  end_time = "2025-01-01T00:00:00Z"
)

chunk_5 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2025-01-01T00:00:00Z",
  end_time = "2025-06-01T00:00:00Z"
)

chunk_6 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2025-06-01T00:00:00Z",
  end_time = "2026-06-01T00:00:00Z"
)

chunk_7 <- call_cbre_api(
  CBRE_TABLE_NAME,
  start_time = "2026-06-01T00:00:00Z",
  end_time = "2027-06-01T00:00:00Z"
)

raw_data <- rbind(
  # chunk_1$data,
  chunk_2$data,
  chunk_3$data#,
  # chunk_4$data,
  # chunk_5$data,
  # chunk_6$data
)

raw_data <- chunk_6$data

colnames(raw_data)
