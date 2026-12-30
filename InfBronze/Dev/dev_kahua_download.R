library(httr2)
library(rvest)
library(readr)
library(dplyr)

# URL from the email
download_page_url <- "https://ca1launch.kahua.com/message/S1308Ez1FA165z2z_29KsPJ7LOqSQs4cm1TyHw"

# Retrieve the landing page
response <- request(download_page_url) |>
  req_timeout(30) |>
  req_perform()

# Check HTTP status
resp_status(response)

# Check content type
resp_header(response, "content-type")

# Extract HTML
page_html <- resp_body_html(response)

# Extract all hyperlinks
links <- page_html |>
  html_elements("a")

# Inspect link text and destinations
link_details <- data.frame(
  text = html_text2(links),
  href = html_attr(links, "href")
)

print(link_details)


# Extract the download URL directly from the landing page
file_url <- link_details$href[1]

# Create a temporary file
temp_csv <- tempfile(fileext = ".csv")

# Download the file
file_response <- request(file_url) |>
  req_timeout(120) |>
  req_perform(path = temp_csv)

# Inspect response
resp_status(file_response)

resp_header(file_response, "content-type")

resp_header(file_response, "content-disposition")

# Confirm file exists and inspect its size
file.exists(temp_csv)

file.info(temp_csv)$size

# Confirm the file is not empty
stopifnot(
  file.exists(temp_csv),
  file.info(temp_csv)$size > 0
)

# Inspect the first few lines
readLines(
  temp_csv,
  n = 5,
  warn = FALSE
)

# Import the downloaded CSV
cashflow_data <- read_csv(
  temp_csv,
  show_col_types = FALSE,
  guess_max = 10000
)

# Inspect dimensions
dim(cashflow_data)

# Inspect column names and types
glimpse(cashflow_data)

# Check for parsing problems
problems(cashflow_data)

# Check for duplicate column names
anyDuplicated(names(cashflow_data))
