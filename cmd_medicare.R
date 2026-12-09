# Data Preparation Process ------------------------------------------------

## Install required packages ------------------------------------------------
needs <- c(tidyverse = "0", dplyr = "1.1.0", dbplyr = "2.4.0", purrr = "1.0.0",
           ggplot2 = "3.5.0", jsonlite = "0", scales = "0", duckdb = "0",
           arrow = "0", gt = "0", vctrs = "0", xgboost = "3.0.0", lightgbm = "4.0.0")

# Packages that are missing or older than needed
miss_old_pkgs <- function(pkgs) {
  good <- vapply(names(pkgs), \(pkg) nzchar(system.file(package = pkg)) &&
                    packageVersion(pkg) >= pkgs[[pkg]], logical(1))
  names(pkgs)[!good]
}

# Install or update required packages
to_install <- miss_old_pkgs(needs)
install.packages(miss_old_pkgs(needs))

# Load packages
library(tidyverse)
library(jsonlite)
library(lightgbm)
library(xgboost)
library(scales)
library(duckdb)
library(dbplyr)
library(vctrs)
library(arrow)
library(tools)
library(gt)

options(pillar.sigfig = 6)


## Downloading the Latest Dataset Release ----------------------------------
# Query the CMS Open Data Catalog
catalog_url <- "https://data.cms.gov/data.json"

# Target dataset title
target_title <- "Medicare Physician & Other Practitioners - by Provider and Service"

# Extended timeout
options(timeout = 3600)

# Create "data" and "outputs" folders
dir.create("data", showWarnings = FALSE)
dir.create("outputs/eda", recursive= TRUE, showWarnings = FALSE)

# Read catalog
catalog <- fromJSON(catalog_url, simplifyDataFrame = FALSE)

# Search requested dataset (one entry per annual release)
dataset_entries <- Filter(function(ds) {
  !is.null(ds$title) && startsWith(ds$title, target_title)
}, catalog$dataset)

# Extract the CSV download URL of annual entry 
get_csv_url <- function(ds) {
  urls <- vapply(ds$distribution, function(x) {
    mt <- x$mediaType %||% ""
    du <- x$downloadURL %||% ""
    if (identical(mt, "text/csv") || grepl("\\.csv$", du, ignore.case = TRUE)) du else NA_character_
  }, character(1))
  urls <- urls[!is.na(urls) & urls != ""]
  if (length(urls) == 0) NA_character_ else urls[1]
}

# Extract the release date
extract_date <- function(title) {
  match <- regmatches(title, regexpr("\\d{4}-\\d{2}-\\d{2}", title))
  if (length(match) == 0) return(as.Date(NA))
  as.Date(match)
} 

# Build a manifest with one row per annual release
first_year <- 2017

manifest <- tibble(
  title = vapply(dataset_entries, function(ds) ds$title, character(1)),
  url = vapply(dataset_entries, get_csv_url, character(1))
) %>%
  mutate(title_dat = as.Date(vapply(title, function(t) as.character(extract_date(t)),
                                    character(1), USE.NAMES = FALSE))) %>%
  mutate(Year = as.integer(format(title_dat, "%Y")),
         file = paste0("data/medicare_provider_service_", Year, ".csv")) %>%
  arrange(Year, desc(title_dat), url) %>%
  distinct(Year, .keep_all = TRUE) %>%
  filter(Year >= first_year, Year <= 2024)

print(manifest %>%
        select(Year, title, url), n = Inf)

# Download each annual file
for (i in seq_len(nrow(manifest))) {
  if (!file.exists(manifest$file[i])) {
    download.file(url = manifest$url[i], destfile = manifest$file[i], mode = "wb")
  }
}

# Record file size and hash
manifest <- manifest %>%
  mutate(
    size_mb = file.size(file) / 1e6,
    md5 = unname(md5sum(file))
  )

write_csv(manifest, "data/manifest.csv")

rm(catalog, catalog_url, target_title, dataset_entries, get_csv_url, extract_date)

## Convert Each Annual CSV to Parquet -------------------------------------------
# Create "data_parquet" folder
dir.create("data/data_parquet", showWarnings = FALSE)

dir.create("data/duckdb_tmp", showWarnings = FALSE)
con <- dbConnect(duckdb(), config = list(memory_limit = "12GB", threads = "4",
                                         temp_directory = "data/duckdb_tmp"))

# Keep ID code as text
id_types <- "{'Rndrng_NPI': 'VARCHAR',
              'HCPCS_Cd': 'VARCHAR',
              'Rndrng_Prvdr_Zip5': 'VARCHAR',
              'Rndrng_Prvdr_State_FIPS': 'VARCHAR'}"

# Convert each yearly CSV once
for (i in seq_len(nrow(manifest))) {
  csv_file = manifest$file[i]
  year = manifest$Year[i]
  parquet_file = sprintf("data/data_parquet/medicare_provider_service_%d.parquet", year)
  
  # Skip years already converted
  if (file.exists(parquet_file)) next
  
  message("Converting ", year, " ...")

  # Add Year column and write Parquet
  dbExecute(con, sprintf("COPY (SELECT *, %d AS Year FROM read_csv('%s', sample_size = -1, types = %s))
                         TO '%s' (FORMAT PARQUET, COMPRESSION zstd)",
            year, csv_file, id_types, parquet_file))
}

## Missing Values and Cleaning ------------------------------------------------
# Open all annual CSV as one dataset
medicare_ds <- open_dataset("data/data_parquet")

medicare_ds$schema

# Rows per year
medicare_ds %>% count(Year) %>% arrange(Year) %>% collect()

# Count sum of NA values in each column
medicare_ds %>%
  summarise(across(everything(), ~ sum(is.na(.x)))) %>%
  collect() %>%
  pivot_longer(everything(), names_to = "column", values_to = "na_count") %>%
  filter(na_count > 0) %>%
  arrange(desc(na_count))

# Check for blank values in every column
medicare_ds %>%
  select(where(is.character)) %>%
  to_duckdb(con = con) %>%
  summarise(across(everything(), ~ sum(trimws(.x) == "", na.rm = TRUE))) %>%
  collect() %>%
  pivot_longer(everything(), names_to = "column", values_to = "has_blank") %>%
  arrange(desc(has_blank)) %>%
  print(n = Inf)


# Define function to calculate missingness summary 
missingness_summary <- function(ds, con) {
  if (!inherits(ds, "tbl_sql")) ds <- to_duckdb(ds, con = con)
  ds %>%
    summarise(across(everything(), ~ 100 * mean(as.integer(is.na(.x)), na.rm = TRUE))) %>%
    collect() %>%
    pivot_longer(everything(), names_to = "column", values_to = "pct_missing")
}

# Calculate percentage of NA values in each column
miss <- missingness_summary(medicare_ds, con) %>%
  filter(pct_missing > 0) %>%
  arrange(desc(pct_missing))

print(miss)
write_csv(miss, "outputs/miss.csv")

# Drop columns with high percentage of NA values
medicare_ds <- medicare_ds %>% select(-Rndrng_Prvdr_St2)

# Replace NA values
char_cols <- names(select(medicare_ds, where(is.character)))

# Fill missing text and RUCA values
medicare_ds <- medicare_ds %>%
  to_duckdb(con = con) %>%
  mutate(across(all_of(char_cols), ~ coalesce(.x, "Unknown")),
         Rndrng_Prvdr_RUCA = coalesce(Rndrng_Prvdr_RUCA, 101))  # RUCA: unknown = 101

# Recheck missingness after filling
miss_base <- missingness_summary(medicare_ds, con = con) %>%
  filter(pct_missing > 0)

miss_base

glimpse(medicare_ds)

if (!dir.exists("data/medicare_base")) {
  tmp <- "data/medicare_base_tmp"
  unlink(tmp, recursive = TRUE)
  years <- medicare_ds %>%
    distinct(Year) %>%
    pull(Year) %>%
    sort()
  for (yr in years) {
    medicare_ds %>%
      filter(Year == !!yr) %>%
      mutate(
        Rndrng_Prvdr_RUCA = as.character(Rndrng_Prvdr_RUCA),
        Tot_Benes = as.integer(Tot_Benes),
        Tot_Bene_Day_Srvcs = as.integer(Tot_Bene_Day_Srvcs)
      ) %>%
      to_arrow() %>%
      write_dataset(tmp, format = "parquet", partitioning = "Year",
                    basename_template = paste0("part-", yr, "-{i}.parquet"),
                    existing_data_behavior = "overwrite")
  }
  file.rename(tmp, "data/medicare_base")
}

# Open cleaned base dataset
medicare_base <- open_dataset("data/medicare_base")
 
## Tim-Based Split ---------------------------------------------------
# Create Data Partitions - (train, test, final holdout)

# Year range fot each split
train_years <- 2017:2022
test_year <- 2023
holdout_year <- 2024

# Split by Year
medicare_train_set <- medicare_base %>% filter(Year %in% train_years)
medicare_test_set <- medicare_base %>% filter(Year == test_year)
medicare_holdout_set <- medicare_base %>% filter(Year == holdout_year)

# Flag NPIs and HCPCS codes that are new in later year
flag_seen <- function(new_data, reference) {
  ref <- to_duckdb(reference, con = con)

  # Providers seen in reference data
  seen_npi <- ref %>%
    distinct(Rndrng_NPI) %>%
    mutate(npi_seen = TRUE) %>%
    compute()
  # Codes seen in reference data
  seen_hcpcs <- ref %>%
    distinct(HCPCS_Cd) %>%
    mutate(hcpcs_seen = TRUE) %>%
    compute()
  # Mark rows with unseen keys
  to_duckdb(new_data, con = con) %>%
    left_join(seen_npi, by = "Rndrng_NPI") %>%
    left_join(seen_hcpcs, by = "HCPCS_Cd") %>%
    mutate(
      npi_seen = coalesce(npi_seen, FALSE),
      hcpcs_seen = coalesce(hcpcs_seen, FALSE)
    )
}

# Check row counts for each data split
split_counts <- tibble(
  set = c("train 2017-2022", "test 2023", "holdout 2024"),
  rows = c(medicare_train_set %>% count() %>% collect() %>% pull(n),
           medicare_test_set %>% count() %>% collect() %>% pull(n),
           medicare_holdout_set %>% count() %>% collect() %>% pull(n))
) %>%
  mutate(pct = round(100 * rows / sum(rows), 2))
print(split_counts)

cat("Total rows check:", sum(split_counts$rows) == nrow(medicare_base), "\n")
cat("Medicare_base rows:", nrow(medicare_base), "\n")
cat("Sum of rows in splits", sum(split_counts$rows), "\n")

# Check how many test/holdout rows have a new NPI and HCPCS code
unseen_summary <- function(flagged, label) {
  flagged %>%
    summarise(
      rows = n(),
      pct_new_npi = 100 * mean(as.integer(!npi_seen), na.rm = TRUE),
      pct_new_hcpcs = 100 * mean(as.integer(!hcpcs_seen), na.rm = TRUE),
      pct_new_any = 100 * mean(as.integer(!npi_seen | !hcpcs_seen), na.rm = TRUE)
    ) %>%
    collect() %>%
    mutate(set = label, .before = 1)
}

# Yearly charge summary
medicare_train_set %>%
  to_duckdb(con = con) %>%
  group_by(Year) %>%
  summarise(
    rows = n(),
    mean_chrg = mean(Avg_Sbmtd_Chrg, na.rm = TRUE),
    median_chrg = median(Avg_Sbmtd_Chrg, na.rm = TRUE)
  ) %>%
  arrange(Year) %>%
  collect()

# Overwrite folders with parquet split
write_eval <- function(tbl, path) {
  unlink(path, recursive = TRUE)
  tbl %>%
    to_arrow() %>%
    write_dataset(path, format = "parquet")
}

if (!dir.exists("data/train/train_2017-2022")) write_eval(medicare_train_set, "data/train/train_2017-2022")
if (!dir.exists("data/eval/test_2023")) {
  test_flagged <- flag_seen(medicare_test_set, medicare_train_set)
  write_eval(test_flagged, "data/eval/test_2023")
}
if (!dir.exists("data/eval/holdout_2024")) {
  holdout_flagged <- flag_seen(medicare_holdout_set, medicare_base %>% filter(Year <= test_year))
  write_eval(holdout_flagged, "data/eval/holdout_2024")
}

# Compare new key shares by split
bind_rows(
  unseen_summary(to_duckdb(open_dataset("data/eval/test_2023"), con = con), "test 2023 vs train 2017-2022"),
  unseen_summary(to_duckdb(open_dataset("data/eval/holdout_2024"), con = con), "holdout 2024 vs train+test 2017-2023"))


# Exploratory Data Analysis (EDA) -----------------------------------------

## Basic Structure & Statistic Summary -----------------------------------------

# Open training data for EDA
eda_train <- open_dataset("data/train/train_2017-2022")

# Register train data in DuckDB
eda_train <- to_duckdb(eda_train, con = con, table_name = "eda_train")

# View first 6 rows
eda_train %>% head() %>% collect()

# Data dimensions
eda_train %>% count() %>% collect()
length(colnames(eda_train))
glimpse(eda_train)

# Summary statistics
dbGetQuery(con, "SUMMARIZE eda_train")

## Distribution of Submitted Charges ------------------------------------------------
# Finding specified quantities for Avg_Sbmtd_Chrg
eda_train %>%
  summarise(
    p0 = min(Avg_Sbmtd_Chrg, na.rm = TRUE),
    p0_005 = sql("quantile_cont(Avg_Sbmtd_Chrg, 0.005)"),
    p0_05 = sql("quantile_cont(Avg_Sbmtd_Chrg, 0.05)"),
    p0_5 = sql("quantile_cont(Avg_Sbmtd_Chrg, 0.5)"),
    p99 = sql("quantile_cont(Avg_Sbmtd_Chrg, 0.99)"),
    p100 = max(Avg_Sbmtd_Chrg, na.rm = TRUE)
  ) %>%
  collect()

# Charges below 1 dollar
eda_train %>%
  summarise(
    total_rows = n(),
    below_1_dollar = sum(as.double(Avg_Sbmtd_Chrg < 1), na.rm = TRUE),
    percent_below_1 = mean(as.double(Avg_Sbmtd_Chrg < 1), na.rm = TRUE) * 100
  ) %>%
  collect()

# Plot distributions of Avg_Sbmtd_Chrg with scale log10
eda_train %>%
  filter(Avg_Sbmtd_Chrg > 0) %>%
  mutate(bin = floor(log10(Avg_Sbmtd_Chrg) / 0.1) * 0.1) %>%
  count(bin) %>%
  collect() %>%
  ggplot(aes(xmin = 10^bin, xmax = 10^(bin + 0.1), ymin = 0, ymax = n)) +
  geom_rect(fill = "steelblue",
            color = "white") +
  scale_x_log10(
    breaks = 10^(0:5),
    labels = scales::dollar 
  ) +
  coord_cartesian(
    xlim = c(1, 1e5),
    expand = TRUE
  ) +
  labs(
    title = "Distribution of Average Submitted Charges by Provider",
    subtitle = "View shown from $1 to $100,000",
    x = "Average Submitted Charges (log scale)",
    y = "Count"
  )
ggsave("outputs/eda/charge_distribution.png", width = 8, height = 6)

mdcr_chrg_to_amt_ratio <- eda_train %>%
  select(HCPCS_Cd, Rndrng_NPI, Place_Of_Srvc, Avg_Sbmtd_Chrg, Avg_Mdcr_Alowd_Amt) %>%
  mutate(ratio = if_else(Avg_Sbmtd_Chrg >= 0 & Avg_Mdcr_Alowd_Amt > 0,
                         Avg_Sbmtd_Chrg / Avg_Mdcr_Alowd_Amt,
                         NA_real_))

## Charge to allowed ratio ------------------------------------------------
# Summarise ratio validity and spread
ratio_summary <- mdcr_chrg_to_amt_ratio %>%
  summarise(
    total_rows = n(),
    zero_ratios = sum(as.double(ratio == 0), na.rm = TRUE),
    valid_ratios = sum(as.double(!is.na(ratio)), na.rm = TRUE),
    excluded_ratios = sum(as.double(is.na(ratio)), na.rm = TRUE),
    
    plotted_ratios = sum(as.integer(ratio > 0), na.rm = TRUE),
    
    prop_valid = mean(as.double(!is.na(ratio)), na.rm = TRUE),
    
    median_ratio = median(ratio, na.rm = TRUE),
    q25 = quantile(ratio, 0.25, na.rm = TRUE),
    q75 = quantile(ratio, 0.75, na.rm = TRUE),
    p95 = quantile(ratio, 0.95, na.rm = TRUE)
  ) %>%
  collect()

ratio_summary

write_csv(ratio_summary, "outputs/eda/ratio_summary.csv")

# Check ratio counts add up
stopifnot(
  with(
    ratio_summary,
    total_rows == valid_ratios + excluded_ratios
  ),
  with(
    ratio_summary,
    valid_ratios == zero_ratios + plotted_ratios
  )
)

# Count non finite ratios
nonfinite_check <- mdcr_chrg_to_amt_ratio %>%
  summarise(
    n_nonfinite = sum(as.integer(!sql("isfinite(ratio)")), na.rm = TRUE)
  ) %>%
  collect()

nonfinite_check

# Show rows with missing ratio
mdcr_chrg_to_amt_ratio %>%
  filter(is.na(ratio)) %>%
  head(n = 50) %>%
  collect() %>% 
  print(n = 50)

### Ratio Distribution plot ------------------------------------------------
 # Plot ratio distribution, log scale
mdcr_chrg_to_amt_ratio %>%
  filter(ratio > 0) %>%
  mutate(bin = floor(log10(ratio) / 0.05) * 0.05) %>%
  count(bin) %>%
  collect() %>%
  ggplot(aes(xmin = 10^bin, xmax = 10^(bin + 0.05), ymin = 0, ymax = n)) +
  geom_rect(color = "white",
            fill = "steelblue") +
  
  geom_vline(xintercept = 1,
             linetype = "dashed",
             color = "red") +
  
  geom_vline(xintercept = ratio_summary$median_ratio,
             linetype = "dotted",
             color = "red") +
  
  scale_x_log10(breaks = c(1, 2, 5, 10, 20, 50, 100),
                labels = label_number()) +
  
  coord_cartesian(
    xlim = c(1, 100),
    expand = TRUE
  ) +
  labs(
    title = "Distribution of charge-to-allowed ratio",
    subtitle = "Displayed range: ratios from 1 to 100",
    x = "Submitted charge / allowed amount (log10 scale)",
    y = "Count"
  )
ggsave("outputs/eda/ratio_distribution.png", width = 8, height = 6)

# Share of ratios above tresholds
mdcr_chrg_to_amt_ratio %>%
  filter(!is.na(ratio)) %>%
  summarise(
    prob_below_1 = mean(as.numeric(ratio < 1), na.rm = TRUE),
    prob_equal_1 = mean(as.numeric(ratio == 1), na.rm = TRUE),
    prob_above_1 = mean(as.numeric(ratio > 1), na.rm = TRUE),
    prob_above_2 = mean(as.numeric(ratio > 2), na.rm = TRUE),
    prob_above_5 = mean(as.numeric(ratio > 5), na.rm = TRUE),
    prob_above_10 = mean(as.numeric(ratio > 10), na.rm = TRUE)
  ) %>%
  collect()

# Ratio summary statistics
mdcr_chrg_to_amt_ratio %>%
  filter(!is.na(ratio)) %>%
  summarise(
    min = min(ratio, na.rm = TRUE),
    q1 = sql("quantile_cont(ratio, 0.25)"),
    median = sql("quantile_cont(ratio, 0.5)"),
    mean = mean(ratio, na.rm = TRUE),
    q3 = sql("quantile_cont(ratio, 0.75)"),
    p95 = sql("quantile_cont(ratio, 0.95)"),
    p99 = sql("quantile_cont(ratio, 0.99)"),
    max = max(ratio, na.rm = TRUE)
  ) %>%
  collect()

# Box plot stats for positive ratios
ratio_box <- mdcr_chrg_to_amt_ratio %>%
  filter(ratio > 0) %>%
  summarise(
    n = n(),
    p05 = sql("quantile_cont(ratio, 0.05)"),
    q1 = sql("quantile_cont(ratio, 0.25)"),
    med = sql("quantile_cont(ratio, 0.5)"),
    q3 = sql("quantile_cont(ratio, 0.75)"),
    p95 = sql("quantile_cont(ratio, 0.95)"),
  ) %>%
  collect()

ratio_box

# Draw ratio box plot
ratio_box %>%
  ggplot(aes(x = "", ymin = p05, lower = q1, middle = med, upper = q3, ymax = p95)) +
  geom_boxplot(stat = "identity",
               fill = "steelblue",
               width = 0.4) +
  geom_hline(yintercept = 1,
             linetype = "dashed",
             color = "red") +
  scale_y_log10(breaks = c(0.5, 1, 2, 5, 10, 20, 50),
                labels = label_number()) +
  labs(
    title = "Charge-to-allowed ratio",
    y = "Submitted Charge / Allowed Amount (log10 scale)",
    x = NULL
  )
ggsave("outputs/eda/ratio_box.png", width = 8, height = 6)

# Ratio spread per service and setting
service_summary <- mdcr_chrg_to_amt_ratio %>%
  filter(!is.na(ratio)) %>%
  group_by(HCPCS_Cd, Place_Of_Srvc) %>%
  summarise(
    n_rows = n(),
    n_distinct_prov = n_distinct(Rndrng_NPI),
    
    median_ratio = sql("quantile_cont(ratio, 0.5)"),
    q1 = sql("quantile_cont(ratio, 0.25)"),
    q3 = sql("quantile_cont(ratio, 0.75)"),
    p95 = sql("quantile_cont(ratio, 0.95)"),
    prop_above_5 = mean(as.numeric(ratio > 5), na.rm = TRUE),
      
    .groups = "drop"
    
  ) %>%
  mutate(
    iqr_ratio = q3 - q1
  ) %>%
  collect()

service_summary

# Ten most variable common services
service_summary %>%
  filter(n_distinct_prov >= 100) %>%
  collect() %>%
  arrange(desc(iqr_ratio)) %>%
  slice_head(n=10)

# Five services with most providers
top_services <- service_summary %>%
  arrange(desc(n_distinct_prov), HCPCS_Cd, Place_Of_Srvc) %>%
  slice_head(n=5) %>%
  select(HCPCS_Cd, Place_Of_Srvc)

# Box stats for top five services
top_box <- mdcr_chrg_to_amt_ratio %>%
  semi_join(
    top_services,
    by = c("HCPCS_Cd", "Place_Of_Srvc"),
    copy = "inline"
  ) %>%
  filter(ratio > 0) %>%
  group_by(HCPCS_Cd, Place_Of_Srvc) %>%
  summarise(
    n = n(),
    p05 = sql("quantile_cont(ratio, 0.05)"),
    q1 = sql("quantile_cont(ratio, 0.25)"),
    med = sql("quantile_cont(ratio, 0.5)"),
    q3 = sql("quantile_cont(ratio, 0.75)"),
    p95 = sql("quantile_cont(ratio, 0.95)"),
    .groups = "drop"
  ) %>%
  collect() %>%
  mutate(service_setting = paste(HCPCS_Cd, Place_Of_Srvc, sep = " / "))

top_box

# Box plot per top service
top_box %>%
  ggplot(aes(x = reorder(service_setting, med),
             ymin = p05, lower = q1, middle = med, upper = q3, ymax = p95)) +
  geom_boxplot(stat = "identity",
               fill = "steelblue") +
  geom_hline(yintercept = 1,
             linetype = "dashed",
             color = "red") +
  scale_y_log10(breaks = c(0.5, 1, 2, 5, 10, 20, 50, 100),
                labels = label_number()) +
  coord_flip() +
  labs(
    title = "Charge-to-allowed ratio for common services",
    x = "HCPCS code / place of services",
    y = "Submitted charge / allowed amount (log10 scale)"
  )
ggsave("outputs/eda/ratio_top_services.png", width = 8, height = 6)


## Time Drift ------------------------------------------------ 
# Define main keys
key = c("Rndrng_NPI", "HCPCS_Cd", "Place_Of_Srvc")

# Filtered data set for analysis  
time_drift_base <- eda_train %>%
  filter(Avg_Sbmtd_Chrg > 0,
         Avg_Mdcr_Alowd_Amt > 0,
         HCPCS_Cd != "Unknown",
         Place_Of_Srvc != "Unknown") %>%
  select(Year, all_of(key), Avg_Sbmtd_Chrg, Avg_Mdcr_Alowd_Amt, Tot_Srvcs) %>%
  compute()

# chrg and allowd_amt medians per Year
raw_base <- time_drift_base %>%
  group_by(Year) %>%
  summarise(
    rows = n(),
    chrg_median = median(Avg_Sbmtd_Chrg, na.rm = TRUE),
    allowd_amt_median = median(Avg_Mdcr_Alowd_Amt, na.rm = TRUE)
  ) %>%
  arrange(Year) %>%
  collect()

# Key uniqueness check
key_counts <- time_drift_base %>%
  group_by(Year, !!!syms(key)) %>%
  summarise(n_rows = n(),
            .groups = "drop") %>%
  compute()

# Check for duplicated rows inside each Year
dupl_summary <- key_counts %>%
  group_by(Year) %>%
  summarise(
    keys = n(),
    dupl_keys = sum(as.integer(n_rows > 1), na.rm = TRUE),
    max_rows = max(n_rows, na.rm = TRUE),
  ) %>%
  arrange(Year) %>%
  collect()

dupl_summary
write_csv(dupl_summary, "outputs/eda/dupl_summary.csv")

# Check number of keys against number of rows before filtering 
all(dupl_summary$keys == raw_base$rows)

# Every row relabelled a year earlier
nxt <- time_drift_base %>%
  mutate(Year = Year - 1L) %>%
  rename(chrg_next = Avg_Sbmtd_Chrg,
         alwd_next = Avg_Mdcr_Alowd_Amt,
         srvcs_next = Tot_Srvcs)

# MAtch each key to next year
pairs <- time_drift_base %>%
  inner_join(nxt, by = c("Year", key)) %>%
  compute()

# Share of rows with next year match
pair_check <- pairs %>%
  count(Year, name = "pairs") %>%
  collect() %>%
  left_join(select(raw_base, Year, rows), by = "Year") %>%
  mutate(coverage_pct = 100 * pairs / rows) %>%
  arrange(Year)

print(pair_check)
write_csv(pair_check, "outputs/eda/pair_check.csv")

# Check pair counts and years
stopifnot(
  all(pair_check$pairs <= pair_check$rows),
  !(max(train_years) %in% pair_check$Year),
  nrow(pair_check) == length(train_years) - 1
)

# Compute log difference for charge and allowed amount
pairs <- pairs %>%
  mutate(d_chrg = log(chrg_next) - log(Avg_Sbmtd_Chrg),
         d_alwd = log(alwd_next) - log(Avg_Mdcr_Alowd_Amt),
         weight = (Avg_Mdcr_Alowd_Amt * Tot_Srvcs + alwd_next * srvcs_next) / 2)

pairs %>% head(10) %>% collect()

# Summaries statistics for each year
year_stats <- pairs %>%
  group_by(Year) %>%
  summarise(
    n_pairs = n(),
    
    up_chrg = mean(as.integer(d_chrg > 0)),
    equal_chrg = mean(as.integer(d_chrg == 0)),
    down_chrg = mean(as.integer(d_chrg < 0)),
    equal_alwd = mean(as.integer(d_alwd == 0)),
    
    median_chrg = median(d_chrg),
    median_alwd = median(d_alwd),
    
    mean_chrg = mean(d_chrg),
    mean_alwd = mean(d_alwd),
    
    weight_mean_chrg = sum(weight * d_chrg) / sum(weight),
    weight_mean_alwd = sum(weight * d_alwd) / sum(weight)
  ) %>%
  arrange(Year) %>%
  collect()

write_csv(year_stats, "outputs/eda/year_stats.csv")

# Series to turn into indexes
series <- c("mean_chrg", "mean_alwd", "weight_mean_chrg", "weight_mean_alwd") 

# Chain yearly changes into indexes
index_tbl <- year_stats %>%
  select(Year, all_of(series)) %>%
  mutate(Year = Year + 1L) %>%
  
  bind_rows(tibble(Year = 2017L,
                   mean_chrg = 0, mean_alwd = 0,
                   weight_mean_chrg = 0,
                   weight_mean_alwd = 0)) %>%
  arrange(Year) %>%
  mutate(across(all_of(series), ~ 100 * exp(cumsum(.x)),
                .names = "index_{.col}")) 

print(index_tbl)

# Check index table shape
stopifnot(
  nrow(index_tbl) == 6,
  all(index_tbl$Year == 2017:2022),
  all(index_tbl[index_tbl$Year == 2017, paste0("index_", series)] == 100),
  !anyNA(index_tbl)
)

## Growth Summary ------------------------------------------------
growth <- index_tbl %>%
  ungroup() %>%
  filter(Year == 2022) %>%
  select(matches("^index_[a-z_]+$")) %>%
  select(starts_with("index_")) %>%
  mutate(across(everything(), list(value = ~ .x,
                                   total = ~ .x / 100 -1,
                                   annual = ~ (.x / 100)^(1 / 5) - 1),
                .names = "{.col}__{.fn}")) %>%
  select(contains("__"))

print(growth, width = Inf)

# One row per index
growth_tbl <- growth %>%
  pivot_longer(everything(),
               names_to = c("index", ".value"),
               names_sep = "__")%>%
  mutate(index = sub("^index_", "", index))

growth_tbl

write_csv(growth_tbl, "outputs/eda/growth.csv")

# Display tabled data
growth_gt <- growth_tbl %>%
  gt() %>%
  fmt_percent(columns = c(total, annual), decimals = 1) %>%
  fmt_number(columns = value, decimals = 1) %>%
  cols_label(index = "Index",
             value = "Index 2022 (2017 = 100)",
             total = paste0("Total growth ", 2017, "–", 2022),
             annual = "Annual growth")
growth_gt
gtsave(growth_gt, "outputs/eda/growth_tbl.html")

# Rebase the raw medians
raw_idx <- raw_base %>%
  arrange(Year) %>%
  mutate(raw_median_chrg = 100 * chrg_median / chrg_median[1],
         raw_median_alwd = 100 * allowd_amt_median / allowd_amt_median[1]) %>%
  select(Year, raw_median_chrg, raw_median_alwd)

# Raw_geometric_mean
raw_geo <- time_drift_base %>%
  group_by(Year) %>%
  summarise(gm_chrg = exp(mean(log(Avg_Sbmtd_Chrg), na.rm = TRUE)),
            gm_alwd = exp(mean(log(Avg_Mdcr_Alowd_Amt), na.rm = TRUE))) %>%
  collect() %>%
  arrange(Year) %>%
  mutate(raw_geo_chrg = 100 * gm_chrg / gm_chrg[1],
         raw_geo_alwd = 100 * gm_alwd / gm_alwd[1]) %>%
  select(Year, raw_geo_chrg, raw_geo_alwd)

# One table with all series
compare_tbl <- index_tbl %>%
  select(Year, starts_with("index_")) %>%
  left_join(raw_idx, by = "Year") %>%
  left_join(raw_geo, by = "Year")

stopifnot(nrow(compare_tbl) == 6, !anyNA(compare_tbl))

# Add mix effect
compare_tbl <- compare_tbl %>%
  mutate(mix_chrg = 100 * raw_geo_chrg / index_mean_chrg,
         mix_alwd = 100 * raw_geo_alwd / index_mean_alwd)

print(compare_tbl, width = Inf)
write_csv(compare_tbl, "outputs/eda/compare.csv")

# Prepare data for plotting  
compare_long <- compare_tbl %>%
  select(Year, index_mean_chrg, index_weight_mean_chrg, raw_median_chrg, raw_geo_chrg) %>%
  pivot_longer(-Year, names_to = "series", values_to = "level")

# Line plot
compare_long %>%
  ggplot(aes(Year, level, colour = series)) +
  geom_hline(yintercept = 100, linetype = "dashed", colour = "grey60") +
  geom_line() +
  geom_point() +
  labs(title = "Submitted charge: raw vs like-for-like (2017 = 100)",
       x = "Years", y = "Index 2022 (2017 = 100)", colour = NULL)
ggsave("outputs/eda/raw_vs_index.png", width = 8, height = 6)


## Pricing Regimes ---------------------------------------------------------
# Sanity check
eda_train %>% count(HCPCS_Drug_Ind, Place_Of_Srvc,
                    Rndrng_Prvdr_Mdcr_Prtcptg_Ind)%>% collect()

eda_train %>% count(HCPCS_Drug_Ind) %>% collect()
eda_train %>% count(Place_Of_Srvc) %>% collect()
eda_train %>% count(Rndrng_Prvdr_Mdcr_Prtcptg_Ind) %>% collect()

# Label each row's pricing regime
prcng_reg_base <- eda_train %>%
  select(Year, Rndrng_NPI, HCPCS_Cd, HCPCS_Drug_Ind, Place_Of_Srvc,
         Rndrng_Prvdr_Mdcr_Prtcptg_Ind, Avg_Sbmtd_Chrg,
         Avg_Mdcr_Alowd_Amt, Avg_Mdcr_Pymt_Amt) %>%
  
  mutate(ratio = if_else(Avg_Mdcr_Alowd_Amt > 0,
                         Avg_Sbmtd_Chrg / Avg_Mdcr_Alowd_Amt, NA_real_),
         drug = if_else(HCPCS_Drug_Ind == "Y", "drug", "non-drug"),
         no_cs = if_else(Avg_Sbmtd_Chrg > 0 &
                           abs(Avg_Mdcr_Pymt_Amt - Avg_Mdcr_Alowd_Amt) < 0.01, "no cost_sharing", "cost_sharing"),
         setting = if_else(Place_Of_Srvc == "F", "facility", "non-facility"),
         partic = if_else(Rndrng_Prvdr_Mdcr_Prtcptg_Ind == "Y", "participating", "non-participating"),
         regime = case_when(drug == "drug" ~ "drug",
                            no_cs == "no cost_sharing" ~ "no cost_sharing",
                            setting == "facility" ~ "PFS facility",
                            TRUE ~ "PFS non-facility"),
         tail_sub1 = Avg_Sbmtd_Chrg < 1,
         tail_ratio10 = !is.na(ratio) & ratio > 10) %>%
  compute()

print(prcng_reg_base, width = Inf)

# Most common payment to allowed shares
prcng_reg_base %>%
  mutate(p = round(Avg_Mdcr_Pymt_Amt / Avg_Mdcr_Alowd_Amt, 2)) %>%
  count(Year, p) %>%
  collect() %>%
  group_by(Year) %>%
  slice_max(n, n = 6) %>%
  arrange(Year, desc(n)) %>%
  print(n = Inf)

# Code group mix by cost-sharing
prcng_reg_base %>%
  count(no_cs, code_group = substr(HCPCS_Cd, 1, 1)) %>%
  collect() %>%
  group_by(no_cs) %>%
  mutate(pct = 100 * n / sum(n)) %>%
  arrange(no_cs, desc(n))

# One table for all dimensions
prcng_reg_base_long <- prcng_reg_base %>%
  select(Avg_Sbmtd_Chrg, tail_sub1, tail_ratio10, drug, no_cs,
         setting, partic, regime) %>%
  pivot_longer(c(drug, no_cs, setting, partic, regime),
               names_to = "dimension", values_to = "segment")
prcng_reg_base_long %>% print(n = 20)

# Segment sizes and tail-lift table
lift_tb <- prcng_reg_base_long %>%
  group_by(dimension, segment) %>%
  summarise(n_all = n(),
            n_sub1 = sum(as.integer(tail_sub1), na.rm = TRUE),
            n_ratio10 = sum(as.integer(tail_ratio10), na.rm = TRUE),
            .groups = "drop") %>%
  collect() %>%
  group_by(dimension) %>%
  mutate(share_all = n_all / sum(n_all),
         share_sub1 = n_sub1 / sum(n_sub1),
         share_ratio10 = n_ratio10 / sum(n_ratio10),
         lift_sub1 = share_sub1 / share_all,
         lift_ratio10 = share_ratio10 / share_all,
         rate_sub1 = 100 * n_sub1 / n_all) %>%
  ungroup() %>%
  arrange(dimension, desc(lift_sub1))

print(lift_tb, width = Inf)
write_csv(lift_tb, "outputs/eda/lift.csv")

# Check identity of tail counts
lift_tb %>%
  group_by(dimension) %>%
  summarise(s = sum(share_all),
            sub_1 = sum(n_sub1),
            n_ratio10 = sum(n_ratio10))

# Segment overlay
overlay <- prcng_reg_base_long %>%
  filter(Avg_Sbmtd_Chrg > 0) %>%
  mutate(bin = floor(log10(Avg_Sbmtd_Chrg) / 0.1) * 0.1)  %>%
  count(dimension, segment, bin) %>%
  collect() %>%
  group_by(dimension, segment) %>%
  mutate(share = n / sum(n)) %>%
  ungroup()

# Plot submitted cherge by price segment
overlay %>%
  ggplot(aes(x = 10^(bin + 0.05), y = share, colour = segment)) +
  geom_step() +
  scale_x_log10(breaks = c(0.01, 1, 100, 1000, 10000),
                labels = c("$0.01", "$1", "$100", "$1k", "$10k")) +
  facet_wrap(~ dimension, ncol = 2) +
  labs(
    title = "Submitted charge by pricing segments (2017-2022)",
    x = "Average submitted charge",
    y = "Share of segment rows"
  )
ggsave("outputs/eda/overlay.png", width = 8, height = 6)

# Regime summary
regime_summary <- prcng_reg_base %>%
  group_by(regime) %>%
  summarise(n_rows = n(),
            n_npi = n_distinct(Rndrng_NPI),
            n_codes = n_distinct(HCPCS_Cd),
            p05_chrg = sql("quantile_cont(Avg_Sbmtd_Chrg, 0.05)"),
            med_chrg = sql("quantile_cont(Avg_Sbmtd_Chrg, 0.5)"),
            p95_chrg = sql("quantile_cont(Avg_Sbmtd_Chrg, 0.95)"),
            med_ratio = sql("quantile_cont(ratio, 0.5)"),
            pct_sub1 = 100 * mean(as.double(tail_sub1), na.rm = TRUE),
            pct_rt10 = 100 * mean(as.double(tail_ratio10), na.rm = TRUE)) %>%
  collect() %>%
  mutate(spread_decades = log10(p95_chrg / p05_chrg)) %>%
  arrange(desc(n_rows))

print(regime_summary, width = Inf)
write_csv(regime_summary, "outputs/eda/regime_summary.csv")


# Limiting charge
lim <- prcng_reg_base %>%
  filter(ratio > 0) %>%
  group_by(partic) %>%
  summarise(n_rows = n(),
            n_npi = n_distinct(Rndrng_NPI),
            q25 = sql("quantile_cont(ratio, 0.25)"),
            med = sql("quantile_cont(ratio, 0.5)"),
            q75 = sql("quantile_cont(ratio, 0.75)"),
            pct_less = 100 * mean(as.double(ratio <= 1.155), na.rm = TRUE),
            pct_range = 100 * mean(as.double(ratio >= 1 & ratio < 1.5), na.rm = TRUE))%>%
  collect()

print(lim)
write_csv(lim, "outputs/eda/limitting_charge.csv")

# Compare ratio distribution near the limiting charge
prcng_reg_base %>%
  filter(ratio >= 0.8, ratio < 2) %>%
  mutate(bin = floor(ratio / 0.01) * 0.01) %>%
  count(partic, bin) %>%
  collect() %>%
  group_by(partic) %>%
  mutate(share = n / sum(n)) %>%
  ungroup() %>%
  ggplot(aes(bin, share, colour = partic)) +
  geom_step() +
  geom_vline(xintercept = 1.15, linetype = "dashed")
ggsave("outputs/eda/limitting_charge_hist.png", width = 8, height = 6)


## Variance Ladder ------------------------------------------------
# Select state abbreviation and provider type
prvdr_inf <- eda_train %>%
  distinct(Rndrng_NPI, Year, Rndrng_Prvdr_State_Abrvtn, Rndrng_Prvdr_Type)

# Filtered table for future prediction
predict_tbl_base <- prcng_reg_base %>%
  left_join(prvdr_inf, by = c("Rndrng_NPI", "Year")) %>%
  filter(Avg_Sbmtd_Chrg > 1) %>%
  mutate(pos = Place_Of_Srvc,
         drug = HCPCS_Drug_Ind,
         state = Rndrng_Prvdr_State_Abrvtn,
         specialty = Rndrng_Prvdr_Type,
         y = log(Avg_Sbmtd_Chrg)) %>%
  select(Year, pos, drug, state, specialty, HCPCS_Cd, Rndrng_NPI, regime, y)

# Split the years
fit  <- predict_tbl_base %>% filter(Year <= 2021) %>% compute()
score <- predict_tbl_base %>% filter(Year == 2022) %>% compute()

# Row counts
fit %>% count() %>% collect() # 49153841 == 49,153,841
score %>% count() %>% collect() # 9726048 == 9,726,048

# Missing keys
fit %>%
  summarise(across(c(pos, drug, HCPCS_Cd, Rndrng_NPI),
            ~ sum(as.double(is.na(.x)), na.rm = TRUE))) %>%
  collect()

# Test function
rung_r2 <- function(fit_tbl, score_tbl, keys, rung_name) {
  
  # The baseline model
  y_base_fit <- fit_tbl %>%
    summarise(score = mean(y, na.rm = TRUE)) %>%
    pull(score)
  
  # Tibble one rows per group and average
  group_means <- fit_tbl %>%
    group_by(across(all_of(keys))) %>%
    summarise(group_mean = mean(y, na.rm = TRUE),
              n_fit_group = n(),
              .groups = "drop") %>%
    compute()
  on.exit(dbRemoveTable(con, remote_name(group_means)), add = TRUE)
  
  n_groups <- group_means %>% count() %>% pull(n)
  
  # Score the rows the means were built on
  in_samp <- fit_tbl %>%
    inner_join(group_means, by = keys) %>%
    summarise(n_row = n(),
              sum_sqrt_errors = sum((y - group_mean)^ 2, na.rm = TRUE),
              sum_sqrt_total = sum((y - !!y_base_fit)^ 2, na.rm = TRUE)) %>%
    collect()
  
  # Score the later year
  out_samp <- score_tbl %>%
    left_join(group_means, by = keys) %>%
    mutate(seen = !is.na(group_mean),
           pred = coalesce(group_mean, !!y_base_fit)) %>%
    summarise(n_rows = n(),
              sum_sqrt_errors = sum((y - pred)^ 2, na.rm = TRUE),
              sum_sqrt_total = sum((y - !!y_base_fit)^ 2, na.rm = TRUE),
              share_seen = mean(as.double(seen), na.rm = TRUE)) %>%
    collect()
  
  # Tibble output
  tibble(rung = rung_name,
         n_groups = as.numeric(n_groups),
         n_row_in_samp = as.numeric(in_samp$n_row),
         n_row_out_samp = as.numeric(out_samp$n_rows),
         r2_in_samp = 1 - in_samp$sum_sqrt_errors / in_samp$sum_sqrt_total,
         r2_out_samp = 1 - out_samp$sum_sqrt_errors / out_samp$sum_sqrt_total,
         gap = r2_in_samp - r2_out_samp,
         share_seen = out_samp$share_seen,
         rmse_out_samp = sqrt(out_samp$sum_sqrt_errors / out_samp$n_rows))
}

# Grouping from coarse to fine
ladder <- list("1 POS" = "pos",
               "2 Drug" = "drug",
               "3 State" = "state",
               "4 Specialty" = "specialty",
               "5 HCPCS" = "HCPCS_Cd",
               "6 HCPCS x POS" = c("HCPCS_Cd", "pos"),
               "7 HCPCS x POS x specialty" = c("HCPCS_Cd", "pos", "specialty"),
               "8 NPI" = "Rndrng_NPI",
               "9 NPI x HCPCS x POS" = c("Rndrng_NPI", "HCPCS_Cd", "pos"))

# Test rung 5 only
rung_r2(fit, score, ladder[["5 HCPCS"]], "5 HCPCS")

results <- imap(ladder, \(key, rung_name) rung_r2(fit, score, key, rung_name)) %>%
  list_rbind()

print(results, width = Inf)
write_csv(results, "outputs/eda/ladder.csv")

# Results plot
results %>%
  mutate(rung = factor(rung, levels = rev(names(ladder)))) %>%
  pivot_longer(c(r2_in_samp, r2_out_samp),
               names_to = "sample",
               values_to = "r2") %>%
  ggplot(aes(x = r2, y = rung)) +
  geom_line(aes(group = rung), colour = "grey60") +
  geom_point(aes(colour = sample), size = 2.5) +
  labs(
    title = "Share of varianace in log charge explained by each grouping",
    x = expression("Coefficient of determination -- " * R^2),
    y = NULL
  )
ggsave("outputs/eda/ladder.png", width = 8, height = 6)

regime_rungs <- ladder[c("5 HCPCS", "6 HCPCS x POS", "8 NPI")]

# Re-run rungs within each regime
by_regime <- map(c("drug", "no cost_sharing",
                   "PFS facility", "PFS non-facility"), \(drug) {
                     fit_drug <- fit %>% filter(regime == !!drug)
                     score_drug <- score %>% filter(regime == !!drug)
                     imap(regime_rungs, \(key, rung_name) rung_r2(fit_drug, score_drug, key, rung_name)) %>%
                       list_rbind() %>%
                       mutate(regime = drug)
                   }) %>%
  list_rbind()

print(by_regime, width = Inf)
write_csv(by_regime, "outputs/eda/ladder_by_regime.csv")

# Plot 2022 RMSE per regime
by_regime %>%
  mutate(rung = factor(rung, levels = rev(names(regime_rungs)))) %>%
  ggplot(aes(x = rmse_out_samp, y = rung)) +
  geom_point(aes(colour = rung), size = 2.5) +
  facet_wrap( ~ regime) +
  labs(
    title = "Out of sample error in 2022 by regime",
    x = "Out of sample RMSE",
    y = NULL
  )
ggsave("outputs/eda/rmse_by_regime.png", width = 8, height = 6)


## Persistence of Charge ------------------------------------------------
# Filtered dataset
log_chrg_ds <- prcng_reg_base %>%
  filter(Avg_Sbmtd_Chrg > 1) %>%
  mutate(drug = HCPCS_Drug_Ind,
         pos = Place_Of_Srvc,
         y = log(Avg_Sbmtd_Chrg)) %>%
  select(Year, Rndrng_NPI, HCPCS_Cd, pos, drug, regime, y)

# List of keys
key <- c("Rndrng_NPI", "HCPCS_Cd", "pos")

# Copy of data moved one year forward
prev <- log_chrg_ds %>%
  transmute(Rndrng_NPI, HCPCS_Cd, pos, Year = Year + 1, y_prev = y)

print(prev, width = Inf)

# Attache last year y (log Avg_Sbmtd_Chrg)
with_lag <- log_chrg_ds %>%
  left_join(prev, by = c(key, "Year")) %>%
  mutate(has_lag = !is.na(y_prev)) %>%
  compute()

print(with_lag, width = Inf)

# Filter to only rows with lag
pairs <- with_lag %>%
  filter(has_lag) %>%
  mutate(d = y - y_prev) %>%
  compute()

pairs %>% count(Year) %>% arrange(Year) %>% collect()

# Compute lag share in each year
coverage <- with_lag %>%
  filter(Year >= 2018) %>%
  group_by(Year) %>%
  summarise(n_rows = n(),
            n_lag = sum(as.double(has_lag), na.rm = TRUE),
            .groups = "drop") %>%
  mutate(share_lag = n_lag / n_rows) %>%
  arrange(Year) %>%
  collect()

write_csv(coverage, "outputs/eda/lag_coverence.csv")

# Copy moved one year back
nxt <- log_chrg_ds %>%
  transmute(Rndrng_NPI, HCPCS_Cd, pos, Year = Year - 1, stays = 1)

# Compare keys that stay vs leave
log_chrg_ds %>%
  filter(Year <= 2021) %>%
  left_join(nxt, by = c(key, "Year")) %>%
  mutate(stays = !is.na(stays)) %>%
  group_by(stays) %>%
  summarise(n = n(),
            mean_y = mean(y, na.rm = TRUE),
            share_drug = mean(as.double(drug == "Y"), na.rm = TRUE),
            share_fac = mean(as.double(pos == "F"), na.rm = TRUE),
            .groups = "drop") %>%
  collect()

# Check for pairs are close to each other
persist_stats <- function(tbl, ...) {
  tbl %>%
    group_by(...) %>%
    summarise(n_pairs = n(),
              corr = cor(y_prev, y),
              slope = cor(y_prev, y) * sd(y, na.rm = TRUE) / sd(y_prev, na.rm = TRUE),
              same = mean(as.double(abs(d) < 1e-9), na.rm = TRUE),
              up = mean(as.double(d >= 1e-9), na.rm = TRUE),
              down = mean(as.double(d <= -1e-9), na.rm = TRUE),
              med_d = median(d, na.rm = TRUE),
              mean_d = mean(d, na.rm = TRUE),
              .groups = "drop") %>%
    collect()
}

# Stability by year and regime
by_year <- persist_stats(pairs, Year) %>%
  arrange(Year)

by_regime <- persist_stats(pairs, regime)

print(by_year)
print(by_regime)

write_csv(by_year, "outputs/eda/persistence_by_year.csv")
write_csv(by_regime, "outputs/eda/persistence_by_regime.csv")

fit_rows <- log_chrg_ds %>% filter(Year <= 2021)

# Score one guess
score_r2 <- function(tbl, pred_col, label, ybase){
  tbl %>%
    summarise(n_row = n(),
              sum_sqrt_error = sum((y - .data[[pred_col]])^2, na.rm = TRUE),
              sum_sqrt_total = sum((y - !!ybase)^2, na.rm = TRUE)) %>%
    collect() %>%
    mutate(guess = label,
           r2 = 1 - sum_sqrt_error / sum_sqrt_total,
           rmse = sqrt(sum_sqrt_error / n_row), .before = 1)
}

# Score lag-based guesses for one year
lag_guess_r2 <- function(base, with_lag, pairs, score_year) {
  fit_end <- score_year - 1
  fit_rows <- base %>% filter(Year <= fit_end)
  
  # Baseline model
  y_base_fit <- fit_rows %>%
    summarise(score = mean(y, na.rm = TRUE)) %>%
    pull(score)
  
  # Group mean score
  group_mean <- fit_rows %>%
    group_by(HCPCS_Cd, pos) %>%
    summarise(group_mean_score = mean(y, na.rm = TRUE),
              .groups = "drop") %>%
    compute()
  
  # Yearly change 
  drift <- pairs %>%
    filter(Year <= fit_end) %>%
    summarise(med = median(d, na.rm = TRUE)) %>%
    pull(med)
  
  # Guesses for 2022 rows
  score_22 <- with_lag %>%
    filter(Year == score_year) %>%
    left_join(group_mean, by = c("HCPCS_Cd", "pos")) %>%
    mutate(p1 = coalesce(y_prev, !!y_base_fit),
           p2 = coalesce(y_prev, group_mean_score, !!y_base_fit),
           p3 = coalesce(y_prev + !!drift, group_mean_score, !!y_base_fit)) %>%
    compute()
  
  bind_rows(score_r2(score_22, "p1", "P1 lag, else baseline", ybase = y_base_fit),
            score_r2(score_22 %>% filter(has_lag), "p1", "P1, rows with lag only", ybase = y_base_fit),
            score_r2(score_22, "p2", "P2 lag, else HCPCS x POS mean", ybase = y_base_fit),
            score_r2(score_22, "p3", "P3 lag + drift, else HCPCS x POS mean", ybase = y_base_fit)) %>%
    mutate(score_year = score_year, drift = drift, .before = 1)
}

# Score guesses on 2022
lag_guesses <- lag_guess_r2(log_chrg_ds, with_lag, pairs, 2022)
write_csv(lag_guesses, "outputs/eda/lag_guesses.csv")

# Check distance from average
resid <- pairs %>%
  group_by(Year, HCPCS_Cd, pos) %>%
  mutate(r_prev = y_prev - mean(y_prev, na.rm = TRUE),
         r_now = y - mean(y, na.rm = TRUE)) %>%
  ungroup() %>%
  compute()

# Within service correlation per year
within <- resid %>%
  group_by(Year) %>%
  summarise(within_corr = cor(r_prev, r_now),
            slope = cor(y_prev, y) * sd(y, na.rm = TRUE) / sd(y_prev, na.rm = TRUE),
            .groups = "drop") %>%
  arrange(Year) %>%
  collect()

write_csv(within, "outputs/eda/within_service_corr.csv")

# Change by last-year gap bins
rtm <- resid %>%
  mutate(bin = ceiling(30 * cume_dist(r_prev))) %>%
  group_by(bin) %>%
  summarise(n = n(),
            mean_r_prev = mean(r_prev, na.rm = TRUE),
            mean_d = mean(d, na.rm = TRUE),
            .groups = "drop") %>%
  arrange(bin) %>%
  collect()

print(rtm)
write_csv(rtm, "outputs/eda/regression_to_mean.csv")

# Plot pull back to average
rtm %>%
  ggplot(aes(x = mean_r_prev, y = mean_d)) +
  geom_hline(yintercept = 0, colour = "grey60") +
  geom_line(colour = "grey60") +
  geom_point(size = 2.5) +
  labs(title = "Prices move back towards the service average.",
       x = "How far above its service's average the row was last year (log)",
       y = "Average change this year (log)")
ggsave("outputs/eda/regression_to_mean.png", width = 8, height = 6)


## Feature Audit -----------------------------------------------------------

keys <- c("Rndrng_NPI", "HCPCS_Cd", "Place_Of_Srvc", "Year")

# Check one row per key
n_train <- eda_train %>% count() %>% pull(n)
n_keys <- eda_train %>% distinct(across(all_of(keys))) %>% count() %>% pull(n)

stopifnot(n_train == n_keys)

# Add regime label to training rows
full_for_analys <- eda_train %>%
  left_join(prcng_reg_base %>% select(all_of(keys), regime), by = keys) %>%
  compute()

# Joins must keep row count
stopifnot(full_for_analys %>% count() %>% pull(n) == n_train)

# Select state abbreviation and provider type
stdzd_col <- eda_train %>%
  select(Rndrng_NPI, HCPCS_Cd, Place_Of_Srvc, Year, Avg_Mdcr_Stdzd_Amt, Tot_Benes, Tot_Srvcs, Tot_Bene_Day_Srvcs,
           Rndrng_Prvdr_State_Abrvtn)

# Base dataset for analysis
pay_base_tbl <- prcng_reg_base %>%
  left_join(stdzd_col, by = c("Rndrng_NPI", "HCPCS_Cd", "Place_Of_Srvc", "Year")) %>%
  filter(Avg_Sbmtd_Chrg > 1) %>%
  mutate(y = log(Avg_Sbmtd_Chrg),
         log_alwd = if_else(Avg_Mdcr_Alowd_Amt > 0, log(Avg_Mdcr_Alowd_Amt), NA),
         log_pymt = if_else(Avg_Mdcr_Pymt_Amt > 0, log(Avg_Mdcr_Pymt_Amt), NA),
         log_stdzd = if_else(Avg_Mdcr_Stdzd_Amt > 0, log(Avg_Mdcr_Stdzd_Amt), NA),
         ratio = if_else(Avg_Mdcr_Alowd_Amt > 0, Avg_Sbmtd_Chrg / Avg_Mdcr_Alowd_Amt, NA),
         pay_share = if_else(Avg_Mdcr_Alowd_Amt > 0, Avg_Mdcr_Pymt_Amt / Avg_Mdcr_Alowd_Amt, NA),
         geo_adj_ratio = if_else(Avg_Mdcr_Pymt_Amt > 0, Avg_Mdcr_Stdzd_Amt / Avg_Mdcr_Pymt_Amt, NA),
         log_bens = log(Tot_Benes),
         log_srvc = log(Tot_Srvcs),
         log_day_srvc = log(Tot_Bene_Day_Srvcs),
         pos = Place_Of_Srvc,
         drug = HCPCS_Drug_Ind,
         state = Rndrng_Prvdr_State_Abrvtn) %>%
  select(Year, Rndrng_NPI, HCPCS_Cd, pos, drug, state, regime, log_alwd, log_pymt,
         log_stdzd, ratio, pay_share, geo_adj_ratio, log_bens, log_srvc, log_day_srvc, y) %>%
  compute()

print(pay_base_tbl, width = Inf)

# Check both tables cober 2017-2022
for (tbl in list(full_for_analys, pay_base_tbl)) {
  years <- tbl %>% summarise(low = min(Year, na.rm = TRUE),
                             high = max(Year, na.rm = TRUE)) %>%
    collect()
  stopifnot(years$low == 2017, years$high == 2022)
}

n_rows <- full_for_analys %>% count() %>% pull(n)

# Columns which hold text
chr_cols <- full_for_analys %>% head(1) %>%
  collect() %>%
  select(where(is.character)) %>%
  names()

# Turn one summary row into long table
summ_row <- function(one_row, value_name) {
  one_row %>%
    collect() %>%
    mutate(across(everything(), as.numeric)) %>%
    pivot_longer(everything(), names_to = "column", values_to = value_name)
}

# Distinct values per column
distinct_tbl <- full_for_analys %>%
  summarise(across(everything(), ~n_distinct(.x))) %>%
  summ_row("n_distinct")

# Missing values per column
na_tbl <- full_for_analys %>%
  summarise(across(everything(), ~sum(as.double(is.na(.x)), na.rm = TRUE))) %>%
  summ_row("n_na")

# Unknown fills per text column
unknown_tbl <- full_for_analys %>%
  summarise(across(all_of(chr_cols), ~ sum(as.double(.x == "Unknown"), na.rm = TRUE))) %>%
              summ_row("n_unknown")

# Combine colum profile stats
profile <- distinct_tbl %>%
  left_join(na_tbl, by = "column") %>%
  left_join(unknown_tbl, by = "column") %>%
  mutate(n_unknown = coalesce(n_unknown, 0),
         share_missing = (n_na + n_unknown) / n_rows,
         rows_per_value = n_rows / n_distinct) %>%
  arrange(desc(n_distinct))

print(profile, n = Inf, width = Inf)
write_csv(profile, "outputs/eda/profile.csv")

# Top five providers countries
full_for_analys %>% count(Rndrng_Prvdr_Cntry, sort = TRUE) %>%
  head(5) %>%
  collect()

# Find the repeats
depends_on <- function(tbl, a, b) {
  tbl %>%
    distinct(Year, .data[[a]], .data[[b]]) %>%
    count(Year, .data[[a]], name = "n_b") %>%
    summarise(n_a = n(),
              n_multi = sum(as.double(n_b > 1), na.rm = TRUE),
              max_b = max(n_b, na.rm = TRUE)) %>%
    collect() %>%
    mutate(a = a,
           b = b,
           share_multi = n_multi / n_a, .before = 1)
}

# Column pairs to test
def_pairs <- tribble(
  ~a,                          ~b,
  "Rndrng_Prvdr_State_Abrvtn", "Rndrng_Prvdr_State_FIPS",
  "Rndrng_Prvdr_RUCA", "Rndrng_Prvdr_RUCA_Desc",
  "HCPCS_Cd", "HCPCS_Desc",
  "HCPCS_Cd", "HCPCS_Drug_Ind",
  "Rndrng_Prvdr_Zip5", "Rndrng_Prvdr_State_Abrvtn",
  "Rndrng_NPI", "Rndrng_Prvdr_Type",
  "Rndrng_NPI", "Rndrng_Prvdr_State_Abrvtn",
  "Rndrng_NPI", "Rndrng_Prvdr_Ent_Cd",
  "Rndrng_NPI", "Rndrng_Prvdr_Mdcr_Prtcptg_Ind"
  )

# Run check for every pair
dep_results <- pmap_dfr(def_pairs, function(a, b) depends_on(full_for_analys, a, b))

print(dep_results, width = Inf)
write_csv(dep_results, "outputs/eda/dependencies.csv")

# Check if four amounts move together
money_corr <- pay_base_tbl %>%
  summarise(y_log_alwd = cor(y, log_alwd),
            y_log_pymt = cor(y, log_pymt),
            y_log_stdzd = cor(y, log_stdzd),
            log_alwd_pymt = cor(log_alwd, log_pymt),
            log_alwd_stdzd = cor(log_alwd, log_stdzd),
            log_pymt_stdzd = cor(log_pymt, log_stdzd)) %>%
  collect()

# Check what share of the allowed amount does Medicare pay
pay_stats <- function(tbl, ...) {
  tbl %>%
    filter(!is.na(pay_share)) %>%
    group_by(...) %>%
    summarise(n_rows = n(),
              q05 = quantile(pay_share, 0.05, na.rm = TRUE),
              med = median(pay_share, na.rm = TRUE),
              q95 = quantile(pay_share, 0.95, na.rm = TRUE),
              share_full = mean(as.double(abs(pay_share - 1) < 1e-6), na.rm = TRUE),
              .groups = "drop") %>%
    collect()
}

# Payment share be regime and year
pay_by_regime <- pay_stats(pay_base_tbl, regime)
pay_by_year <- pay_stats(pay_base_tbl, Year) %>%
  arrange(Year)

# Median geographic adjustment per state
geo_by_state <- pay_base_tbl %>%
  filter(!is.na(geo_adj_ratio)) %>%
  group_by(state) %>%
  summarise(n_rows = n(),
            med_geo_adj_ratio = median(geo_adj_ratio, na.rm = TRUE),
            .groups = "drop") %>%
  arrange(med_geo_adj_ratio) %>%
  collect()

# Correlations among volume counts
vol_corr <- pay_base_tbl %>%
  summarise(corr_ben_srvcs = cor(log_bens, log_srvc),
            corr_ben_day = cor(log_bens, log_day_srvc),
            corr_srvcs_day = cor(log_srvc, log_day_srvc),
            corr_y_srvcs = cor(y, log_srvc)) %>%
  collect()

print(money_corr, width = Inf)
write_csv(money_corr, "outputs/eda/money_corr.csv")
print(pay_by_regime, width = Inf)
write_csv(pay_by_regime, "outputs/eda/pay_by_regime.csv")
print(pay_by_year, width = Inf)
write_csv(pay_by_year, "outputs/eda/pay_by_year.csv")
print(vol_corr, width = Inf)
write_csv(vol_corr, "outputs/eda/vol_corr.csv")
print(geo_by_state, n = 5)
write_csv(geo_by_state, "outputs/eda/geo_by_state.csv")
print(tail(geo_by_state, 5))

# What is the allowed amount worth
score_r2 <- function(tbl, pred_col, label, y_base) {
  tbl %>%
    summarise(n_rows = n(),
              sum_sqrt_error = sum((y - .data[[pred_col]])^2, na.rm = TRUE),
              sum_sqrt_total = sum((y - !!y_base)^2, na.rm = TRUE)) %>%
    collect() %>%
    mutate(guess = label,
           r2 = 1 - sum_sqrt_error / sum_sqrt_total,
           rmse = sqrt(sum_sqrt_error / n_rows), .before = 1)
}

# Score allowed amount guesses for one year
audit_scores <- function(base, score_year) {
  stopifnot(score_year <= 2022)
  fit_rows <- base %>% filter(Year < score_year)
  
  # The baseline
  y_base_fit <- fit_rows %>%
    summarise(score = mean(y, na.rm = TRUE)) %>%
    pull(score)
  
  # Gap between log charge and log allowed
  gap_btw <- fit_rows %>%
    summarise(m = mean(y - log_alwd, na.rm = TRUE)) %>%
    pull(m)
  
  # Per service and place
  group_mean <- fit_rows %>%
    group_by(HCPCS_Cd, pos) %>%
    summarise(mean_y = mean(y, na.rm = TRUE),
              mean_gap = mean(y - log_alwd, na.rm = TRUE),
              .groups = "drop") %>%
    compute()
  on.exit(dbRemoveTable(con, dbplyr::remote_name(group_mean)), add = TRUE)
  
  # Last year's allowed amount for the same key
  key <- c("Rndrng_NPI", "HCPCS_Cd", "pos")
  prev_a <- base %>%
    transmute(Rndrng_NPI, HCPCS_Cd, pos, Year = Year + 1L, log_alwd_prev = log_alwd)
  
  # Every row for 2022 with best guess
  score_22 <- base %>%
    filter(Year == score_year) %>%
    left_join(prev_a, by = c(key, "Year")) %>%
    left_join(group_mean, by = c("HCPCS_Cd", "pos")) %>%
    mutate(g0 = coalesce(mean_y, !!y_base_fit),
           g1 = coalesce(log_alwd + !!gap_btw, !!y_base_fit),
           g2 = coalesce(log_alwd + mean_gap, log_alwd + !!gap_btw, mean_y, !!y_base_fit),
           g3 = coalesce(log_alwd_prev + mean_gap, log_alwd_prev + !!gap_btw, mean_y, !!y_base_fit),
           g4 = coalesce(log_alwd + log(ratio), !!y_base_fit)) %>%
    compute()
  on.exit(dbRemoveTable(con, dbplyr::remote_name(score_22)), add = TRUE)

  # Row count must not change
  n_score <- base %>%
    filter(Year == !!score_year) %>%
    count() %>%
    pull(n)
  stopifnot(score_22 %>% count() %>% pull(n) == n_score)
  
  # Share of rows that have last year'a allowed amount
  share_log_alwd <- score_22 %>%
    summarise(mean_log_alwd = mean(as.double(!is.na(log_alwd_prev)), na.rm = TRUE)) %>%
    pull(mean_log_alwd)
  
  guesses <- c(g0 = "G0 service average",
               g1 = "G1 same year + overall gap",
               g2 = "G2 same year + service gap",
               g3 = "G3 last year + service gap",
               g4 = "G4 leak")
  
  # Score every guess
  imap_dfr(guesses, ~score_r2(score_22, .y, .x, y_base_fit)) %>%
    mutate(score_year = score_year,
           share_log_alwd = share_log_alwd,
           .before = 1)
}

# Audit the 2022 scores
res22 <- audit_scores(pay_base_tbl, 2022)
print(res22, width = Inf)

# Repeat audit for 2018-2022
res_all <- map_dfr(2018:2022, ~audit_scores(pay_base_tbl, .x))
saveRDS(res_all, "outputs/eda/a7_audit_results.rds")

filt_rows <- pay_base_tbl %>% filter(Year <= 2021)

# Gaps from service year averages
resid_7 <- filt_rows %>%
 filter(!is.na(log_alwd)) %>%
 group_by(Year, HCPCS_Cd, pos) %>%
 mutate(r_y = y - mean(y, na.rm = TRUE),
        r_log_alwd = log_alwd - mean(log_alwd, na.rm = TRUE),
        r_srvc = log_srvc - mean(log_srvc, na.rm = TRUE)) %>%
 ungroup() %>%
 compute()

# Within group correlations per subgroup
within_stats <- function(tbl, ...) {
  tbl %>%
    group_by(...) %>%
    summarise(n_rows = n(),
              within_log_alwd = cor(r_y, r_log_alwd),
              within_resid_srvc = cor(r_y, r_srvc),
              .groups = "drop") %>%
    collect()
}

# Within correlations, overall and regime
within_all <- within_stats(resid_7)
within_regime <- within_stats(resid_7, regime)
print(within_all)
write_csv(within_all, "outputs/eda/within_corr_all.csv")
print(within_regime)
write_csv(within_regime, "outputs/eda/within_corr_regime.csv")

# Decision for every column
audit <- tribble(
  ~column,                          ~group,     ~known,   ~decision,   ~reason,
  "Year",                           "time",     "before", "keep",      "time index; used for splits",
  "regime",                         "service",  "before", "keep",      "made from the keys",
  "Rndrng_NPI",                     "id",       "before", "transform", "too many values; as a key",
  "Rndrng_Prvdr_Last_Org_Name",     "id",       "before", "drop",      "repeats the provider id",
  "Rndrng_Prvdr_First_Name",        "id",       "before", "drop",      "repeats the provider id",
  "Rndrng_Prvdr_MI",                "id",       "before", "drop",      "repeats the provider id",
  "Rndrng_Prvdr_Crdntls",           "id",       "before", "drop",      "repeats the provider id",
  "Rndrng_Prvdr_Ent_Cd",            "provider", "before", "keep",      "provider identifier",
  "Rndrng_Prvdr_St1",               "address",  "before", "drop",      "too many values for each street",
  "Rndrng_Prvdr_City",              "address",  "before", "drop",      "will be covered by zip and state",
  "Rndrng_Prvdr_State_Abrvtn",      "address",  "before", "keep",      "used as state",
  "Rndrng_Prvdr_State_FIPS",        "address",  "before", "drop",      "repeats state abbreviation",
  "Rndrng_Prvdr_Zip5",              "address",  "before", "transform", "too many values; grouped into regions",
  "Rndrng_Prvdr_RUCA",              "address",  "before", "keep",      "rural/urban codes",
  "Rndrng_Prvdr_RUCA_Desc",         "address",  "before", "drop",      "repeats code",
  "Rndrng_Prvdr_Cntry",             "address",  "before", "drop",      "almost one value; check counts",
  "Rndrng_Prvdr_Type",              "provider", "before", "keep",      "specialty",
  "Rndrng_Prvdr_Mdcr_Prtcptg_Ind",  "provider", "before", "keep",      "Medicare participation flag",
  "HCPCS_Cd",                       "service",  "before", "transform", "many values; as a key or encoder",
  "HCPCS_Desc",                     "service",  "before", "drop",      "repeats the code",
  "HCPCS_Drug_Ind",                 "service",  "before", "keep",      "drug flag",
  "Place_Of_Srvc",                  "service",  "before", "keep",      "State facility or non-facility",
  "Tot_Benes",                      "volume",   "after",  "lag",       "same year result",
  "Tot_Srvcs",                      "volume",   "after",  "lag",       "same year result",
  "Tot_Bene_Day_Srvcs",             "volume",   "after",  "lag",       "same year result",
  "Avg_Sbmtd_Chrg",                 "target",   "after",  "target",    "what were predicted",
  "Avg_Mdcr_Alowd_Amt",             "money",    "after",  "lag",       "same year result",
  "Avg_Mdcr_Pymt_Amt",              "money",    "after",  "lag",       "same year result",
  "Avg_Mdcr_Stdzd_Amt",             "money",    "after",  "lag",       "same year result",
)

# Column missing from audit
setdiff(colnames(full_for_analys), audit$column)

# Audit covers each column once
stopifnot(setequal(audit$column, colnames(full_for_analys)),
          !anyDuplicated(audit$column),
          all(audit$decision %in% c("keep", "transform", "lag", "drop", "target")))

# Add profile stats to audit
inventory <- audit %>% left_join(profile, by = "column")
inventory %>% count(decision)
print(inventory, n = Inf, width = Inf)
saveRDS(inventory, "outputs/eda/inventory.rds")

# Drop the EDA temp tables
for (tbl_name in grep("^dbplyr_", dbListTables(con), value = TRUE)) {
  dbRemoveTable(con, tbl_name)
}

# Summary of EDA decisions
decisions <- tribble(
  ~step,               ~finding,                                    ~decision,
  "Time Drift",        "charges drift ~ +2.2% a year",              "features from t-1 only; check bias",
  "Pricing Regimes",   "drug / no cosr sharing / facility differ",  "is_drug, is_fac; report by regime",
  "Variance Ladder",   "HCPCS x POS explains most variance",        "group median as feature",
  "Price Persistence", "last year's charge is very persistent",     "lag_y feature",
  "Feature Audit",     "allowed/payment/stdzd are same",            "drop",
  "Feature Audit",     "volume columns",                            "last year's values only",
  "Feature Audit",     "lag timing for 2024 holdout",               "2024 feature comes from 2023"  
)

write_csv(decisions, "outputs/decisions.csv")


# Model Development -------------------------------------------------------

## Feature Engineering --------------------------------------------------------
# Folders for each data split
paths <- c(train = "data/train",
          test = "data/eval/test_2023",
          holdout = "data/eval/holdout_2024")

# Register every source
src <- lapply(paths, \(x) open_dataset(x) %>% to_duckdb(con = con))

# Read one year from right split
get_year <- function(year) {
  part <- if(year <= 2022) "train"
          else if (year == 2023) "test"
          else "holdout"
  src[[part]] %>% filter(Year == !!year)
}

# Keep positive charges and log target
prep <- function(tbl) {
  tbl %>%
    filter(Avg_Sbmtd_Chrg > 0) %>%
    mutate(y = log(Avg_Sbmtd_Chrg))
}

# Label each row's pricing regime
add_regime <- function(tbl) {
  tbl %>%
  mutate(regime = case_when(
    HCPCS_Drug_Ind == "Y" ~ "drug",
    abs(Avg_Mdcr_Pymt_Amt - Avg_Mdcr_Alowd_Amt) < 0.01 ~ "no_cs",
    Place_Of_Srvc == "F" ~ "pfs_fac",
    TRUE ~ "pfs_nonfac"
  ))
}

key <- c("Rndrng_NPI", "HCPCS_Cd", "Place_Of_Srvc")

# Build features from prior year only
make_features <- function(target_year) {
  key <- c("Rndrng_NPI", "HCPCS_Cd", "Place_Of_Srvc")
  # Last year's data for features
  hist <- prep(get_year(target_year - 1L))
  # This year's rows to predict
  target <- prep(get_year(target_year)) %>%
    add_regime()
  
  # Last year's charge and volume
  lag_tbl <- hist %>%
    transmute(Rndrng_NPI, HCPCS_Cd, Place_Of_Srvc,
              lag_y = y,
              lag_srvcs = log(Tot_Srvcs + 1))
  
  # Overall median
  global <- hist %>%
    summarise(glob_med = median(y, na.rm = TRUE)) %>%
    pull(glob_med)
  
  # Median per code and place
  med_by_code_place <- hist %>%
    group_by(HCPCS_Cd, Place_Of_Srvc) %>%
    summarise(med_code_place = median(y, na.rm = TRUE),
              row_code_place = n(),
              .groups = "drop")
  
  # Median and no-cost share per code
  med_by_code <- hist %>%
    group_by(HCPCS_Cd) %>%
    summarise(med_code = median(y, na.rm = TRUE),
              nocs_share = mean(ifelse(
                abs(Avg_Mdcr_Pymt_Amt - Avg_Mdcr_Alowd_Amt) < 0.01, 1, 0), na.rm = TRUE),
              .groups = "drop")
  
  # Median per code, place, specialty
  med_by_code_place_spec <- hist %>%
    group_by(HCPCS_Cd, Place_Of_Srvc, Rndrng_Prvdr_Type) %>%
    summarise(med_code_place_spec = median(y, na.rm = TRUE),
              .groups = "drop")
  
  # Provider's usual gap from median
  npi_tbl <- hist %>%
    inner_join(med_by_code_place, by = c("HCPCS_Cd", "Place_Of_Srvc")) %>%
    group_by(Rndrng_NPI) %>%
    summarise(npi_dev = mean(y - med_code_place, na.rm = TRUE),
              npi_n = n(),
              .groups = "drop")
  
  # Join all features to target rows
  target %>%
    select(all_of(key), Year, y, regime, Rndrng_Prvdr_Type, HCPCS_Drug_Ind,
           Rndrng_Prvdr_Ent_Cd, Rndrng_Prvdr_Mdcr_Prtcptg_Ind) %>%
    left_join(lag_tbl, by = key) %>%
    left_join(med_by_code_place, by = c("HCPCS_Cd", "Place_Of_Srvc")) %>%
    left_join(med_by_code, by = "HCPCS_Cd") %>%
    left_join(med_by_code_place_spec, by = c("HCPCS_Cd", "Place_Of_Srvc", "Rndrng_Prvdr_Type")) %>%
    left_join(npi_tbl, by = "Rndrng_NPI") %>%
    mutate(
      seen = !is.na(lag_y),
      is_drug = ifelse(HCPCS_Drug_Ind == "Y", 1, 0),
      is_fac = ifelse(Place_Of_Srvc == "F", 1, 0),
      is_par = ifelse(Rndrng_Prvdr_Mdcr_Prtcptg_Ind == "Y", 1, 0),
      is_org = ifelse(Rndrng_Prvdr_Ent_Cd == "O", 1, 0),
      cell_guess = coalesce(med_code_place_spec, med_code_place, med_code, !!global),
      base = coalesce(lag_y, cell_guess))
}

# Build 2022 features
features_22 <- make_features(2022)

# Check no rows were lost
n_t <- get_year(2022) %>%
  filter(Avg_Sbmtd_Chrg > 0) %>%
  count() %>%
  pull(n)
n_f <- features_22 %>%
  count() %>%
  pull(n)

stopifnot(n_t == n_f)

# Share of seen rows
features_22 %>%
  summarise(seen_share = mean(ifelse(seen, 1, 0)),
            no_cell = sum(ifelse(is.na(med_code_place), 1, 0))) %>%
  collect()


## Sampling, metrics and baseline ----------------------------------------------------

valid_results <- tibble()

# Reproducible sample
samp <- function(tbl, pct) {
  tbl %>%
    filter(sql(paste0("md5_number(concat_ws('~', Rndrng_NPI, HCPCS_Cd, Place_Of_Srvc, Year)) % 100 < ", pct)))
}

 # RMSE, R-squared and bias per group
metrics <- function(df, pred_col, by = character(0)) {
  df %>%
    group_by(across(all_of(by))) %>%
    summarise(n_rows = n(),
              rmse = sqrt(mean((y - .data[[pred_col]])^2)),
              r2 = 1 - sum((y - .data[[pred_col]])^2) / sum((y - mean(y))^2),
              bias = mean(y - .data[[pred_col]]), .groups = "drop") %>%
    mutate(model = pred_col, .before = 1)
}

# Validation set
valid <- make_features(2022L) %>%
  samp(20) %>%
  arrange(Year, Rndrng_NPI, HCPCS_Cd, Place_Of_Srvc) %>%
  collect()

# Score the two simple baselines
valid_results <- bind_rows(metrics(valid, "cell_guess"), metrics(valid, "base"))
valid_results


## XGBoost -----------------------------------------------------

options(pillar.sigfig = 6)

# Model input columns
feat_cols <- c("lag_y", "lag_srvcs", "med_code_place", "row_code_place", "med_code", "nocs_share", "med_code_place_spec",
               "npi_dev", "npi_n", "is_drug", "is_fac", "is_par", "is_org", "base")

# Keep target put of features
stopifnot(!any(c("y", "regime", "Year") %in% feat_cols))

# Sampled features for several years
build_set <- function(years, pct) {
  lapply(years, \(t) make_features(t) %>%
           samp(pct) %>%
           arrange(Year, Rndrng_NPI, HCPCS_Cd, Place_Of_Srvc) %>%
           collect()) %>%
    bind_rows()
}

# Convert data to xgboost format
to_dm <- function(df) {
  xgb.DMatrix(as.matrix(df[feat_cols]),
              label = df$y,
              missing = NA)
}

# Train set 10% of 2018-2021
train <- build_set(2018:2021, 10)
stopifnot(max(train$Year) < min(valid$Year))

# Build xgboost trin and valid metrics
xg_train <- to_dm(train)
xg_valid <- to_dm(valid)

# Starting xgboost settings
params <- list(objective = "reg:squarederror",
               tree_method = "hist",
               learning_rate = 0.1,
               max_depth = 8,
               min_child_weight = 50,
               subsample = 0.8,
               colsample_bytree = 0.8,
               nthread = 4)

set.seed(1)

# Fix xgboost, stop when valid stalls
fit <- xgb.train(params,
                 xg_train,
                 nrounds = 2000,
                 evals = list(train = xg_train,
                              valid = xg_valid),
                 early_stopping_rounds = 50,
                 verbose = 0)

# Best round on validation
best <- xgb.attr(fit, "best_iteration")

# Predict 2022 validation rows
valid$pred <- predict(fit, xg_valid)

# Compare with baselines
bind_rows(valid_results, metrics(valid, "pred"))
metrics(valid, "pred", "regime")
mean(valid$y - valid$pred)

# Compare cell_guess, base, pred within each group
group_metrics <- function(data) {
  data %>%
    summarise(n_rows = n(),
              rmse = sqrt(mean((y - pred)^2)),
              r2 = 1 - sum((y - pred)^2) / sum((y - mean(y))^2),
              bias = mean(y - pred),
              .groups = "drop")
}

# One row per model prediction
pred_long <- valid %>%
  select(y, regime, seen, cell_guess, base, pred) %>%
  pivot_longer(c(cell_guess, base, pred),
               names_to = "model",
               values_to = "pred")

# By regime
pred_long %>%
  group_by(regime, model) %>%
  group_metrics() %>%
  arrange(regime, model)

# Only no_cs
pred_long %>%
  filter(regime == "no_cs") %>%
  group_by(seen, model) %>%
  group_metrics() %>%
  arrange(seen, rmse, model)

# All metrics in one table
detailed_results <- bind_rows(
  metrics(valid, "cell_guess"),
  metrics(valid, "base"),
  metrics(valid, "pred", "seen"), 
  metrics(valid, "pred", "regime")) %>%
  mutate(group = coalesce(as.character(seen), regime, "all"),
         split = case_when(!is.na(seen) ~ "seen",
                           !is.na(regime) ~ "regime",
                           TRUE ~ "overall")) %>%
  select(split, group, model, n_rows, rmse, r2, bias)

detailed_results

# Add xgboost to results
valid_results <- bind_rows(valid_results, metrics(valid, "pred"))
print(valid_results)


## Blending XGBoost with Last Year's Charge ------------------------------------------------------

xcol <- "pred"

# Weight finding function
fit_weight <- function(df) {
  diff <- df[[xcol]] - df$base
  weight <- sum((df$y - df$base) * diff) / sum(diff^2)
  min(max(weight, 0), 1)
}

# One global weight
global_weight <- fit_weight(valid)
valid$blend <- global_weight * valid[[xcol]] + (1 - global_weight) * valid$base

# One weight per seen group
weight_seen <- valid %>%
  mutate(diff = .data[[xcol]] - base) %>%
  group_by(seen) %>%
  summarise(weight = sum((y - base) * diff) / sum(diff^2)) %>%
  mutate(weight = pmin(pmax(weight, 0), 1))

# Blend using the group weigth
valid <- valid %>%
  left_join(weight_seen, by = "seen") %>%
  mutate(blend_seen = weight * .data[[xcol]] + (1 - weight) * base) %>%
  select(-weight)

global_weight
weight_seen

write_csv(tibble(n_train = nrow(train),
                 n_valid = nrow(valid),
                 global_weight = global_weight),
          "outputs/valid_2022_sizes.csv")

# Add blend resutls
valid_results <- bind_rows(valid_results, metrics(valid, "blend_seen"))
print(valid_results)


## Tuning XGBoost ------------------------------------------------------------

# XGBoost grid
grid <- expand.grid(max_depth = c(6, 8),
                    min_child_weight = c(10, 20, 50),
                    subsample = c(0.7, 0.9, 1),
                    colsample_bytree = c(0.6, 0.8),
                    lambda = c(1),
                    alpha = c(0, 0.5))

# Results list and best score
tune_log <- vector("list", nrow(grid))
best_rmse <- Inf

# Try every grid setting
for (i in seq_len(nrow(grid))) {
  # Swap row's settings
  params_try <- modifyList(params, list(max_depth = grid$max_depth[i],
                                        min_child_weight = grid$min_child_weight[i],
                                        subsample = grid$subsample[i],
                                        colsample_bytree = grid$colsample_bytree[i],
                                        lambda = grid$lambda[i],
                                        alpha = grid$alpha[i]))
  set.seed(1)

  # Fir with early stopping
  model_fit <- xgb.train(params_try, xg_train, nrounds = 3000,
                         evals = list(valid = xg_valid),
                         early_stopping_rounds = 50,
                         verbose = 0)
  
  # Validation RMSE for setting
  pred <- predict(model_fit, xg_valid)
  rmse <- sqrt(mean((valid$y - pred)^2))
  best_iter <- as.integer(xgb.attr(model_fit, "best_iteration"))
  
  # Save run's result
  tune_log[[i]] <- tibble(max_depth = params_try$max_depth,
                          min_child_weight = params_try$min_child_weight,
                          subsample = params_try$subsample,
                          colsample_bytree = params_try$colsample_bytree,
                          lambda = params_try$lambda,
                          alpha = params_try$alpha,
                          best_iter = best_iter,
                          rmse = rmse)
  cat(i, "/", nrow(grid),
      "depth", params_try$max_depth,
      "mcw", params_try$min_child_weight,
      "subs", params_try$subsample,
      "col_by_tree", params_try$colsample_bytree,
      "lmbd", params_try$lambda,
      "alpha", params_try$alpha,
      "rmse", round(rmse, 5), "\n")
  
  # Keep best model and settings
  if (rmse < best_rmse) {
    best_rmse <- rmse
    xgb_pred_best <- params_try
    xgb_iter_best <- best_iter
    valid$pred_tuned <- pred
  }
}

# Rank settings by RMSE
tune_tbl <- bind_rows(tune_log) %>% arrange(rmse)
tune_tbl

write_csv(tune_tbl, "outputs/valid_2022_xgb_grid.csv")

# Add tuned xgboost to results
valid_results <- bind_rows(valid_results, metrics(valid, "pred_tuned"))
print(valid_results)


## LightGBM ----------------------------------------------------------------

# LightGBM input matrices
X_train <- as.matrix(train[feat_cols])
X_valid <- as.matrix(valid[feat_cols])

# LightGBM datasets, valid linked to train
train_data <- lgb.Dataset(X_train, label = train$y)
valid_data <- lgb.Dataset.create.valid(train_data, X_valid, label = valid$y)

# Starting LightGBM settings
lgb_params <- list(objective = "regression",
                   metric = "rmse",
                   learning_rate = 0.1,
                   min_data_in_leaf = 50,
                   feature_fraction = 0.8,
                   bagging_fraction = 0.8,
                   bagging_freq = 1,
                   num_threads = 4,
                   seed = 1,
                   deterministic = TRUE,
                   force_row_wise = TRUE)
lgb_best <- Inf

# Try different tree sizes
for (nl in c(63, 255)) {
  lgb_p <- modifyList(lgb_params, list(num_leaves = nl))
  fit_model <- lgb.train(lgb_p,
                         train_data,
                         nrounds = 3000,
                         valids = list(valid = valid_data),
                         early_stopping_rounds = 50,
                         verbose = 0)
  
  # Validation RMSE
  lgb_pred <- predict(fit_model, X_valid)
  lgb_rmse <- sqrt(mean((valid$y - lgb_pred)^2))
  
  # Keep best model and setting
  if (lgb_rmse < lgb_best) {
    lgb_best <- lgb_rmse
    lgb_param_best <- lgb_p
    lgb_iter <- fit_model$best_iter
    lgb_plain_params <- lgb_param_best
    lgb_plain_iter <- lgb_iter
    valid$lgb <- lgb_pred
  }
}

# Add LightGBM to results
valid_results <- bind_rows(valid_results, metrics(valid, "lgb"))
print(valid_results)


## Tuning LightGBM -----------------------------------------------------------

# LightGBM datasets, valid linked to train
# Allow min_data_in_leaf to change
train_data <- lgb.Dataset(X_train, label = train$y,
                          params = list(feature_pre_filter = FALSE))
valid_data <- lgb.Dataset.create.valid(train_data, X_valid, label = valid$y)

# LightGBM settings to try
lgb_grid <- expand.grid(learning_rate = c(0.01, 0.05, 0.1),
                        min_data_in_leaf = c(50, 200, 1000),
                        feature_fraction = c(0.6, 0.8),
                        bagging_fraction = c(0.7, 0.9),
                        bagging_freq = 1,
                        lambda_l1 = c(0, 1),
                        lambda_l2 = c(0, 10),
                        seed = 1,
                        deterministic = TRUE)

# Results list and best score
lgb_res <- vector("list", nrow(lgb_grid))
lgb_best <- Inf

# Try settings from grid
for (i in seq_len(nrow(lgb_grid))) {
  lgb_p <- modifyList(lgb_params, as.list(lgb_grid[i, ]))
  fit_model <- lgb.train(lgb_p,
                         train_data,
                         nrounds = 3000,
                         valids = list(valid = valid_data),
                         early_stopping_rounds = 50,
                         verbose = 0)
  
  # Validation RMSE for this setting
  lgb_pred <- predict(fit_model, X_valid)
  lgb_rmse <- sqrt(mean((valid$y - lgb_pred)^2))
  
  # Save run's result
  lgb_res[[i]] <- bind_cols(lgb_grid[i,],
                             tibble(best_iter = fit_model$best_iter, rmse = lgb_rmse))
  
  # Keep best model
  if (lgb_rmse < lgb_best) {
    lgb_best <- lgb_rmse
    lgb_param_best <- lgb_p
    lgb_iter <- fit_model$best_iter
    valid$lgb_tuned <- lgb_pred
  }
}

# Rank setting by RMSE
grid_res <- bind_rows(lgb_res) %>% arrange(rmse)
grid_res

write_csv(grid_res, "outputs/valid_2022_lgb_grid.csv")

# Add tuned LightGBM to results
valid_results <- bind_rows(valid_results, metrics(valid, "lgb_tuned"))
print(valid_results)


# Test Set Evaluation ---------------------------------------------
# Create folder and log file
out_dir <- "outputs/test_2023_all"

dir.create(file.path(out_dir, "preds"), recursive = TRUE)
dir.create(file.path(out_dir, "models"), recursive = TRUE)

# Score the test set only once
metrics_file <- file.path(out_dir, "metrics_all_models.csv")
if (file.exists(metrics_file)) stop("2023 alredy scored for all models")

log_file <- file.path(out_dir, "run_log.txt")

# Print and save time message
log_mess <- function(...) {
  line <- paste0(format(Sys.time(), "%Y-%m-%d %H:%M:%S"), "|", ...)
  cat(line, "\n")
  cat(line, "\n", file = log_file, append = TRUE)
}

# Specifications of every model
spec_file <- file.path(out_dir, "specs.rds")
if (!file.exists(spec_file)) {
  specs <- list(
    models = list(
      cell_guess = list(type = "column"),
      base = list(type = "column"),
      pred = list(type = "xgb",
                  params = params,
                  n_iter = as.integer(best) + 1L,
                  seed = 2),
      blend_seen = list(type = "blend",
                        from = xcol,
                        weights = weight_seen),
      pred_tuned = list(type = "xgb",
                        params = xgb_pred_best,
                        n_iter = xgb_iter_best + 1L,
                        seed = 2),
      lgb = list(type = "lgb",
                 params = lgb_plain_params,
                 n_iter = lgb_plain_iter),
      lgb_tuned = list(type = "lgb",
                       params = lgb_param_best,
                       n_iter = lgb_iter)),
    
    feat_cols = feat_cols,
    valid_results = valid_results,
    winner = valid_results$model[which.min(valid_results$rmse)],
    created = Sys.time())
  
  saveRDS(specs, spec_file)
}

# Reload specs
specs <- readRDS(spec_file)
models <- specs$models
print(specs$winner)


# Building the data
train_file <- file.path(out_dir, "train_2018_2022.parquet")
test_file <- file.path(out_dir, "test_2023.parquet")

key <- c("Rndrng_NPI", "HCPCS_Cd", "Place_Of_Srvc")

# Build 2018=2022 train once
if (!file.exists(train_file)) {
  log_mess("building train 2018-2022")
  write_parquet(build_set(2018:2022, 10), train_file)
}

# Build 2023 test once
if (!file.exists(test_file)) {
  log_mess("building test 2023")
  make_features(2023L) %>%
    mutate(bucket = sql("hash(Rndrng_NPI) % 100")) %>%
    select(all_of(key), y, seen, regime, bucket, cell_guess,
           all_of(specs$feat_cols)) %>%
    arrange(Rndrng_NPI, HCPCS_Cd, Place_Of_Srvc) %>%
    collect() %>%
    write_parquet(test_file)
}

# Load saved train and test
train_18_22 <- read_parquet(train_file)
test_23 <- read_parquet(test_file) %>%
  mutate(bucket = as.integer(bucket))

# Check years, size and unique keys
stopifnot(max(train_18_22$Year) == 2022,
          nrow(test_23) == 9660647L,
          !vec_duplicate_any(test_23[key]))

# Feature matrices for fitting
X_train <- as.matrix(train_18_22[specs$feat_cols])
X_test <- as.matrix(test_23[specs$feat_cols])


# Function to make prediction on every model
fit_predict <- function(name, spec) {
  switch(spec$type,
         column = test_23[[name]],
         blend = {
           weight <- spec$weights$weight[match(test_23$seen, spec$weights$seen)]
           stopifnot(!anyNA(weight), spec$from %in% names(test_23))
           weight * test_23[[spec$from]] + (1 - weight) * test_23$base
         },
         xgb = {
           set.seed(spec$seed)
           fit <- xgb.train(spec$params,
                            xgb.DMatrix(X_train, label = train_18_22$y, missing = NA),
                            nrounds = spec$n_iter,
                            verbose = 0)
           xgb.save(fit, file.path(out_dir, "models", paste0(name, ".ubj")))
           predict(fit, xgb.DMatrix(X_test, missing = NA))
         },
         lgb = {
           fit <- lgb.train(spec$params,
                     lgb.Dataset(X_train, label = train_18_22$y),
                     nrounds = spec$n_iter,
                     verbose = 0)
           lgb.save(fit, file.path(out_dir, "models", paste0(name, ".txt")))
           predict(fit, X_test)
         },
         stop("unknown model type: ", spec$type))
}

# Predict 2023 with every model
for (model in names(models)) {
  pred_file <- file.path(out_dir, "preds", paste0(model, ".rds"))
  
  # Reuse saved predictions if present
  if (file.exists(pred_file)) {
    test_23[[model]] <- readRDS(pred_file)
    log_mess(model, ": loaded saved predictions")
    next
  }
  
  time <- Sys.time()

  # Fit and predict model
  fit_pred <- fit_predict(model, models[[model]])
  stopifnot(length(fit_pred) == nrow(test_23),
            all(is.finite(fit_pred)))
  
  test_23[[model]] <- fit_pred
  saveRDS(fit_pred, pred_file)
  log_mess(model, ": done in ",
           round(as.numeric(difftime(Sys.time(), time, units = "mins")), 1), "min")
}

# One table for all seven models
model_names <- names(models)

# Test metrics overall, seen and regime
test_metrics <- bind_rows(
  lapply(model_names, \(model) metrics(test_23, model)),
  lapply(model_names, \(model) metrics(test_23, model, "seen")),
  lapply(model_names, \(model) metrics(test_23, model, "regime"))) %>%
  mutate(split = case_when(!is.na(seen) ~ "seen",
                           !is.na(regime) ~ "regime",
                           TRUE ~ "overall"),
         group = coalesce(as.character(seen), regime, "all")) %>%
    group_by(split, group) %>%
    mutate(error_reduct_pct = 100 * (1 - rmse / rmse[model == "base"])) %>%
    ungroup() %>%
    select(split, group, model, n_rows, rmse, r2, bias, error_reduct_pct)

# Validation RMSe per model  
valid_rmse <- specs$valid_results %>%
  distinct(model, .keep_all = TRUE) %>%
  select(model, valid_rmse = rmse)

# Overall test versus validation RMSE
overall <- test_metrics %>%
  filter(split == "overall") %>%
  left_join(valid_rmse, by = "model") %>%
  mutate(rmse_gap = rmse - valid_rmse) %>%
  arrange(rmse)
  
print(overall, width = Inf)

# Squared error per provider bucket
sum_sq_error <- test_23 %>%
  group_by(bucket) %>%
  summarise(n_rows = n(),
            across(all_of(model_names), \(p) sum((y - p)^2)),
            .groups = "drop") %>%
  pivot_longer(all_of(model_names),
               names_to = "model",
               values_to = "sse")

# RMSE from bucket total
full_rmse <- sum_sq_error %>%
  group_by(model) %>%
  summarise(rmse = sqrt(sum(sse) / sum(n_rows)))

# Bootsrtap RMSE over provider buckets
set.seed(2)
boot_rmse <- bind_rows(lapply(1:2000, \(r) {
  tibble(bucket = sample(unique(sum_sq_error$bucket), replace = TRUE)) %>%
    inner_join(sum_sq_error, by = "bucket", relationship = "many-to-many") %>%
    group_by(model) %>%
    summarise(rmse = sqrt(sum(sse) / sum(n_rows))) %>%
    mutate(rep = r)
}))

# 95% interval of RMSE gaps
conf_interv <- function(ref) {
  # Actual RMSE gap versus reference
  point <- full_rmse %>%
    mutate(rmse_diff = rmse - rmse[model == ref]) %>%
    select(model, rmse_diff)
  
  # Bootstrap gap per model
  boot_rmse %>%
    group_by(rep) %>%
    mutate(diff = rmse - rmse[model == ref]) %>%
    ungroup() %>%
    filter(model != ref) %>%
    group_by(model) %>%
    summarise(conf_int_low = quantile(diff, 0.025),
              conf_int_high = quantile(diff, 0.975)) %>%
    left_join(point, by = "model") %>%
    mutate(reference = ref,
           real_diff = conf_int_low > 0 | conf_int_high < 0) %>%
    select(model, reference, rmse_diff, conf_int_low, conf_int_high, real_diff)
}

# Intervals versus base, pred and winner
boot_conf_int <- bind_rows(conf_interv("base"), conf_interv("pred"), conf_interv(specs$winner))

# Add winner intervals to table
overall <- overall %>%
  left_join(conf_interv(specs$winner) %>%
              select(model, diff_winner = rmse_diff,
                     conf_int_low, conf_int_high, real_diff),
            by = "model")

print(overall, width = Inf)
print(boot_conf_int, n = Inf)

# Save results and close test
write_csv(boot_conf_int, file.path(out_dir, "bootstrap_confidence_interval.csv"))
write_csv(overall, file.path(out_dir, "overall_with_valid_conf_int.csv"))
write_csv(test_metrics, metrics_file)


# Holdout Set Evaluation  -------------------------------------------------

test_dir <- "outputs/test_2023_all"
out_dir <- "outputs/holdout_24"

# Folders for predictions and models
dir.create(file.path(out_dir, "preds"), recursive = TRUE)
dir.create(file.path(out_dir, "models"), recursive = TRUE)

# Score the holdout only once
metrics_file <- file.path(out_dir, "metrics_holdout.csv")
if ( file.exists(metrics_file)) stop("2024 holdout already scored")

log_file <- file.path(out_dir, "run_log.txt")

# Print and save time message
log_mess <- function(...) {
  line <- paste0(format(Sys.time(), "%Y-%m-%d %H:%M:%S"), "|", ...)
  cat(line, "\n")
  cat(line, "\n", file = log_file, append = TRUE)
}

# Access to specs and keep the winner model
spec_file <- file.path(test_dir, "specs.rds")
spec_copy <- file.path(out_dir, "specs_used.rds")

# Copy specs once
if (!file.exists(spec_copy)) {
  file.copy(spec_file, spec_copy)
  log_mess("Specs copied from 2023 test run, md5 ", md5sum(spec_file))
}

specs <- readRDS(spec_copy)
winner <- specs$winner

# Check the winner
stopifnot(winner %in% names(specs$models))

# Models to score on holdout
sel_models <- c("cell_guess", "base", winner)
if (specs$models[[winner]]$type == "blend")
  sel_models <- c("cell_guess", "base", specs$models[[winner]]$from, winner)

stopifnot(all(sel_models %in% names(specs$model)))
models <- specs$models[sel_models]

log_mess("holdout scores only: ", paste(names(models), collapse = ", "))
winner

# Free memory from 2023 objects
rm(list = intersect(ls(), c("test_23", "train_18_22", "X_test", "X_train", "boot_rmse")))
gc()

train_file <- file.path(out_dir, "train_18_23.parquet")
hold_file <- file.path(out_dir, "holdout_24.parquet")

# Build 2018-2023 train once
if (!file.exists(train_file)) {
  log_mess("building train 2018-2023")
  write_parquet(build_set(2018:2023, 10), train_file)
}

# Build 2024 holdout once
if (!file.exists(hold_file)) {
  log_mess("building holdout 2024")
  make_features(2024L) %>%
    mutate(bucket = sql("hash(Rndrng_NPI) % 100")) %>%
    select(all_of(key), y, seen, regime, bucket, cell_guess,
           all_of(specs$feat_cols)) %>%
    arrange(Rndrng_NPI, HCPCS_Cd, Place_Of_Srvc) %>%
    collect() %>%
    write_parquet(hold_file)
}

# Load saves train and holdout
train_18_23 <- read_parquet(train_file)
holdout_24 <- read_parquet(hold_file) %>%
  mutate(bucket = as.integer(bucket))

# Lock holdout row count
n_file <- file.path(out_dir, "n_rows_2024.rds")

if (!file.exists(n_file)) {
  saveRDS(nrow(holdout_24), n_file)
}

# Check year, size and unique keys
stopifnot(max(train_18_23$Year) == 2023,
          nrow(holdout_24) == readRDS(n_file),
          !vec_duplicate_any(holdout_24[key]))

# Feature matrices for fitting
X_train <- as.matrix(train_18_23[specs$feat_cols])
X_hold <- as.matrix(holdout_24[specs$feat_cols])

# refit on 2018-2023 and predict 2024
fit_predict <- function(name, spec) {
  switch(spec$type,
         column = holdout_24[[name]],
         blend = {
           weight <- spec$weights$weight[match(holdout_24$seen, spec$weights$seen)]
           stopifnot(!anyNA(weight), spec$from %in% names(holdout_24))
           weight * holdout_24[[spec$from]] + (1 - weight) * holdout_24$base
         },
         xgb = {
           set.seed(spec$seed)
           fit <- xgb.train(spec$params,
                            xgb.DMatrix(X_train, label = train_18_23$y, missing = NA),
                            nrounds = spec$n_iter,
                            verbose = 0)
           xgb.save(fit, file.path(out_dir, "models", paste0(name, ".ubj")))
           predict(fit, xgb.DMatrix(X_hold, missing = NA))
         },
         lgb = {
           fit <- lgb.train(spec$params,
                            lgb.Dataset(X_train, label = train_18_23$y),
                            nrounds = spec$n_iter,
                            verbose = -1)
           lgb.save(fit, file.path(out_dir, "models", paste0(name, ".txt")))
           predict(fit, X_hold)
         },
         stop("unknown model type: ", spec$type))
}

# Predict 2024 with each model
for (model in names(models)) {
  pred_file <- file.path(out_dir, "preds", paste0(model, ".rds"))
  
  # Reused saved predictions if present
  if (file.exists(pred_file)) {
    holdout_24[[model]] <- readRDS(pred_file)
    log_mess(model, ": loaded saved predictions")
    next
  }
  
  time <- Sys.time()

  # Fit and predict model
  fit_pred <- fit_predict(model, models[[model]])
  stopifnot(length(fit_pred) == nrow(holdout_24),
            all(is.finite(fit_pred)))
  
  holdout_24[[model]] <- fit_pred
  saveRDS(fit_pred, pred_file)
  log_mess(model, ": done in ",
           round(as.numeric(difftime(Sys.time(), time, units = "mins")), 1), "min")
}

model_names <- names(models)

# Holdout metrics overall, seen and regime
hold_metrics <- bind_rows(
  lapply(model_names, \(model) metrics(holdout_24, model)),
  lapply(model_names, \(model) metrics(holdout_24, model, "seen")),
  lapply(model_names, \(model) metrics(holdout_24, model, "regime"))) %>%
  mutate(split = case_when(!is.na(seen) ~ "seen",
                           !is.na(regime) ~ "regime",
                           TRUE ~ "overall"),
         group = coalesce(as.character(seen), regime, "all")) %>%
  group_by(split, group) %>%
  mutate(error_reduct_pct = 100 * (1 - rmse / rmse[model == "base"])) %>%
  ungroup() %>%
  select(split, group, model, n_rows, rmse, r2, bias, error_reduct_pct)

# Validation RMSE per model
valid_rmse <- specs$valid_results %>%
  distinct(model, .keep_all = TRUE) %>%
  select(model, valid_rmse = rmse)

# Test RMSE per model
test_rmse <- read_csv(file.path(test_dir, "metrics_all_models.csv"),
                      show_col_types = FALSE) %>%
  filter(split == "overall") %>%
  select(model, test_rmse = rmse)

# Holdout versus validation and test RMSE
overall <- hold_metrics %>%
  filter(split == "overall") %>%
  left_join(valid_rmse, by = "model") %>%
  left_join(test_rmse, by = "model") %>%
  mutate(rmse_gap = rmse - test_rmse) %>%
  arrange(rmse)

print(overall, width = Inf)

# Squared error per provider bucket
sum_sq_error <- holdout_24 %>%
  group_by(bucket) %>%
  summarise(n_rows = n(),
            across(all_of(model_names), \(p) sum((y - p)^2)),
            .groups = "drop") %>%
  pivot_longer(all_of(model_names),
               names_to = "model",
               values_to = "sse")

# RMSE from bucket totals
full_rmse <- sum_sq_error %>%
  group_by(model) %>%
  summarise(rmse = sqrt(sum(sse) / sum(n_rows)))

# Bucket RMSE must match overall
check <- full_rmse %>%
  inner_join(overall, by = "model")

stopifnot("bootstrap RMSE != overall RMSE" = nrow(check) == length(model_names),
          all(abs(check$rmse.x - check$rmse.y) < 1e-9))

set.seed(2)

# Bootsrap RMSE over provider buckets
boot_rmse <- bind_rows(lapply(1:2000, \(r) {
  tibble(bucket = sample(unique(sum_sq_error$bucket), replace = TRUE)) %>%
    inner_join(sum_sq_error, by = "bucket", relationship = "many-to-many") %>%
    group_by(model) %>%
    summarise(rmse = sqrt(sum(sse) / sum(n_rows))) %>%
    mutate(rep = r)
}))

# 95% interval of RMSE gaps
conf_interv <- function(ref) {
  # Actuall RMSE gap versus reference
  point <- full_rmse %>%
    mutate(rmse_diff = rmse - rmse[model == ref]) %>%
    select(model, rmse_diff)
  
  # Bootstrap gap per model
  boot_rmse %>%
    group_by(rep) %>%
    mutate(diff = rmse - rmse[model == ref]) %>%
    ungroup() %>%
    filter(model != ref) %>%
    group_by(model) %>%
    summarise(conf_int_low = quantile(diff, 0.025),
              conf_int_high = quantile(diff, 0.975)) %>%
    left_join(point, by = "model") %>%
    mutate(reference = ref,
           real_diff = conf_int_low > 0 | conf_int_high < 0) %>%
    select(model, reference, rmse_diff, conf_int_low, conf_int_high, real_diff)
}

# Interval versus base model
boot_conf_int <- conf_interv("base")

# Add winner intervals to table
overall <- overall %>%
  left_join(conf_interv(specs$winner) %>%
              select(model, diff_winner = rmse_diff,
                     conf_int_low, conf_int_high, real_diff),
            by = "model")

print(overall, width = Inf)
print(boot_conf_int, n = Inf)

# Save result and close holdout
write_csv(boot_conf_int, file.path(out_dir, "bootstrap_confidence_interval.csv"))
write_csv(overall, file.path(out_dir, "final_model_22_23_24.csv"))
write_csv(hold_metrics, metrics_file)
log_mess("all metrics written: 2024 holdout is closed")

# Compare 2023 and 2024 profiles
test_23_info <- read_parquet(file.path(test_dir, "test_2023.parquet"),
                             col_select = c("y", "seen", "regime"))

# size, mean and mix per year
data_check <- bind_rows(
  test_23_info %>%
    mutate(year = 2023L),
  holdout_24 %>%
    select(y, seen, regime) %>%
    mutate(year = 2024L)) %>%
  group_by(year) %>%
  summarise(n_rows = n(),
            mean_y = mean(y),
            seen_share = mean(seen),
            no_cs_share = mean(regime == "no_cs"),
            drug_share = mean(regime == "drug"))

rm(test_23_info)
print(data_check, width = Inf)
write_csv(data_check, file.path(out_dir, "data_check_23_24.csv"))


## Errors in Dollars --------------------------------------------------
# Folders where the results will be saved
expl_dir <- file.path(out_dir, "expl")
plot_dir <- file.path(expl_dir, "plots")
repro_dir <- file.path(expl_dir, "reproducibility")

# Create folders for saving
dir.create(plot_dir, recursive = TRUE)
dir.create(repro_dir, recursive = TRUE)

# The models to compare
cmp_models <- unique(c("base", winner))


# Dollar scale metrics
# Log charges from 2023
test_y <- read_parquet(file.path(test_dir, "test_2023.parquet"),
                       col_select = "y")$y

# Smear factor per model
smear <- vapply(model_names, function(model) {
  pred <- readRDS(file.path(test_dir, "preds", paste0(model, ".rds")))
  stopifnot(length(pred) == length(test_y))
  mean(exp(test_y - pred))
}, numeric(1))

print(smear)
rm(test_y)

# Function to measure error in dollars
dollar_metrics <- function(df, model, by = character(0)) {
  df %>%
    mutate(pred_usd = exp(.data[[model]]),
           y_usd = exp(y),
           abs_err = abs(pred_usd - y_usd),
           err_share = abs_err / y_usd) %>%
    group_by(across(all_of(by))) %>%
    summarise(n_rows = n(),
              mean_err_usd = mean(abs_err),
              typic_err = median(abs_err),
              typic_perc_err = median(err_share),
              share_10pct = mean(err_share <= 0.1),
              total_bias_pct = sum(pred_usd * smear[[model]]) / sum(y_usd) - 1,
              .groups = "drop") %>%
    mutate(model = model, .before = 1)
}

# Run for every model and save the table
dollar_overall <- bind_rows(lapply(model_names, \(model) dollar_metrics(holdout_24, model)))
print(dollar_overall, width = Inf)
write_csv(dollar_overall, file.path(expl_dir, "dollar_metrics.csv"))



## Error by Segment --------------------------------------------------------

attr <- get_year(2024L) %>%
  filter(Avg_Sbmtd_Chrg > 0) %>%
  select(all_of(key), Rndrng_Prvdr_Type, Rndrng_Prvdr_State_Abrvtn) %>%
  collect()

# Add segment column and helper groupings
# Price level groups and number of services
hold <- holdout_24 %>%
  left_join(attr, by = key) %>%
  mutate(
    charge_band = cut(exp(y), c(0, 25, 100, 150, 250, 500, 1000, Inf),
                      labels = c("<$25", "$25-100", "$100-150", "$150-250",
                                 "$250-500", "$500-1k", ">1k"),
                      right = FALSE),
    volume_band = cut(exp(lag_srvcs) -1, c(-Inf, 10, 100, 1000, Inf),
                      labels = c("<=10", "11-100", "101-1k", ">1k")),
    volume_band = as.character(volume_band),
    volume_band = coalesce(volume_band, "no prior year"),
    seen_lbl = if_else(seen, "seen", "new"))

stopifnot(nrow(hold) == nrow(holdout_24))
rm(attr)

# Error table for each model
# Error in dollars
seg_metrics <- function(df, by) {
  bind_rows(lapply(cmp_models, \(model) {
    log_part <- df %>%
      group_by(across(all_of(by))) %>%
      summarise(n_rows = n(),
                rmse_log = sqrt(mean((y - .data[[model]])^2)),
                bias_log = mean(y - .data[[model]]),
                .groups = "drop")
    usd_part <- dollar_metrics(df, model, by) %>%
      select(all_of(by), typic_perc_err, mean_err_usd)
    left_join(log_part, usd_part, by = by) %>%
      mutate(model = model, .before = 1)
  }))
}

# Compare table func
seg_compare <- function(df, by) {
  seg_metrics(df, by) %>%
    select(model, all_of(by), n_rows, rmse_log, typic_perc_err, bias_log) %>%
    pivot_wider(names_from = model,
                values_from = c(rmse_log, typic_perc_err, bias_log)) %>%
    mutate(rmse_gain_pct = 100 * (1 - .data[[paste0("rmse_log_", winner)]] / rmse_log_base))
}

# One table for each way of splitting the table
seg_regime <- seg_compare(hold, c("regime", "seen_lbl"))
seg_charge <- seg_compare(hold, "charge_band")
seg_volume <- seg_compare(hold, "volume_band")
seg_state  <- seg_compare(hold, "Rndrng_Prvdr_State_Abrvtn") %>%
  arrange(desc(n_rows))

# The 25 biggest specialties
seg_special <- seg_compare(hold, "Rndrng_Prvdr_Type") %>%
  slice_max(n_rows, n = 25)

# The 25 HCPCS codes where the winner has the biggest error
seg_hcpcs <- seg_compare(hold, "HCPCS_Cd") %>%
  filter(n_rows >= 1000) %>%
  arrange(desc(.data[[paste0("rmse_log_", winner)]])) %>%
  slice_head(n = 25)

# Save each table
seg_list <- list(regime = seg_regime,
                 charge_band = seg_charge,
                 volume_band = seg_volume,
                 state = seg_state,
                 specialty_top25 = seg_special,
                 hcpcs_worst25 = seg_hcpcs)

for (name in names(seg_list)) {
  write_csv(seg_list[[name]], file.path(expl_dir, paste0("segment_", name, ".csv")))
}

# Prediction file
pred_out <- holdout_24 %>%
  select(all_of(key), all_of(model_names), bucket, seen, regime, y) %>%
  mutate(y_usd = exp(y),
         across(all_of(model_names),
                \(pred) exp(pred), .names = "usd_{.col}"))

write_parquet(pred_out, file.path(expl_dir, "holdout_24_predictions.parquet"))
rm(pred_out)



# Diagnostic Plots --------------------------------------------------------
# Save plot as png file
save_plot <- function(plot, name, w = 8, h = 6) {
  ggsave(file.path(plot_dir, paste0(name, ".png")),
         plot, width = w, height = h, bg = "white")
  plot
}

# Set random sample pf 500,000 rows
set.seed(7)
sampl_indx <- sample.int(nrow(hold), 500000)
plot_samp <- hold[sampl_indx, ]

# Predicted vs actual charge

dollar_breaks <- 10^(-2:5)

dollar_labs <- label_number(prefix = "$",
                            big.mark = ",",
                            accuracy = 0.01)

pred_vs_act <- plot_samp %>%
  mutate(actual = exp(y),
         pred = exp(.data[[winner]])) %>%
  ggplot(aes(actual, pred)) +
  geom_bin2d(bins = 90) +
  geom_abline(colour = "red", linewidth = 0.6) + 
  scale_x_log10(breaks = dollar_breaks, labels = dollar_labs,
                guide = guide_axis(angle = 45)) +
  scale_y_log10(breaks = dollar_breaks, labels = dollar_labs) +
  scale_fill_viridis_c(transform = "log10", name = "rows") +
  coord_equal() +
  labs(title = "Predicted versus actual average submitted charge",
       subtitle = paste("Model:", winner),
       x = "Actual",
       y = "Predicted")
save_plot(pred_vs_act, "pred_vs_actual", 7, 6.5)

# Residuals for each pricing regime
resid <- plot_samp %>%
  mutate(resid = y - .data[[winner]]) %>%
  filter(abs(resid) < 1.5) %>%
  ggplot(aes(resid)) +
  geom_histogram(binwidth = 0.02, fill = "skyblue") +
  geom_vline(xintercept = 0, colour = "red") +
  facet_wrap(~ regime, scales = "free_y") +
  labs(title = "Residuals by pricing regime (log scale)",
       subtitle = "Centered on 0 (unbiased)",
       x = "log(actual) - log(predicted)",
       y = "rows")
save_plot(resid, "residuals_by_regime")

# Compare RMSE of the winner and base model
winn_vs_base_rmse <- seg_metrics(hold, c("regime", "seen_lbl")) %>%
  mutate(group = paste0(regime, " / ", seen_lbl, " (n = ", comma(n_rows), ")"),
         model = factor(model, levels = cmp_models)) %>%
  ggplot(aes(reorder(group, rmse_log), rmse_log, fill = model)) +
  geom_col(position = "dodge") +
  scale_fill_manual(values = setNames(c("grey55", "skyblue")[seq_along(cmp_models)],
                                      cmp_models)) +
  coord_flip() +
  labs(title = "Holdout 2024 RMSE by regime",
       x = NULL,
       y = "RMSE of log charge")
save_plot(winn_vs_base_rmse, "rmse_by_regime_seen")

# Error and bias over time
# Collect the overall results of each stage
valid_overall <- specs$valid_results %>%
  distinct(model, .keep_all = TRUE) %>%
  filter(model %in% cmp_models) %>%
  transmute(year = 2022,
            stage = "validation",
            model, rmse, bias)

test_overall <- read_csv(file.path(test_dir, "metrics_all_models.csv"),
                         show_col_types = FALSE) %>%
  filter(split == "overall", model %in% cmp_models) %>%
  transmute(year = 2023,
            stage = "test",
            model, rmse, bias)

hold_overall <- hold_metrics %>%
  filter(split == "overall", model %in% cmp_models) %>%
  transmute(year = 2024,
            stage = "holdout",
            model, rmse, bias)

by_year <- bind_rows(valid_overall, test_overall, hold_overall)
write_csv(by_year, file.path(expl_dir, "metrics_by_year.csv"))

err_bias <- by_year %>%
  pivot_longer(c(rmse, bias),
               names_to = "metric",
               values_to = "value") %>%
  mutate(model = factor(model, levels = cmp_models)) %>%
  ggplot(aes(year, value, colour = model)) +
  geom_hline(yintercept = 0, colour = "grey") +
  geom_line(linewidth = 0.9) +
  geom_point(size = 2.5) +
  scale_x_continuous(breaks = 2022:2024) +
  scale_colour_manual(values = setNames(c("grey55", "skyblue")[seq_along(cmp_models)],
                                        cmp_models)) +
  facet_wrap(~ metric, scales = "free_y") +
  labs(title = "Error and bias by scoring year",
       subtitle = "Bias near 0 means predictions are not too high or low",
       x = NULL,
       y = NULL)
save_plot(err_bias, "rmse_bias_by_year", 9, 4.5)

message("Extras written to: ", normalizePath(expl_dir))


# Reproducibility Record --------------------------------------------------
writeLines(capture.output(sessionInfo()),
           file.path(repro_dir, "session_info.txt"))

# Packages versions
pkgs <- c("dplyr", "dbplyr", "tidyr", "purrr", "readr", "ggplot2", "gt", "scales",
          "jsonlite", "arrow", "duckdb", "xgboost", "lightgbm")

# Main settings of the run
run_info <- list(
  run_time = format(Sys.time(), "%Y-%m-%d %H:%M:%S %Z"),
  r_version = R.version.string,
  platform = R.version$platform,
  winner = winner,
  models = model_names,
  smear = as.list(smear),
  packages = setNames(lapply(pkgs, \(x) as.character(packageVersion(x))), pkgs),
  seeds = list(xgb_validation_tuning = 1,
               xgb = "seed = 2 in specs$models",
               lgb = "seed = 1 in lgb_params",
               bootstrap = 2,
               plot_sample = 7),
  train_sample_pct_2024_run = 10
)

write_json(run_info, file.path(repro_dir, "run_info.json"),
           auto_unbox = TRUE,
           pretty = TRUE,
           null = "null")

# md5 fingerprints
files <- c(spec_copy, train_file, hold_file,
           list.files(file.path(out_dir, "models"), full.names = TRUE),
           list.files(file.path(out_dir, "preds"), full.names = TRUE),
           if (file.exists("data/manifest.csv")) "data/manifest.csv")

file_hashes <- tibble(file = files,
                      md5 = unname(md5sum(files)),
                      size_mb = file.size(files) / 1e6)
write_csv(file_hashes, file.path(repro_dir, "file_hashes.csv"))

dbDisconnect(con, shutdown = TRUE)



