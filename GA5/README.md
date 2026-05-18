## Problem Statement

Implement a Slowly Changing Dimension (SCD) Type 2 pattern using SparkSQL to manage historical data changes while preserving the history of data modifications.

## Approach

### Steps

1. Create the input files `master.csv` (with original records) and `update.csv` (with updates to apply).
2. Write a SparkSQL pipeline `main.py` to implement SCD Type 2 logic:
   - Extract data from source files
   - Transform data by applying SCD Type 2 logic to track changes
   - Load the transformed data to output files
3. Provision a Dataproc cluster in GCP.
4. Upload the data files and script to a GCS bucket.
5. Submit the SparkSQL job from the cloud console.
6. Cleanup resources to avoid unnecessary costs.

### Notes

- Using `us-east1` region for consistency with previous assignments.
- The solution maintains historical records by:
  - Marking outdated records as expired (updating validity_end date)
  - Creating new records with current `validity_start` date and far-future `validity_end` date
- Script handles both local and cloud environments by adjusting file paths based on hostname.

## Files

- `main.py`: The SparkSQL pipeline implementing SCD Type 2 pattern.
- `master.csv`: The original source data with name, date of birth, and validity dates.
- `update.csv`: The update file containing records with modified date of birth information.

## Implementation Details

The SCD Type 2 implementation follows these key steps:
1. Read master and update datasets
2. Join datasets and identify records requiring updates
3. Mark existing records as expired by updating validity_end date
4. Create new active records with updated information
5. Union expired and new records to create the final dataset
6. Output the transformed data to a CSV file

### Table Examples for Each Stage

#### 1. Master Dataset `master.csv`
| key | name   | dob        | validity_start | validity_end |
|-----|--------|------------|---------------|--------------|
| 1   | Harsha | 20-08-1990 | 01-01-1970    | 12-12-9999   |
| 2   | Goldie | 11-02-1990 | 01-01-1970    | 12-12-9999   |
| 3   | Divya  | 25-12-1990 | 01-01-1970    | 12-12-9999   |

#### 2. Update Dataset `update.csv`
| name   | dob_updated |
|--------|-------------|
| Harsha | 05-09-1990  |

#### 3. Joined Dataset with Update Flags
| key | name   | dob        | validity_start | validity_end | dob_updated | needs_update |
|-----|--------|------------|---------------|--------------|-------------|--------------|
| 1   | Harsha | 20-08-1990 | 01-01-1970    | 12-12-9999   | 05-09-1990  | true         |
| 2   | Goldie | 11-02-1990 | 01-01-1970    | 12-12-9999   | null        | false        |
| 3   | Divya  | 25-12-1990 | 01-01-1970    | 12-12-9999   | null        | false        |

#### 4. Records with Updated Validity End Dates
| key | name   | dob        | validity_start | validity_end | dob_updated | needs_update |
|-----|--------|------------|---------------|--------------|-------------|--------------|
| 1   | Harsha | 20-08-1990 | 01-01-1970    | 06-07-2025   | 05-09-1990  | true         |
| 2   | Goldie | 11-02-1990 | 01-01-1970    | 12-12-9999   | null        | false        |
| 3   | Divya  | 25-12-1990 | 01-01-1970    | 12-12-9999   | null        | false        |

#### 5. New Records to Insert
| key | name   | dob        | validity_start | validity_end |
|-----|--------|------------|---------------|--------------|
| 4   | Harsha | 05-09-1990 | 06-07-2025    | 12-12-9999   |

#### 6. Final Output Dataset
| key | name   | dob        | validity_start | validity_end |
|-----|--------|------------|---------------|--------------|
| 1   | Harsha | 20-08-1990 | 01-01-1970    | 06-07-2025   |
| 2   | Goldie | 11-02-1990 | 01-01-1970    | 12-12-9999   |
| 3   | Divya  | 25-12-1990 | 01-01-1970    | 12-12-9999   |
| 4   | Harsha | 05-09-1990 | 06-07-2025    | 12-12-9999   |
