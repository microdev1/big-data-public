# IBD OPPE1 Submission

|Name|Roll No.|
|---|---|
|Yash Rastogi|22F3002354|

## Problem Statement

The station master at every train station needs to continuously assess whether the number of platforms available is sufficient for the trains expected to stop at that station. This analysis helps them determine platform requirements by analyzing train stop durations at various stations.

## Objective

To calculate and analyze train stop durations (time between arrival and departure) at each station, performing percentile analysis to determine optimal platform requirements. For each station, we calculate:

- 95th percentile stop duration
- 99th percentile stop duration
- 99.5th percentile stop duration
- 99.95th percentile stop duration
- 99.995th percentile stop duration

## Approach

1. **Data Loading & Cleaning**:
   - Load train schedule data from GCS bucket
   - Clean column names for consistency
   - Filter out rows with invalid time formats
   - Handle null values

2. **Stop Duration Calculation**:
   - Convert arrival and departure times to minutes
   - Calculate stop duration with handling for overnight stays
   - Apply the calculations using Spark UDFs

3. **Percentile Analysis**:
   - Calculate exact percentiles using window functions
   - Determine the number of trains exceeding each percentile threshold
   - Calculate the percentage of trains exceeding each threshold

4. **Results Storage**:
   - Store the analysis results in CSV format for further use

## Implementation Details

### Technology Stack
- Apache Spark
- PySpark SQL
- Google Cloud Storage

### Data Processing
- Window functions for distributed percentile calculation
- Row-number-based percentile calculation rather than approximate methods
- Parallelized processing for handling large datasets efficiently

## Key Findings

The analysis produces a comprehensive report showing:
- Per-station stop duration at various percentiles
- Count of trains exceeding each percentile threshold
- Percentage of trains exceeding each percentile threshold

This information helps station masters make informed decisions about platform requirements based on historical train stop durations.