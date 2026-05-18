## Problem Statement

Write a Python program to count the lines of a file that is placed in GCS using Google Cloud Functions.

## Approach

### Steps

1. Create the input file `nos.txt` and script `main.py` locally.
2. Create `requirements.txt` with the necessary dependencies. Create a GCS bucket.
3. Provision a Cloud Run function. Use `Edit Source` to place `main.py` and `requirements.txt` files.
4. Setup Eventarc trigger to invoke the function when a file is uploaded to the bucket.
5. Upload the file `nos.txt` to the bucket. The GCF log gets updated with the count of lines in the file.
6. Cleanup rescources to avoid unnecessary costs.

## Files

- `nos.txt`: The input file containing numbers.
- `nos.py`: The Python script used to create `nos.txt`.
- `main.py`: The Python script to count lines in the file.
- `requirements.txt`: The dependencies required for the function.
