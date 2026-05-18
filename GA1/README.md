## Problem Statement

Spin Up a VM and write a Python program to count lines of a file placed in GCS.

## Approach

### Steps

1. Create the input file `nos.txt` and script `count.py` locally.
2. Create a GCS bucket and upload the file `nos.txt`.
3. Provision a VM in GCP. Use web SSH session to connect.
4. Install dependencies on the VM to setup a Python environment.
5. Upload and run the script `count.py` in the VM.
6. Cleanup rescources to avoid unnecessary costs.

### Notes

- Mostly default config except single region `us-east1` for the bucket.
- For the VM, I used `e2-small` instance and the same region.

## Files

- `nos.txt`: The input file containing numbers.
- `nos.py`: The Python script used to create `nos.txt`.
- `count.py`: The Python script to fetch and count lines in the file.
