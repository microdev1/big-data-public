## Problem Statement

Write a spark code for executing the Hashing example as discussed [this video](https://www.youtube.com/watch?v=j06tyMIKrHw). You will have to create the txt file showed in the video by yourself. You would have to find the number of user clicks between 0-6, 6-12, 12-18, and 18-24, as was discussed in the video.

## Approach

### Steps

1. Write a Python script to generate a sample data file `click-analysis.csv`.
2. Write `pyspark` code to count clicks using hashing approach.
3. Provision Dataproc cluster in GCP.
4. Upload the data file and script to a GCS bucket.
5. Submit `pyspark` job from the cloud console page.
6. Cleanup rescources to avoid unnecessary costs.

### Notes

- Mostly the default config except for changes as mentioned in resources below.
- Used `us-east1` region for the bucket and cluster.
- For the VM, I used `e2-small`, `30GB`, `pd-standard` instance and the same region.

## Resources

1. [Hands-On: Creating a Dataproc cluster](https://youtu.be/ym8uaSoZX9w)
2. [Dataproc: Qwik Start - Console](https://www.cloudskillsboost.google/focuses/586)

## Files

- `gen-data.py`: The Python script used to create `click-analysis.csv`.
- `click-analysis.csv`: The input data file same format as shown in the video.
- `click-analysis.py`: The `pyspark` code.
