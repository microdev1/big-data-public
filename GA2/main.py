import functions_framework
from google.cloud import storage


@functions_framework.cloud_event
def main(cloud_event):
    # Extract bucket and file name from the CloudEvent
    data = cloud_event.data
    bucket_name = data["bucket"]
    file_name = data["name"]

    # Initialize the Storage client
    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(file_name)

    # Download the file content as text and count lines
    line_count = 0
    with blob.open("r") as file_obj:
        for _ in file_obj:
            line_count += 1

    print(f"File '{file_name}' in bucket '{bucket_name}' has {line_count} lines.")
