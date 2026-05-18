from google.cloud import storage

# Constants
BUCKET = "bucket-ibd"
FILE = "nos.txt"

# Initialize the Google Cloud Storage client
# Other configuration will be handled by the environment
storage_client = storage.Client()
bucket = storage_client.get_bucket(BUCKET)

# Get as binary blob and save to variable as we know the file is small
blob = bucket.blob(FILE)
content = blob.download_as_text()

# Count the number of lines in the content by splitting on newlines
line_count = len(content.splitlines())
print(line_count)
