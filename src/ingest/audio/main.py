import json
import os
import sys

import boto3
import requests
from ingest_helpers import get_s3_metadata, is_file_processed, mark_file_processed
from process_podcast import process_transcript_and_add_to_opensearch
from writer_gate import media_writer

# Get DynamoDB table name from environment variable
PROCESSED_FILES_TABLE = os.getenv("PROCESSED_FILES_TABLE")

# Initialize DynamoDB client
dynamodb = boto3.resource("dynamodb")
processed_files_table = dynamodb.Table(PROCESSED_FILES_TABLE)


def main(transcript_uri, media_file_uri, job_name, metadata, etag=""):
    # Check if file has already been processed
    if is_file_processed(processed_files_table, media_file_uri, etag):
        print(f"File {media_file_uri} has already been processed. Skipping.")
        return {
            "statusCode": 200,
            "body": json.dumps({"message": "File already processed", "s3_uri": media_file_uri}),
            "TranscriptionJobName": job_name,
        }
    
    # Fetch the JSON file from the URI
    response = requests.get(transcript_uri, timeout=30)

    # Load the content as JSON
    transcript_json = response.json()

    transcribe_json_file = "/tmp/transcript_output.json"
    with open(transcribe_json_file, "w") as f:
        json.dump(transcript_json, f, indent=4)

    success = process_transcript_and_add_to_opensearch(
        transcribe_json_file, media_file_uri, metadata
    )
    
    if success:
        # Mark file as processed in DynamoDB
        mark_file_processed(processed_files_table, media_file_uri, "audio_main", etag)
        print(
            f"Processed and added {os.path.basename(media_file_uri)} to OpenSearch successfully."
        )

        return {
            "statusCode": 200,
            "body": json.dumps(
                f"Processed and added {os.path.basename(media_file_uri)} to OpenSearch successfully."
            ),
            "TranscriptionJobName": job_name,
        }
    else:
        print(f"Failed to process {os.path.basename(media_file_uri)}")
        return {
            "statusCode": 500,
            "body": json.dumps(f"Failed to process {os.path.basename(media_file_uri)}"),
            "TranscriptionJobName": job_name,
        }


def run():
    step_function_input = os.environ.get("STEP_FUNCTION_INPUT")

    # Test event
    # step_function_input = """{
    #     "TranscriptionJob": {
    #         "Transcript": {
    #             "TranscriptFileUri": "https://example.com/transcript.json"
    #         },
    #         "Media": {"MediaFileUri": "s3://example-bucket/example-file.mp4"},
    #         "TranscriptionJobName": "Example-Transcription-Job",
    #     }
    # }"""

    input_data = json.loads(step_function_input)

    try:
        job = input_data.get("transcribe", input_data)["TranscriptionJob"]
        etag = input_data.get("etag", "")
        transcript_uri = job["Transcript"][
            "TranscriptFileUri"
        ]

        job_name = job["TranscriptionJobName"]
        media_file_uri = job["Media"]["MediaFileUri"]

    except Exception as e:
        print(f"Error processing step function input: {e}")
        sys.exit(1)

    with media_writer(media_file_uri, etag, input_data.get("execution_start")):
        metadata = get_s3_metadata(media_file_uri, etag=etag)
        result = main(transcript_uri, media_file_uri, job_name, metadata, etag)
    print(result)

    sys.exit(0 if result.get("statusCode") == 200 else 1)


if __name__ == "__main__":
    run()
