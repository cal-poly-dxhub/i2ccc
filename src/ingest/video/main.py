import asyncio
import json
import logging
import os
import sys
import time

import boto3
import requests
from add_video import process_video_data_and_add_to_opensearch
from chunker import chunk_transcriptions
from detect_scenes import run_scenedetect
from ingest_helpers import (
    get_s3_metadata,
    is_file_processed,
    mark_file_processed,
    parse_s3_uri,
)
from ocr_scene_processor import process_scenes_with_ocr_async
from transcript_splitter import process_video_scenes_and_transcription
from writer_gate import media_writer

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

# Create logger
logger = logging.getLogger(__name__)

# Get DynamoDB table name from environment variable
PROCESSED_FILES_TABLE = os.getenv("PROCESSED_FILES_TABLE")

# Initialize DynamoDB client
dynamodb = boto3.resource("dynamodb")
processed_files_table = dynamodb.Table(PROCESSED_FILES_TABLE)


def main(media_file_uri, transcribe_uri, metadata, etag=""):
    pipeline_start_time = time.time()

    # Check if file has already been processed
    if is_file_processed(processed_files_table, media_file_uri, etag):
        logger.info(
            f"File {media_file_uri} has already been processed. Skipping."
        )
        return True

    video_filename = os.path.basename(media_file_uri)
    video_name_without_extension = video_filename.split(".")[0]

    logger.info(f"Processing video: {media_file_uri}")

    # Fetch the JSON file from the URI
    response = requests.get(transcribe_uri, timeout=30)

    # Load the content as JSON
    transcript_json = response.json()

    output_path = "./images/transcript.json"
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(transcript_json, f, indent=4)

    # Step 1: Download video from S3
    logger.info("Step 2: Downloading video from S3...")
    s3 = boto3.client("s3")
    bucket_name, object_key = parse_s3_uri(media_file_uri)
    local_video_path = os.path.join("./tmp/", video_filename)
    os.makedirs("./tmp/mp4_files", exist_ok=True)
    start_time = time.time()
    s3.download_file(bucket_name, object_key, local_video_path)
    end_time = time.time()
    logger.info(
        f"Video downloaded to: {local_video_path}, took %.2f seconds."
        % (end_time - start_time)
    )

    # Step 2: Detect scenes
    logger.info("Step 3: Detecting scenes...")
    scenes_dir = os.path.join("./tmp", video_name_without_extension)
    os.makedirs(scenes_dir, exist_ok=True)
    start_time = time.time()
    csv_file = os.path.join(
        scenes_dir, f"csv-{video_name_without_extension}-Scenes.csv"
    )
    success = run_scenedetect(local_video_path, scenes_dir, csv_file)
    end_time = time.time()
    if not success:
        logger.error("Scene detection failed.")
        return
    logger.info(
        "Scene detection completed successfully, took %.2f seconds."
        % (end_time - start_time)
    )

    # Step 3: Split transcript based on scene timestamps
    logger.info("Step 4: Splitting transcript based on scene timestamps...")

    matched_scenes_file = "./tmp/matched_scenes.json"
    start_time = time.time()
    time.sleep(1)
    success = process_video_scenes_and_transcription(
        scenes_dir, csv_file, output_path, matched_scenes_file
    )
    end_time = time.time()
    if not success:
        logger.error("Transcript splitting failed.")
        return
    logger.info(
        "Transcript splitting completed successfully, took %.2f seconds."
        % (end_time - start_time)
    )

    # Step 4: Chunk transcriptions
    logger.info("Step 5: Chunking transcriptions...")
    chunked_scenes_file = "./tmp/matched_scenes_chunked.json"
    start_time = time.time()
    success = chunk_transcriptions(matched_scenes_file, chunked_scenes_file)
    end_time = time.time()
    if not success:
        logger.error("Chunking transcriptions failed.")
        return
    logger.info(
        "Chunking transcriptions completed successfully, took %.2f seconds."
        % (end_time - start_time)
    )

    # Step 5: Process scenes with OCR
    logger.info("Step 6: Processing scenes with OCR...")
    scenes_with_ocr_file = "./tmp/scenes_with_ocr.json"
    start_time = time.time()
    success = asyncio.run(
        process_scenes_with_ocr_async(
            chunked_scenes_file,
            scenes_with_ocr_file,
            scenes_dir,
            batch_size=10,
        )
    )
    end_time = time.time()
    if not success:
        logger.error("OCR processing failed.")
        return
    logger.info(
        "OCR processing completed successfully, took %.2f seconds."
        % (end_time - start_time)
    )

    # Step 7: Add video data to OpenSearch
    logger.info("Step 8: Adding video data to OpenSearch...")
    special_instructions = (
        "The above document is a transcription chunk from a video scene."
    )
    success = process_video_data_and_add_to_opensearch(
        scenes_with_ocr_file,
        True,
        special_instructions,
        media_file_uri,
        metadata,
    )
    if not success:
        logger.error("Adding data to OpenSearch failed.")
        return False
    logger.info(
        "Video data successfully added to OpenSearch, pipeline completed."
    )
    pipeline_end_time = time.time()
    logger.info("Video processing pipeline completed successfully!")
    logger.info(
        f"Total time taken: {pipeline_end_time - pipeline_start_time:.2f} seconds"
    )

    # Mark file as processed in DynamoDB
    mark_file_processed(processed_files_table, media_file_uri, "video_processor", etag)

    return True


# Example usage
def run():
    step_function_input = os.environ.get("STEP_FUNCTION_INPUT")

    # Test event
    # step_function_input = json.dumps(
    #     {
    #         "TranscriptionJob": {
    #             "Transcript": {
    #                 "TranscriptFileUri": "https://example.com/transcript.json"
    #             },
    #             "Media": {
    #                 "MediaFileUri": "s3://example-bucket/example-file.mp4"
    #             },
    #             "TranscriptionJobName": "Example-Transcription-Job",
    #         }
    #     }
    # )

    try:
        input_data = json.loads(step_function_input)

        job = input_data.get("transcribe", input_data)["TranscriptionJob"]
        etag = input_data.get("etag", "")
        transcript_uri = job["Transcript"][
            "TranscriptFileUri"
        ]

        media_file_uri = job["Media"]["MediaFileUri"]

    except Exception as e:
        logger.error(f"Error processing step function input: {e}")
        sys.exit(1)

    with media_writer(media_file_uri, etag, input_data.get("execution_start")):
        metadata = get_s3_metadata(media_file_uri, etag=etag)
        result = main(media_file_uri, transcript_uri, metadata, etag)
    print(result)

    sys.exit(0 if result else 1)


if __name__ == "__main__":
    run()
