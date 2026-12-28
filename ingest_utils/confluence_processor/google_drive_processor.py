import logging
import os
import re
import subprocess

import pandas as pd
import pymediainfo
from google.auth.transport.requests import AuthorizedSession
from googleapiclient.errors import HttpError
from s3_uploader import S3Uploader
from stack_config import load_config

from google_drive.client import GoogleDriveClient
from url_processor.source_url import GoogleDriveFileURL, GoogleDriveFolderURL, from_url

# TODO
# from google_drive.file import DriveFile
# from google_drive.folder import DriveFolder

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Constants for video processing
DURATION_THRESHOLD_HOURS = 3  # Videos longer than 3 hours will be split
CHUNK_DURATION_HOURS = 1.5  # Each chunk will be 1.5 hours long
SIZE_THRESHOLD_GB = 2  # Videos bigger than 2GB will be split
MAX_CHUNK_SIZE_GB = 2  # Maximum size per chunk for Lambda processing

direct_export_urls = {
    "application/vnd.google-apps.document": "https://docs.google.com/document/d/{id}/export?format=docx",
    "application/vnd.google-apps.presentation": "https://docs.google.com/presentation/d/{id}/export/pptx",
    "application/vnd.google-apps.spreadsheet": "https://docs.google.com/spreadsheets/d/{id}/export?format=xlsx",
}

CONFLUENCE_ASSETS_LINKS = "confluence_asset_links.csv"

# TODO move
stats = {
    "uploaded": 0,
    "already_in_s3": 0,
    "unsupported_skipped": 0,
    "mp4_dominance_skipped": 0,
    "failed": 0,
    "uploaded_files": [],
}

output_dir = "google_drive_downloads"

native_types = {
    "application/vnd.google-apps.document": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "application/vnd.google-apps.spreadsheet": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "application/vnd.google-apps.presentation": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    "application/vnd.google-apps.drawing": "image/png",
    "application/vnd.google-apps.script": "application/vnd.google-apps.script+json",
    "application/vnd.google-apps.form": "application/zip",
    "application/vnd.google-apps.site": "text/html",
    "application/vnd.google-apps.fusiontable": "application/zip",
}

blob_types = {
    "application/pdf",
    "image/jpeg",
    "image/png",
    "text/plain",
    "application/zip",
    "video/mp4",
    "audio/mpeg",
    "audio/wav",
    "text/vtt",
    "audio/mp4",
}

PIPELINE_SUPPORTED_EXTENSIONS = {
    "mp4",
    "webm",
    "pdf",
    "mp3",
    "wav",
    "flac",
    "m4a",
    "txt",
    "vtt",
}


def read_confluence_links(confluence_csv_path):
    try:
        # Expecting 'url' and 'is_subscriber_content' columns
        assets_df = pd.read_csv(confluence_csv_path)
        print(assets_df)
        if (
            "url" not in assets_df.columns
            or "is_subscriber_content" not in assets_df.columns
        ):
            raise ValueError(
                "'confluence_asset_links' must contain 'url' and 'is_subscriber_content' columns."
            )
        logger.info(f"Found {len(assets_df)} asset links in t.csv")
        return assets_df
    except FileNotFoundError:
        raise RuntimeError(
            "confluence_asset_links.csv not found. Run confluence_processor.py first to generate it."
        )


def _get_folder_id(url: str) -> str:
    """Extract folder ID from Google Drive URL"""
    try:
        # Handle various Google Drive URL formats
        if "/folders/" in url:
            return url.split("/folders/")[1].split("?")[0]
        elif (
            "id=" in url
        ):  # For direct file links that might be used for folders implicitly
            return url.split("id=")[1].split("&")[0]
        else:
            raise ValueError(f"Could not extract folder ID from URL: {url}")
    except IndexError:
        raise ValueError(f"Could not extract folder ID from URL: {url}")


def create_processing_list(assets_df) -> list[GoogleDriveFolderURL]:
    # Process only Google Drive folder URLs from the CSV
    urls_to_process = []
    for index, row in assets_df.iterrows():
        url = str(row["url"]).strip()
        is_subscriber = str(row["is_subscriber_content"]).strip().lower() == "true"

        folder_url = from_url(url, is_subscriber)
        if not isinstance(folder_url, GoogleDriveFolderURL):
            logger.warning(f"Skipping non-Google Drive Folder URL from CSV: {url}")
            continue
        print(folder_url.url, folder_url.id)

        urls_to_process.append(folder_url)

    logger.info(f"Found {len(urls_to_process)} Google Drive folders to process.")

    return urls_to_process


def _get_normalized_file_name(file_name: str) -> str:
    """
    Normalizes a file name by removing common extensions and  suffixes
     make comparison for MP4 dominance logic
    """
    name_without_ext = os.path.splitext(file_name)[0]
    # Remove common suffixes that might differentiate files of the same content
    # Order matters: removes longer more specific patterns first
    suffixes_to_remove = ["_recording", "_chat", "_audio", "_transcript", "_video"]
    for suffix in suffixes_to_remove:
        if name_without_ext.lower().endswith(suffix):
            name_without_ext = name_without_ext[: -len(suffix)]
            break  # Assuming only one such suffix per file for simplicity

    # Remove common file extensions for audio/video/text if they are still there
    # This is a fallback in case os.path.splitext didn't catch a complex extension
    name_without_ext = re.sub(
        r"\.(mp4|vtt|m4a|mp3|wav|txt|pdf|docx|xlsx|pptx)$/i",
        "",
        name_without_ext,
        flags=re.IGNORECASE,
    )

    return name_without_ext.strip().lower()


def _sanitize_drive_file_url(url: str | None) -> str | None:
    """
    Removes query parameters and /view, /edit, etc. from Google Drive/Docs/Sheets/Slides URLs,
    returning a clean link with just the file/folder/document ID.
    """
    if not url:
        return url
    # Google Drive file
    match = re.match(r"(https://drive\.google\.com/file/d/[^/]+)", url)
    if match:
        return match.group(1)
    # Google Docs/Sheets/Slides
    match = re.match(
        r"(https://docs\.google\.com/(?:document|spreadsheets|presentation)/d/[^/]+)",
        url,
    )
    if match:
        return match.group(1)
    # Google Drive folder
    match = re.match(r"(https://drive\.google\.com/drive/folders/[^/?]+)", url)
    if match:
        return match.group(1)
    return url


def get_folder_name(client: GoogleDriveClient, folder_id: str) -> str:
    """Fetches the name of a Google Drive folder given ID"""
    try:
        folder = (
            client.service.files()
            .get(
                fileId=folder_id,
                fields="name",
                # needs to be true (cant access if not true big bug )
                supportsAllDrives=True,
            )
            .execute()
        )
        return folder.get("name", f"unknown_folder_name_{folder_id}")
    except HttpError as e:
        logger.error(
            f"Could not get name for folder ID {folder_id} due to HTTP error: {e}"
        )
        return f"error_folder_name_{folder_id}"
    except Exception as e:
        logger.error(f"Unexpected error getting folder name for {folder_id}: {e}")
        return f"error_folder_name_{folder_id}"


def build_files_and_folders(folder_items, parent_folder_name, parent_folder_url):
    """
    Takes in a Google Drive list objects JSON.
    Returns the files and folders as their appropriate objects.
    """

    @dataclass(frozen=True)
    class DriveFolder:
        name: str
        mime_type: str
        source_url: GoogleDriveFileURL | None
        parent_folder_name: str
        parent_folder_url: str

    @dataclass(frozen=True)
    class DriveFile(DriveFolder):
        size: int

    files, folders = [], []
    for item in folder_items:
        if item["mimeType"] == "application/vnd.google-apps.folder":
            folders.append(
                DriveFolder(
                    item["name"],
                    item["mimeType"],
                    from_url(item["webViewLink"]),
                    parent_folder_name,
                    parent_folder_url,
                )
            )
        else:
            files.append(
                DriveFile(
                    item["name"],
                    item["mimeType"],
                    from_url(item["webViewLink"]),
                    parent_folder_name,
                    parent_folder_url,
                    item["size"],
                )
            )

    return files, folders


def group_files_by_normalized_name(files):
    """
    Takes in a list of files and groups them by normalized name.

    Example:
        [Talk_video.mp4, Talk_audio.m4a, Talk_transcript.vtt, Slides.pdf]
        -> {"talk": [Talk_video.mp4, Talk_audio.m4a, Talk_transcript.vtt],
            "slides": [Slides.pdf]}
    """

    # Group files by normalized name for MP4 dominance logic
    normalized_groups: dict[str, list[dict]] = {}
    for file in files:
        normalized_name = _get_normalized_file_name(file.name)
        if normalized_name not in normalized_groups:
            normalized_groups[normalized_name] = []
        normalized_groups[normalized_name].append(file)

    return normalized_groups


def filter_files_by_priority(normalized_groups):
    """
    Takes in a normalized grouping of files and filters out any superceeded files.
    Returns a list of files to process

    Example:
        {"talk": [Talk_video.mp4, Talk_audio.m4a, Talk_transcript.vtt],
        "slides": [Slides.pdf]} => [Talk_video.mp4, Slides.pdf]
    """
    files = []
    # Process files within the current folder, applying MP4 dominance
    for name, group_files in normalized_groups.items():
        has_mp4_in_group = any(file.mime_type == "video/mp4" for file in group_files)

        for file in group_files:
            if file.mime_type == "video/mp4":
                files.append(file)
            elif has_mp4_in_group and file.mime_type in [
                "text/vtt",
                "audio/mp4",
                "audio/mpeg",
            ]:
                # Skip VTT/M4A if an MP4 with the same normalized name is present in this group
                logger.debug(
                    f"Skipping {file.name} ({file.mime_type}) because an MP4 with a similar name ({file.name}) is present in the group."
                )
                stats["mp4_dominance_skipped"] += 1
                continue
            else:
                # Download all other file types, and VTT/M4A if no MP4 in this group
                files.append(file)
    return files


# TODO!
from dataclasses import dataclass


@dataclass(frozen=True)
class DriveFolder:
    name: str
    mime_type: str
    source_url: GoogleDriveFileURL | None
    parent_folder_name: str
    parent_folder_url: str


@dataclass(frozen=True)
class DriveFile(DriveFolder):
    size: int


def walk_folders_recursively(
    client: GoogleDriveClient,
    source_url: GoogleDriveFolderURL,
):
    """
    Recursively processes a Google Drive folder, including subfolders and files.
    Returns a complete list of files to process.
    """
    logger.debug(f"Recursively processing folder ID: {source_url.id}")

    # Get current folder's name and URL
    current_folder_name = get_folder_name(client, source_url.id)
    current_folder_url = f"https://drive.google.com/drive/folders/{source_url.id}"

    items_in_folder = client.list_folder(source_url.id)
    files, folders = build_files_and_folders(
        items_in_folder, current_folder_name, current_folder_url
    )

    # Base case, nothing left to process
    if not files and not folders:
        return []

    normalized_groups = group_files_by_normalized_name(files)
    filtered_files = filter_files_by_priority(normalized_groups)

    files_to_process = list(filtered_files)
    # Recursively process subfolders
    for subfolder_item in folders:
        subfolder_source = GoogleDriveFolderURL(
            f"https://drive.google.com/drive/folders/{subfolder_item.source_url.id}",
            source_url.is_subscriber_content,
        )
        subfiles = walk_folders_recursively(client, subfolder_source)
        files_to_process.extend(subfiles)

    return files_to_process


def _predicted_s3_keys(name: str, mime_type: str) -> list[str]:
    """
    Predicts the S3 key(s) a Drive file would end up under after export,
    PDF conversion, or video chunking, so existence can be checked before
    the file is downloaded.
    """
    if mime_type in native_types:
        export_mime_type = native_types[mime_type]
        if "wordprocessingml" in export_mime_type:
            # Downloaded as .docx then converted to PDF (falls back to .docx)
            return [f"{name}.pdf", f"{name}.docx"]
        if "presentationml" in export_mime_type:
            return [f"{name}.pdf", f"{name}.pptx"]
        if "spreadsheetml" in export_mime_type:
            return [f"{name}.xlsx"]
        return [name]
    # Blob files upload under their own name; large videos upload as chunks
    base_name = os.path.splitext(name)[0]
    return [name, f"{base_name}_chunk_001.mp4"]


def _record_upload(success: bool, s3_key: str) -> None:
    stats["uploaded" if success else "failed"] += 1
    if success:
        stats["uploaded_files"].append(s3_key)


def convert_to_pdf(input_path: str, output_dir: str) -> str | None:
    """Convert a document to PDF using LibreOffice"""
    try:
        cmd = [
            "soffice",
            "--headless",
            "--convert-to",
            "pdf",
            "--outdir",
            output_dir,
            input_path,
        ]
        process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        output, error = process.communicate()
        pdf_path = os.path.join(
            output_dir, os.path.splitext(os.path.basename(input_path))[0] + ".pdf"
        )
        if process.returncode == 0 and os.path.exists(pdf_path):
            return pdf_path
        else:
            logger.error(f"PDF conversion failed: {error.decode()}")
            return None
    except Exception as e:
        logger.error(f"Error converting file to PDF: {e}")
        return None


def _export_via_direct_url(
    client: GoogleDriveClient, file_id: str, mime_type: str, name: str
):
    """
    Fallback for Google Workspace files over the 10 MB files.export limit:
    the docs.google.com export endpoints accept the same credentials
    without that cap.
    """
    url_template = direct_export_urls.get(mime_type)
    if not url_template:
        return None
    logger.info(
        f"'{name}' exceeds the export API size limit; retrying via direct export URL"
    )
    session = AuthorizedSession(client.credentials)
    resp = session.get(url_template.format(id=file_id))
    if resp.status_code != 200:
        logger.error(f"Direct export failed for '{name}' (HTTP {resp.status_code})")
        return None
    return resp.content


def is_file_public(service, file_id: str) -> bool:
    """Check if a Google Drive file is public (anyone can read)."""
    try:
        permissions = (
            service.permissions()
            .list(fileId=file_id, supportsAllDrives=True)
            .execute()
            .get("permissions", [])
        )
        for perm in permissions:
            if perm.get("type") == "anyone" and perm.get("role") in (
                "reader",
                "commenter",
                "writer",
            ):
                return True
        return False
    except Exception as e:
        logger.warning(f"Could not check permissions for file {file_id}: {e}")
        return False


def get_video_duration_seconds(file_path: str) -> float | None:
    try:
        media_info = pymediainfo.MediaInfo.parse(file_path)

        # Get duration from video track
        for track in media_info.tracks:
            if track.track_type == "Video":
                if hasattr(track, "duration") and track.duration:
                    # Duration is in milliseconds, convert to seconds
                    duration_seconds = float(track.duration) / 1000.0
                    return duration_seconds

        logger.warning(f"No video duration found for {file_path}")
        return None

    except Exception as e:
        logger.error(f"Error getting video duration for {file_path}: {e}")
        return None


def get_video_size_gb(file_path: str) -> float | None:
    try:
        size_bytes = os.path.getsize(file_path)
        size_gb = size_bytes / (1024 * 1024 * 1024)  # Convert to GB
        return size_gb
    except Exception as e:
        logger.error(f"Error getting video size for {file_path}: {e}")
        return None


def should_split_video(duration_seconds: float, file_size_bytes: int) -> bool:
    duration_hours = duration_seconds / 3600.0
    file_size_gb = file_size_bytes / (1024**3)
    # Split if duration > 3 hours OR size > 2GB
    return duration_hours > DURATION_THRESHOLD_HOURS or file_size_gb > SIZE_THRESHOLD_GB


def calculate_chunks(duration_seconds: float, file_size_bytes: int) -> list[dict]:
    duration_hours = duration_seconds / 3600.0
    file_size_gb = file_size_bytes / (1024**3)

    chunks = []
    MIN_CHUNK_DURATION = 2  # seconds, skip chunks smaller than this

    # --- Adaptive Chunker  ---
    # Determine chunk duration based on what creates smaller chunks
    if file_size_gb > SIZE_THRESHOLD_GB:
        # Size-based splitting: ensure each chunk is under 2GB
        num_chunks_for_size = max(2, int(file_size_gb / MAX_CHUNK_SIZE_GB) + 1)
        chunk_duration_seconds = duration_seconds / num_chunks_for_size
    elif duration_hours > DURATION_THRESHOLD_HOURS:
        # Duration-based splitting: 1.5-hour chunks
        chunk_duration_seconds = CHUNK_DURATION_HOURS * 3600
    else:
        return [
            {
                "start_time": 0,
                "duration": duration_seconds,
                "chunk_num": 1,
                "relative_time": 0.0,
            }
        ]

    num_chunks = int(duration_seconds / chunk_duration_seconds) + 1

    cumulative_time = 0.0
    for part in range(1, num_chunks + 1):
        start_time = (part - 1) * chunk_duration_seconds
        if start_time >= duration_seconds:
            continue
        chunk_duration = min(chunk_duration_seconds, duration_seconds - start_time)
        if chunk_duration < MIN_CHUNK_DURATION:
            # Skip tiny last chunk
            continue
        relative_time = cumulative_time
        chunks.append(
            {
                "start_time": start_time,
                "duration": chunk_duration,
                "chunk_num": part,
                "relative_time": relative_time,
            }
        )
        cumulative_time += chunk_duration

    return chunks


def process_video_file(
    s3_uploader: S3Uploader,
    file_path: str,
    s3_key: str,
    is_subscriber_content: bool,
    source_url: str | None = None,
    parent_folder_name: str | None = None,
    parent_folder_url: str | None = None,
    skip_existing: bool = False,
) -> bool:
    try:
        # Get video duration and file size
        duration_seconds = get_video_duration_seconds(file_path)
        file_size_bytes = os.path.getsize(file_path)

        if duration_seconds is None:
            logger.error(f"Could not get duration for {file_path}")
            return False

        # Check if splitting is needed
        if not should_split_video(duration_seconds, file_size_bytes):
            logger.info(f"Video {file_path} does not need splitting")
            # Upload as single file with global timestamp
            sanitized_source_url = (
                _sanitize_drive_file_url(source_url) if source_url else None
            )
            success = s3_uploader.upload_file(
                file_path,
                s3_key,
                is_subscriber_content,
                source_url=sanitized_source_url,
                parent_folder_name=parent_folder_name,
                parent_folder_url=parent_folder_url,
                relative_start_time=0,  # Always include, even if zero
                skip_if_exists=skip_existing,
            )

            _record_upload(success, s3_key)
            return success
        else:
            logger.info(
                f"Video {file_path} is being chunked. The original large file will NOT be uploaded to S3."
            )

        # Calculate chunks
        chunks = calculate_chunks(duration_seconds, file_size_bytes)
        logger.info(f"Splitting {file_path} into {len(chunks)} chunks")

        success = True
        for chunk in chunks:
            # Create chunk file using ffmpeg
            chunk_file_path = _create_video_chunk(
                file_path,
                chunk["start_time"],
                chunk["duration"],
                chunk["chunk_num"],
            )

            if chunk_file_path:
                # Create S3 key for chunk
                base_name = os.path.splitext(s3_key)[0]
                chunk_s3_key = f"{base_name}_chunk_{chunk['chunk_num']:03d}.mp4"

                sanitized_source_url = (
                    _sanitize_drive_file_url(source_url) if source_url else None
                )
                chunk_success = s3_uploader.upload_file(
                    chunk_file_path,
                    chunk_s3_key,
                    is_subscriber_content,
                    source_url=sanitized_source_url,
                    parent_folder_name=parent_folder_name,
                    parent_folder_url=parent_folder_url,
                    relative_start_time=int(chunk["relative_time"]),
                    skip_if_exists=skip_existing,
                )

                if not chunk_success:
                    success = False
                _record_upload(chunk_success, chunk_s3_key)
                # add other meta data stuff
                chunk["source_url"] = source_url
                chunk["parent_folder_name"] = parent_folder_name
                chunk["parent_folder_url"] = parent_folder_url

                # Clean up chunk file
                os.remove(chunk_file_path)
            else:
                success = False

        return success

    except Exception as e:
        logger.error(f"Error processing video file {file_path}: {e}")
        return False


def _create_video_chunk(
    input_file: str, start_time: float, duration: float, chunk_num: int
) -> str | None:
    # ffmpeg
    try:
        output_file = f"{input_file}_chunk_{chunk_num:03d}.mp4"

        # ffmpeg  to slice
        cmd = [
            "ffmpeg",
            "-i",
            input_file,
            "-ss",
            str(start_time),
            "-t",
            str(duration),
            "-c",
            "copy",  # Copy without re-encoding for speed
            "-avoid_negative_ts",
            "make_zero",
            "-y",  # Overwrite output file
            output_file,
        ]

        result = subprocess.run(cmd, capture_output=True, text=True)

        if result.returncode == 0:
            logger.info(f"Created chunk {chunk_num}: {output_file}")
            return output_file
        else:
            logger.error(f"ffmpeg failed for chunk {chunk_num}: {result.stderr}")
            return None

    except Exception as e:
        logger.error(f"Error creating video chunk {chunk_num}: {e}")
        return None


def main():
    logger.debug("Starting main function for Google Drive processing.")
    os.makedirs(output_dir, exist_ok=True)

    config = load_config(needs=("s3_bucket_name",))

    # TODO: move into some sort of load_required_config fun
    s3_bucket_name = config["s3_bucket_name"]
    aws_region = config["aws_region"]
    skip_existing = config["skip_existing_s3_files"]

    client = GoogleDriveClient.from_env()
    s3_uploader = S3Uploader(bucket_name=s3_bucket_name, region_name=aws_region)

    assets_df = read_confluence_links(CONFLUENCE_ASSETS_LINKS)

    urls_to_process: list[GoogleDriveFolderURL] = create_processing_list(assets_df)

    if not urls_to_process:
        logger.info("No Google Drive folder URLs found in .csv. Exiting.")
        return stats

    files_to_process = []
    # Process each Google Drive URL
    for source_url in urls_to_process:
        logger.info(
            f"\nProcessing Google Drive folder: {source_url.url} (Subscriber: {source_url.is_subscriber_content})"
        )

        try:
            # Initiate recursive processing for the top-level folder
            files_in_folder = walk_folders_recursively(
                client,
                source_url,
            )
            files_to_process.extend(files_in_folder)
        except Exception as e:
            logger.error(f"An unexpected error occurred for URL {source_url.url}: {e}")
            stats["failed"] += 1

    for file in files_in_folder:
        print(file.name)

    logger.info(f"\nGoogle Drive asset processing complete. Summary: {stats}")

    return stats


# main()
