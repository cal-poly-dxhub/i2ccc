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


def create_processing_list(assets_df):
    # Process only Google Drive folder URLs from the CSV
    google_drive_urls_to_process = []
    for index, row in assets_df.iterrows():
        url = str(row["url"]).strip()
        is_subscriber = str(row["is_subscriber_content"]).strip().lower() == "true"

        # Non-Drive URLs (e.g. Panopto viewer links) also contain "id=" and
        # would otherwise be mistaken for Drive folders
        if "drive.google.com" not in url:
            logger.warning(f"Skipping non-Google Drive URL from CSV: {url}")
            continue

        # Attempt to get folder ID to confirm it's a Google Drive folder URL
        try:
            folder_id = _get_folder_id(url)
            google_drive_urls_to_process.append(
                {"url": url, "is_subscriber": is_subscriber, "folder_id": folder_id}
            )
        except ValueError:
            logger.warning(f"Skipping non-Google Drive URL from CSV: {url}")
            continue

    logger.info(
        f"Found {len(google_drive_urls_to_process)} Google Drive folders to process."
    )

    return google_drive_urls_to_process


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


def _process_folder_recursively(
    client: GoogleDriveClient,
    s3_uploader: S3Uploader,
    folder_id: str,
    is_subscriber: bool,
    skip_existing: bool = False,
):
    """
    1. Recursively processes a Google Drive folder, including subfolders and files,
    2. MP4 dominance logic and uploading to S3 with type-based folders
    3. Passes immediate parent folder name and URL to file uploads
    """
    logger.debug(f"Recursively processing folder ID: {folder_id}")

    # Get current folder's name and URL
    current_folder_name = get_folder_name(client, folder_id)
    current_folder_url = f"https://drive.google.com/drive/folders/{folder_id}"

    items_in_folder = client.list_folder(folder_id)
    files = [
        item
        for item in items_in_folder
        if item["mimeType"] != "application/vnd.google-apps.folder"
    ]
    folders = [
        item
        for item in items_in_folder
        if item["mimeType"] == "application/vnd.google-apps.folder"
    ]

    # Group files by normalized name for MP4 dominance logic
    file_groups_by_normalized_name: dict[str, list[dict]] = {}
    for file_item in files:
        normalized_name = _get_normalized_file_name(file_item["name"])
        if normalized_name not in file_groups_by_normalized_name:
            file_groups_by_normalized_name[normalized_name] = []
        file_groups_by_normalized_name[normalized_name].append(file_item)

    # Process files within the current folder, applying MP4 dominance
    for normalized_name, group_files in file_groups_by_normalized_name.items():
        has_mp4_in_group = any(f["mimeType"] == "video/mp4" for f in group_files)

        for file_item in group_files:
            file_mime_type = file_item["mimeType"]
            file_name = file_item["name"]
            # Get the source link for the individual file
            file_source_url = file_item.get("webViewLink") or file_item.get(
                "webContentLink"
            )

            if file_mime_type == "video/mp4":
                # Always download MP4
                _download_and_upload_file(
                    client,
                    s3_uploader,
                    file_item,
                    is_subscriber,
                    source_url=file_source_url,
                    parent_folder_name=current_folder_name,
                    parent_folder_url=current_folder_url,
                    skip_existing=skip_existing,
                )
            elif has_mp4_in_group and file_mime_type in [
                "text/vtt",
                "audio/mp4",
                "audio/mpeg",
            ]:
                # Skip VTT/M4A if an MP4 with the same normalized name is present in this group
                logger.debug(
                    f"Skipping {file_name} ({file_mime_type}) because an MP4 with a similar name ({normalized_name}) is present in the group."
                )
                stats["mp4_dominance_skipped"] += 1
                continue
            else:
                # Download all other file types, and VTT/M4A if no MP4 in this group
                _download_and_upload_file(
                    client,
                    s3_uploader,
                    file_item,
                    is_subscriber,
                    source_url=file_source_url,
                    parent_folder_name=current_folder_name,
                    parent_folder_url=current_folder_url,
                    skip_existing=skip_existing,
                )

    # Recursively process subfolders
    for subfolder_item in folders:
        subfolder_id = subfolder_item["id"]
        _process_folder_recursively(
            client,
            s3_uploader,
            subfolder_id,
            is_subscriber,
            skip_existing=skip_existing,
        )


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


def _download_and_upload_file(
    client: GoogleDriveClient,
    s3_uploader: S3Uploader,
    file: dict,
    is_subscriber_content: bool,
    source_url: str | None = None,
    parent_folder_name: str | None = None,
    parent_folder_url: str | None = None,
    skip_existing: bool = False,
) -> str | None:
    """Download a file from Google Drive and upload it to S3"""
    file_id = file["id"]
    mime_type = file["mimeType"]
    # Drive file names may contain slashes, which would break local paths
    # and create unintended S3 "folders"
    name = file["name"].replace("/", "_").replace("\\", "_")

    logger.debug(
        f"Attempting to download file '{name}' (ID: {file_id}, MimeType: {mime_type})"
    )

    predicted_keys = _predicted_s3_keys(name, mime_type)

    # Skip files the ingest pipeline can't process (routing lambda would
    # ignore them anyway), so we never download them
    final_ext = os.path.splitext(predicted_keys[0])[1].lstrip(".").lower()
    if final_ext not in PIPELINE_SUPPORTED_EXTENSIONS:
        logger.info(
            f"Skipping {name} - final type '{final_ext or mime_type}' is unsupported by the ingest pipeline"
        )
        stats["unsupported_skipped"] += 1
        return None

    # Skip before downloading so already-synced files cost nothing
    if skip_existing:
        for predicted_key in predicted_keys:
            if s3_uploader.file_exists(predicted_key):
                logger.info(f"Skipping {name} - already exists in S3")
                stats["already_in_s3"] += 1
                return None

    output_path = os.path.join(output_dir, name)

    try:
        request = None
        export_mime_type = None

        if mime_type in native_types:
            export_mime_type = native_types[mime_type]
            request = client.service.files().export(
                fileId=file_id, mimeType=export_mime_type
            )
            logger.debug(
                f"Exporting Google Workspace file '{name}' to MimeType: {export_mime_type}"
            )
        elif mime_type in blob_types:
            request = client.service.files().get_media(fileId=file_id)
            logger.debug(
                f"Getting media for blob file '{name}' (MimeType: {mime_type})"
            )
        else:
            logger.debug(
                f"Skipping unsupported Google Drive file type: {mime_type} - {name}"
            )
            return None

        # Download the file
        if request:
            try:
                response = request.execute()
            except HttpError as e:
                if export_mime_type and "exportSizeLimitExceeded" in str(e):
                    response = _export_via_direct_url(client, file_id, mime_type, name)
                    if response is None:
                        raise
                else:
                    raise
            logger.debug(
                f"Google Drive API request executed successfully for '{name}'."
            )
        else:
            logger.debug(f"No request object created for '{name}', skipping download.")
            return None

        # For exported files response is bytes  get_media it's bytes directly
        if export_mime_type and export_mime_type.startswith(
            "application/vnd.openxmlformats"
        ):
            # Append appropriate extension for exported Google Workspace files
            if "wordprocessingml" in export_mime_type:
                name += ".docx"
            elif "spreadsheetml" in export_mime_type:
                name += ".xlsx"
            elif "presentationml" in export_mime_type:
                name += ".pptx"
            output_path = os.path.join(output_dir, name)
            logger.debug(
                f"Appended extension for exported file. New path: {output_path}"
            )

        with open(output_path, "wb") as f:
            f.write(response)
        logger.info(f"Downloaded from Drive: {name} -> {output_path}")

        #  Check if file is public and adjust is_subscriber_content
        is_public = is_file_public(client.service, file_id)
        if is_public:
            logger.info(
                f"File '{name}' is public. Setting member-content to false in S3 metadata."
            )
            is_subscriber_content = False

        # Convert DOCX/PPTX to PDF and upload PDF only
        ext = os.path.splitext(output_path)[1].lower()
        if ext in [".docx", ".pptx"]:
            pdf_path = convert_to_pdf(output_path, output_dir)
            if pdf_path and os.path.exists(pdf_path):
                logger.info(f"Converted {output_path} to PDF: {pdf_path}")
                # Upload the PDF instead
                s3_object_name = os.path.basename(pdf_path)
                sanitized_source_url = (
                    _sanitize_drive_file_url(source_url) if source_url else None
                )
                upload_success = s3_uploader.upload_file(
                    pdf_path,
                    s3_object_name,
                    is_subscriber_content,
                    source_url=sanitized_source_url,
                    parent_folder_name=parent_folder_name,
                    parent_folder_url=parent_folder_url,
                    skip_if_exists=skip_existing,
                )
                if upload_success:
                    logger.debug(
                        f"S3 upload successful for {pdf_path}. Removing local files."
                    )
                    os.remove(output_path)
                    os.remove(pdf_path)
                else:
                    logger.error(
                        f"S3 upload failed for {pdf_path}. Keeping local files for inspection."
                    )
                _record_upload(upload_success, s3_object_name)
                return pdf_path if upload_success else None
            else:
                logger.error(
                    f"PDF conversion failed for {output_path}. Uploading original file instead."
                )
                # Fallback to uploading the original file

        # Upload all other files to the configured s3_subfolder (no separate type-based folders)
        s3_object_name = f"{name}"

        # Check if this is a video file and process it before uploading
        file_ext = os.path.splitext(output_path)[1].lower()
        if file_ext in [".mp4", ".avi", ".mov", ".mkv", ".wmv", ".flv", ".webm"]:
            # Process video file with splitting if needed
            logger.info(f"Video file detected, checking for processing: {name}")
            sanitized_source_url = (
                _sanitize_drive_file_url(source_url) if source_url else None
            )
            chunked = process_video_file(
                s3_uploader,
                output_path,
                s3_object_name,
                is_subscriber_content,
                source_url=sanitized_source_url,
                parent_folder_name=parent_folder_name,
                parent_folder_url=parent_folder_url,
                skip_existing=skip_existing,
            )
            if chunked:
                logger.info(
                    f"INFO: {name} was chunked. Skipping upload of the original file to S3."
                )

                os.remove(output_path)  # Clean up local file after chunking
                return output_path

        sanitized_source_url = (
            _sanitize_drive_file_url(source_url) if source_url else None
        )
        upload_success = s3_uploader.upload_file(
            output_path,
            s3_object_name,
            is_subscriber_content,
            source_url=sanitized_source_url,
            parent_folder_name=parent_folder_name,
            parent_folder_url=parent_folder_url,
            skip_if_exists=skip_existing,
        )
        if upload_success:
            logger.debug(f"S3 upload successful for {name}. Removing local file.")
            os.remove(output_path)  # Clean up local file after upload
        else:
            logger.error(
                f"S3 upload failed for {name}. Keeping local file for inspection."
            )
        _record_upload(upload_success, s3_object_name)
        return output_path if upload_success else None

    except Exception as e:
        logger.error(
            f"Error during download or upload of {name} from Google Drive: {e!s}"
        )
        stats["failed"] += 1
        if os.path.exists(output_path):
            os.remove(output_path)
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

    google_drive_urls_to_process = create_processing_list(assets_df)

    if not google_drive_urls_to_process:
        logger.info("No Google Drive folder URLs found in .csv. Exiting.")
        return stats

    # Process each Google Drive URL
    for item in google_drive_urls_to_process:
        url = item["url"]
        is_subscriber = item["is_subscriber"]
        folder_id = item["folder_id"]

        logger.info(
            f"\nProcessing Google Drive folder: {url} (Subscriber: {is_subscriber})"
        )

        try:
            # Initiate recursive processing for the top-level folder
            _process_folder_recursively(
                client,
                s3_uploader,
                folder_id,
                is_subscriber,
                skip_existing=skip_existing,
            )

        except Exception as e:
            logger.error(f"An unexpected error occurred for URL {url}: {e}")
            stats["failed"] += 1

    logger.info(f"\nGoogle Drive asset processing complete. Summary: {stats}")
    return stats
