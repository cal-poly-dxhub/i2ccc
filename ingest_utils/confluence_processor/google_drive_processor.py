import logging

import pandas as pd
from s3_uploader import S3Uploader
from stack_config import load_config

from google_drive.client import GoogleDriveClient

logger = logging.getLogger()
logger.setLevel(logging.INFO)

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

output_dir = google_drive_downloads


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


def _get_normalized_file_name(self, file_name: str) -> str:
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


def _sanitize_drive_file_url(self, url: str | None) -> str | None:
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


def _process_folder_recursively(
    client: GoogleDriveClient,
    folder_id: str,
    is_subscriber: bool,
    parent_folder_name: str | None = None,
    parent_folder_url: str | None = None,
    skip_existing: bool = False,
):
    """
    1. Recursively processes a Google Drive folder, including subfolders and files,
    2. MP4 dominance logic and uploading to S3 with type-based folders
    3. Passes immediate parent folder name and URL to file uploads
    """
    logger.debug(f"Recursively processing folder ID: {folder_id}")

    # Get current folder's name and URL
    current_folder_name = get_folder_name(folder_id)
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
                    file_item,
                    is_subscriber,
                    source_url=file_source_url,
                    parent_folder_name=current_folder_name,
                    parent_folder_url=current_folder_url,
                )

    # Recursively process subfolders
    for subfolder_item in folders:
        subfolder_id = subfolder_item["id"]
        _process_folder_recursively(
            subfolder_id,
            is_subscriber,
            parent_folder_name=current_folder_name,
            parent_folder_url=current_folder_url,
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


def _download_and_upload_file(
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
            if file_exists(predicted_key):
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
                    response = self._export_via_direct_url(file_id, mime_type, name)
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
            output_path = os.path.join(self.output_dir, name)
            logger.debug(
                f"Appended extension for exported file. New path: {output_path}"
            )

        with open(output_path, "wb") as f:
            f.write(response)
        logger.info(f"Downloaded from Drive: {name} -> {output_path}")

        #  Check if file is public and adjust is_subscriber_content
        is_public = self.is_file_public(file_id)
        if is_public:
            logger.info(
                f"File '{name}' is public. Setting member-content to false in S3 metadata."
            )
            is_subscriber_content = False

        # Convert DOCX/PPTX to PDF and upload PDF only
        ext = os.path.splitext(output_path)[1].lower()
        if ext in [".docx", ".pptx"]:
            pdf_path = self.convert_to_pdf(output_path, self.output_dir)
            if pdf_path and os.path.exists(pdf_path):
                logger.info(f"Converted {output_path} to PDF: {pdf_path}")
                # Upload the PDF instead
                s3_object_name = os.path.basename(pdf_path)
                sanitized_source_url = (
                    _sanitize_drive_file_url(source_url) if source_url else None
                )
                upload_success = self.s3_uploader.upload_file(
                    pdf_path,
                    s3_object_name,
                    is_subscriber_content,
                    source_url=sanitized_source_url,
                    parent_folder_name=parent_folder_name,
                    parent_folder_url=parent_folder_url,
                    skip_if_exists=self.skip_existing,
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
                output_path,
                s3_object_name,
                is_subscriber_content,
                source_url=sanitized_source_url,
                parent_folder_name=parent_folder_name,
                parent_folder_url=parent_folder_url,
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
        return
        # return drive_processor.stats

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
            _process_folder_recursively(folder_id, is_subscriber, skip_existing)

        except Exception as e:
            logger.error(f"An unexpected error occurred for URL {url}: {e}")
            # drive_processor.stats["failed"] += 1

    # logger.info(
    #     f"\nGoogle Drive asset processing complete. Summary: {drive_processor.stats}"
    # )
    # return drive_processor.stats
