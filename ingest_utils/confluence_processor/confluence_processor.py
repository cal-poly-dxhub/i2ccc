import os
from collections import defaultdict
from hashlib import sha256
from urllib.parse import urlsplit

import pandas as pd  # type: ignore
import requests  # type: ignore
from confluence_scraper import ConfluenceScraper
from dotenv import load_dotenv
from ingest.routing.processors import PROCESSORS
from s3_uploader import S3Uploader
from stack_config import load_config

DOWNLOAD_DIR = "confluence_downloads"
ASSET_LINKS_CSV = "confluence_asset_links.csv"


def download_file(url: str, output_path: str) -> str | None:
    """
    Downloads a file from a given URL to the specified output path.
    Returns the path if successful, None otherwise.
    """
    # Use browser user-agent to bypass bot protection
    headers = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
    }
    try:
        response = requests.get(url, stream=True, headers=headers)
        response.raise_for_status()  # Raise an HTTPError for bad responses (4xx or 5xx)

        with open(output_path, "wb") as f:
            f.writelines(response.iter_content(chunk_size=8192))
        print(f"Downloaded: {url} -> {output_path}")
        return output_path
    except requests.exceptions.RequestException as e:
        print(f"Error downloading {url}: {e}")
        return None


def main() -> dict:
    """
    Scrapes Confluence, writes the asset-links CSV, and uploads directly
    downloadable assets to S3. Returns a summary dict of counts so callers
    (e.g. the cloud collector job) can report success/failure.
    """
    summary = {
        "total_assets": 0,
        "drive_folders_deferred": 0,
        "unsupported_skipped": 0,
        "already_in_s3": 0,
        "uploaded": 0,
        "failed": 0,
        "uploaded_files": [],
    }

    # Load config from config.yaml
    config = load_config(needs=("s3_bucket_name",))

    # Load environment variables
    env_file = config.get("env_file", "names.env")
    load_dotenv(env_file)

    confluence_api_token = os.getenv("CONFLUENCE_API")
    if not confluence_api_token:
        print(
            "WARNING: CONFLUENCE_API token not found in environment. Authentication may fail."
        )
        print(f"Please set CONFLUENCE_API in your {env_file} file.")

    confluence_urls = config.get("confluence_urls", [])

    # Backward compatibility: if confluence_url exists, use it
    if not confluence_urls and "confluence_url" in config:
        confluence_urls = [config["confluence_url"]]

    if not confluence_urls:
        raise RuntimeError(
            "No Confluence URLs found in config. Please add confluence_urls to config.yaml"
        )

    s3_bucket_name = config["s3_bucket_name"]
    aws_region = config.get("aws_region", "us-west-2")
    s3_subfolder = config.get("s3_subfolder", "").strip()
    skip_existing = config.get("skip_existing_s3_files", False)

    if skip_existing:
        print("Skip existing S3 files is ENABLED - will not re-upload existing files")
    else:
        print("Skip existing S3 files is DISABLED - will overwrite existing files")

    os.makedirs(DOWNLOAD_DIR, exist_ok=True)

    uploader = S3Uploader(bucket_name=s3_bucket_name, region_name=aws_region)

    # Scrape assets from all Confluence URLs
    all_assets = []
    for confluence_url in confluence_urls:
        print(f"\nScraping assets from: {confluence_url}")
        scraper = ConfluenceScraper(
            base_url=confluence_url, api_token=confluence_api_token
        )
        assets = scraper.scrape_assets()

        if assets:
            print(f"Found {len(assets)} assets from {confluence_url}")
            all_assets.extend(assets)
        else:
            print(f"No assets found from {confluence_url}")

    if not all_assets:
        print("\nNo assets found from any Confluence URL. Exiting.")
        return summary

    # Save all extracted links to a CSV file
    print(f"\nSaving extracted asset links to {ASSET_LINKS_CSV}")
    df_links = pd.DataFrame(all_assets, columns=["url", "file_type", "is_subscriber_content"])
    df_links.to_csv(ASSET_LINKS_CSV, index=False)
    print(f"Total assets found from all Confluence URLs: {len(all_assets)}")
    summary["total_assets"] = len(all_assets)

    # Resolve collisions across all pages before checking which keys already exist.
    origins = defaultdict(set)
    downloads = []
    for asset in all_assets:
        url = asset["url"]
        source = asset["source"]

        if source and source.kind == "google_drive" and source.subtype == "folder":
            summary["drive_folders_deferred"] += 1
            continue

        if not source or source.kind != "file" or asset["file_type"] not in PROCESSORS:
            print(f"Skipping unsupported link: {url}")
            summary["unsupported_skipped"] += 1
            continue

        parts = urlsplit(url)
        file_name = parts.path.rsplit("/", 1)[-1]
        origin = parts.hostname + parts.path
        origins[file_name].add(origin)
        downloads.append((file_name, origin, url, asset["is_subscriber_content"]))

    for file_name, origin, url, is_subscriber_content in downloads:
        output_path = os.path.join(DOWNLOAD_DIR, file_name)
        if len(origins[file_name]) > 1:
            stem, ext = os.path.splitext(file_name)
            file_name = f"{stem}-{sha256(origin.encode()).hexdigest()[:16]}{ext}"
        s3_object_key = f"{s3_subfolder.rstrip('/')}/{file_name}" if s3_subfolder else file_name

        print(f"Processing asset: {url}")

        # Skip before downloading so already-synced assets cost nothing
        if skip_existing and uploader.file_exists(s3_object_key):
            print(f"Skipping {file_name} - already exists in S3")
            summary["already_in_s3"] += 1
            continue

        downloaded_file_path = download_file(url, output_path)

        if downloaded_file_path:
            upload_success = uploader.upload_file(
                downloaded_file_path,
                s3_object_key,
                is_subscriber_content,
                skip_if_exists=skip_existing,
            )
            summary["uploaded" if upload_success else "failed"] += 1
            if upload_success:
                summary["uploaded_files"].append(s3_object_key)
            os.remove(downloaded_file_path)  # Clean up local file after upload
        else:
            summary["failed"] += 1

    print(f"\nConfluence asset processing complete. Summary: {summary}")
    return summary


if __name__ == "__main__":
    main()
