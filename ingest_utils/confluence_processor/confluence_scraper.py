from urllib.parse import urljoin

import requests  # type:ignore
from bs4 import BeautifulSoup  # type: ignore

from url_processor.source_url import file_extension, match_source


class ConfluenceScraper:
    def __init__(self, base_url: str, api_token: str | None = None):
        self.base_url = base_url
        # Use browser user-agent to bypass bot protection
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
        }
        if api_token:
            self.headers["Authorization"] = f"Bearer {api_token}"

    def scrape_assets(self) -> list[dict]:
        """
        Scrapes the Confluence page for assets, applying the MP4 file rule
        Returns a list of dictionaries, each containing asset info
        """
        try:
            response = requests.get(self.base_url, headers=self.headers)
            response.raise_for_status()  # Raise an HTTPError for bad responses (4xx or 5xx)
        except requests.exceptions.RequestException as e:
            print(f"Error fetching page {self.base_url}: {e}")
            return []

        soup = BeautifulSoup(response.content, "html.parser")
        assets_data = []

        # Find the table containing the calendar data

        tables = soup.find_all("table")
        target_table = None
        for table in tables:
            if table.find("th", string="Assets") or table.find(
                "th", string="Meeting Assets"
            ):
                target_table = table
                break

        if not target_table:
            print("Could not find the target table on the page.")
            return []

        for row in target_table.find("tbody").find_all("tr"):
            cols = row.find_all("td")
            if len(cols) < 5:
                continue

            cell = cols[4]
            subscribers = "(subscribers)" in cell.get_text(strip=True).lower()
            block = []
            has_mp4 = False
            for tag in cell.select("a[href]") + cell.select("img[src]"):
                url = urljoin(self.base_url, tag["href" if tag.name == "a" else "src"])
                source = match_source(url)
                if not url or (not source and url.endswith("/")) or "download/thumbnails" in url:
                    continue
                ext = file_extension(url)
                if tag.name == "a" and ext == "mp4" and source and source.kind == "file":
                    has_mp4 = True
                block.append({
                    "url": source.url if source else url,
                    "file_type": ext,
                    "is_subscriber_content": subscribers,
                    "source": source,
                })

            # A linked recording supersedes captions and audio in the same cell.
            assets_data.extend(
                asset for asset in block if not has_mp4 or asset["file_type"] not in ("vtt", "m4a")
            )

        return assets_data
