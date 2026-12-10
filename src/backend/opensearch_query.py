import hashlib
import json
import logging
import os
import re
import uuid
from functools import cache

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from opensearchpy import OpenSearch, RequestsHttpConnection
from requests_aws4auth import AWS4Auth
from search_utils import hybrid_search

logger = logging.getLogger(__name__)
DRIVE_KEY = re.compile(r"google_drive/[A-Za-z0-9_-]{1,128}")


def filter_drive_publications(*results):
    bucket = os.getenv("SCRAPER_METADATA_BUCKET")
    prefix = (os.getenv("SCRAPER_PREFIX") or "i2cc-scraper").rstrip("/") + "/"
    s3 = None

    @cache
    def current_file_ids(key):
        nonlocal s3
        if not bucket or not DRIVE_KEY.fullmatch(key):
            return set()
        try:
            if s3 is None:
                s3 = boto3.client("s3")
            with s3.get_object(Bucket=bucket, Key=f"{prefix}{key}.metadata.json")["Body"] as body:
                record = json.load(body)
        except (BotoCoreError, ClientError, ValueError):
            logger.warning("Could not verify the current Drive publication for %s", key)
            return set()
        if (isinstance(record, dict) and record.get("key") == key and not record.get("deleted")
                and record.get("drive_visibility") == "public" and isinstance(record.get("files"), list)):
            return {hashlib.sha1((prefix + name).encode()).hexdigest()[:20] for name in record["files"]
                    if isinstance(name, str) and name.startswith(key + "/")}
        return set()

    def visible(hit):
        metadata = hit["_source"].get("metadata", {})
        legacy = metadata.get("url")
        if not metadata.get("scraper-key") and isinstance(legacy, dict):
            metadata = legacy
        key = metadata.get("scraper-key", "")
        if not key.startswith("google_drive/"):
            return True
        return metadata.get("scraper-visibility") == "public" and bool(current_file_ids(key).intersection((
            metadata.get("scraper-file-id"), metadata.get("scraper-parent-file-id"),
        )))

    for result in results:
        result["hits"]["hits"] = [hit for hit in result["hits"]["hits"] if visible(hit)]


def initialize_opensearch():
    region = os.getenv("AWS_REGION")
    service = "aoss"
    host = os.getenv("OPENSEARCH_ENDPOINT")

    credentials = boto3.Session().get_credentials()
    awsauth = AWS4Auth(
        credentials.access_key,
        credentials.secret_key,
        region,
        service,
        session_token=credentials.token,
    )

    client = OpenSearch(
        hosts=[{"host": host, "port": 443}],
        http_auth=awsauth,
        use_ssl=True,
        verify_certs=True,
        connection_class=RequestsHttpConnection,
        # AOSS intermittently returns 500s on valid queries; retry through them
        max_retries=3,
        retry_on_status=(500, 502, 503, 504),
        retry_on_timeout=True,
    )

    return client


def select_top_documents(hybrid_results: dict, max_docs: int = 5) -> list:
    """Selects top documents from hybrid search results based on relevance scores.

    This function processes search results and returns the most relevant documents.
    It either returns up to max_docs documents or cuts off at the point of maximum
    score difference between consecutive documents, whichever yields fewer results.

    Args:
        hybrid_results: A dictionary containing search results with the following structure:
        max_docs: Maximum number of documents to return. Defaults to 5.

    Returns:
        A list of document dictionaries, sorted by relevance score in descending order.
        Each document retains its original structure from the input results.

    Example:
        >>> results = {"hits": {"hits": [{"_score": 0.9}, {"_score": 0.8}, {"_score": 0.3}]}}
        >>> selected = select_top_documents(results, max_docs=2)
        >>> len(selected)
        2
    """
    documents = hybrid_results["hits"]["hits"]
    sorted_docs = sorted(documents, key=lambda x: x["_score"], reverse=True)

    if len(sorted_docs) <= max_docs:
        return sorted_docs

    selected_docs = sorted_docs[:max_docs]
    scores = [doc["_score"] for doc in selected_docs]

    score_diffs = [scores[i] - scores[i + 1] for i in range(len(scores) - 1)]
    if score_diffs:
        # Selects at least four documents
        max_drop_index = max(score_diffs.index(max(score_diffs)), 4)
        return sorted_docs[: max_drop_index + 1]
    else:
        return selected_docs


def get_documents(prompt, embedding, size=None):
    if size is None:
        size = int(os.getenv("DOCS_RETRIEVED", "20"))

    osClient = initialize_opensearch()

    lexical_query = {
        "query": {"match": {"passage": prompt}},
        "size": size,
        "_source": {"exclude": ["embedding"]},
    }

    semantic_query = {
        "query": {"knn": {"embedding": {"vector": embedding, "k": size}}},
        "size": size,
        "_source": {"exclude": ["embedding"]},
    }

    lexical_results = osClient.search(
        index=os.getenv("OPENSEARCH_INDEX"), body=lexical_query
    )
    semantic_results = osClient.search(
        index=os.getenv("OPENSEARCH_INDEX"), body=semantic_query
    )

    filter_drive_publications(lexical_results, semantic_results)
    hybrid_results = hybrid_search(
        20,
        lexical_results,
        semantic_results,
        interpolation_weight=0.5,
        normalizer="minmax",
        use_rrf=False,
    )

    max_docs_after_falloff = int(os.getenv("DOCS_AFTER_FALLOFF", "20"))
    selected_docs = select_top_documents(hybrid_results, max_docs_after_falloff)

    return selected_docs


def generate_short_uuid():
    return uuid.uuid4().hex[:8]
