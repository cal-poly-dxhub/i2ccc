"""OpenSearch Serverless helpers shared by the ingest processors.

Each processor's Dockerfile copies this file next to its own code, so
processors import it as a top-level module:
``from opensearch_utils import bulk_add_to_opensearch``.
"""

import logging
import os

import boto3
from opensearchpy import AWSV4SignerAuth, OpenSearch, RequestsHttpConnection

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

REGION = os.getenv("AWS_REGION")
OPENSEARCH_ENDPOINT = os.getenv("OPENSEARCH_ENDPOINT")
INDEX_NAME = os.getenv("INDEX_NAME")


def initialize_opensearch():
    service = "aoss"
    credentials = boto3.Session().get_credentials()
    auth = AWSV4SignerAuth(credentials, REGION, service)
    return OpenSearch(
        hosts=[{"host": OPENSEARCH_ENDPOINT, "port": 443}],
        http_auth=auth,
        use_ssl=True,
        verify_certs=True,
        connection_class=RequestsHttpConnection,
        timeout=30,
    )


def create_document(
    passage: str, embedding: list[float], type: str, metadata: dict[str, str]
) -> dict:
    """Creates a document object with the specified fields."""
    return {
        "passage": passage,
        "embedding": embedding,
        "type": type,
        "metadata": metadata,
    }


def bulk_add_to_opensearch(documents: list[dict]) -> bool:
    """Bulk add documents to OpenSearch.

    Returns True on success. Returns False if documents is empty, if
    OpenSearch reports item errors, or if the request raises.
    """
    if not documents:
        logger.warning("No documents provided for bulk upload.")
        return False

    try:
        client = initialize_opensearch()
        # opensearch-py serializes the action/document list to NDJSON.
        bulk_operations = []
        for doc in documents:
            bulk_operations.extend([{"index": {"_index": INDEX_NAME}}, doc])

        logger.info(f"Executing bulk upload with {len(documents)} documents...")
        response = client.bulk(body=bulk_operations)

        if response.get("errors", False):
            logger.error(f"Errors occurred during bulk upload: {response}")
            return False

        logger.info(
            f"Bulk upload completed: took {response.get('took', 'N/A')}ms "
            f"with {len(response.get('items', []))} items"
        )
        return True
    except Exception:
        logger.exception("An error occurred during bulk upload")
        return False
