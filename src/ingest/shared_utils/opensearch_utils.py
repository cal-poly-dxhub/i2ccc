"""OpenSearch Serverless helpers shared by the ingest processors.

Each processor's Dockerfile copies this file next to its own code, so
processors import it as a top-level module:
``from opensearch_utils import bulk_add_to_opensearch``.
"""

import logging
import os
from collections import defaultdict
from uuid import uuid4

import boto3
from opensearchpy import AWSV4SignerAuth, OpenSearch, RequestsHttpConnection

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

REGION = os.getenv("AWS_REGION")
OPENSEARCH_ENDPOINT = os.getenv("OPENSEARCH_ENDPOINT")
INDEX_NAME = os.getenv("INDEX_NAME")
JOURNAL_BATCH_SIZE = 128


def initialize_opensearch(*, max_retries=3):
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
        max_retries=max_retries,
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


def _bulk_body(documents):
    body = []
    for document in documents:
        body.extend([{"index": {"_index": INDEX_NAME}}, document])
    return body


def _acknowledged_ids(response, expected):
    actions = response.get("items", [])
    if len(actions) != expected:
        return None
    accepted = []
    for item in actions:
        result = item.get("index", {})
        status = result.get("status", 0)
        if status in (200, 201) and not result.get("error") and result.get("_id"):
            accepted.append(result["_id"])
        elif not (400 <= status < 500 and status not in (408, 429) and result.get("error")):
            return None
    return accepted if len(accepted) == len(set(accepted)) else None


def _index_journaled(client, journal, source_key, file_id, parent_file_id, documents):
    accepted_all = True
    for start in range(0, len(documents), JOURNAL_BATCH_SIZE):
        batch = documents[start:start + JOURNAL_BATCH_SIZE]
        key = {"source_key": source_key, "write_id": uuid4().hex}
        intent = {**key, "file_id": file_id, "expected": len(batch)}
        if parent_file_id:
            intent["parent_file_id"] = parent_file_id
        journal.put_item(Item=intent)
        tagged = [{**doc, "metadata": {**doc["metadata"], "scraper-index-write-id": key["write_id"]}}
                  for doc in batch]
        response = client.bulk(body=_bulk_body(tagged))
        accepted = _acknowledged_ids(response, len(batch))
        if accepted is not None:
            journal.update_item(Key=key, UpdateExpression="SET accepted_ids = :ids",
                                ExpressionAttributeValues={":ids": accepted})
        accepted_all = accepted_all and accepted is not None and len(accepted) == len(batch)
    return accepted_all


def bulk_add_to_opensearch(documents: list[dict]) -> bool:
    if not documents:
        return False
    try:
        table_name = os.getenv("INDEX_WRITES_TABLE")
        journaled, other = defaultdict(list), []
        for document in documents:
            meta = document.get("metadata", {})
            if table_name and (source_key := meta.get("scraper-key")):
                journaled[source_key, meta["scraper-file-id"], meta.get("scraper-parent-file-id")].append(document)
            else:
                other.append(document)

        succeeded = True
        if other:
            client = initialize_opensearch()
            succeeded = not client.bulk(body=_bulk_body(other)).get("errors", False)
        if journaled:
            # Automatic retries of an ID-less bulk request can index additional documents.
            client = initialize_opensearch(max_retries=0)
            journal = boto3.resource("dynamodb").Table(table_name)
            for (source_key, file_id, parent_file_id), batch in journaled.items():
                succeeded &= _index_journaled(client, journal, source_key, file_id, parent_file_id, batch)
        if not succeeded:
            logger.error("Some indexing actions did not succeed")
        return succeeded
    except Exception:
        logger.exception("An error occurred during bulk upload")
        return False
