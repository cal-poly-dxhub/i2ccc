"""OpenSearch Serverless helpers shared by the ingest processors.

Each processor's Dockerfile copies this file next to its own code, so
processors import it as a top-level module:
``from opensearch_utils import bulk_add_to_opensearch``.
"""

import logging
import os
import time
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
JOURNAL_ATTEMPTS = 3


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


def _bulk_outcomes(response, expected):
    actions = response.get("items", [])
    accepted, rejected = set(), {}
    if not isinstance(actions, list) or len(actions) > expected:
        return [], rejected
    for position, action in enumerate(actions):
        result = action.get("index") if isinstance(action, dict) else None
        if not isinstance(result, dict):
            continue
        status, ident = result.get("status"), result.get("_id")
        if status in (200, 201) and not result.get("error") and isinstance(ident, str) and ident:
            accepted.add(ident)
        elif len(actions) == expected and isinstance(status, int) and 400 <= status < 500 and status != 408:
            rejected[str(position)] = status
    return sorted(accepted), rejected


def _submit_journaled(client, journal, source_key, file_id, parent_file_id, batch):
    key = {"source_key": source_key, "write_id": uuid4().hex}
    intent = {**key, "file_id": file_id, "expected": len(batch), "prepared": True}
    if parent_file_id:
        intent["parent_file_id"] = parent_file_id
    tagged = [{**doc, "metadata": {**doc["metadata"], "scraper-index-write-id": key["write_id"]}} for doc in batch]
    body = _bulk_body(tagged)
    journal.put_item(Item=intent, ConditionExpression="attribute_not_exists(write_id)")
    journal.update_item(Key=key, ConditionExpression="attribute_exists(write_id)",
                        UpdateExpression="SET dispatched_at = :now REMOVE prepared",
                        ExpressionAttributeValues={":now": int(time.time())})
    accepted, rejected = _bulk_outcomes(client.bulk(body=body), len(batch))
    id_field = "accepted_ids" if len(accepted) + len(rejected) == len(batch) else "acknowledged_ids"
    journal.update_item(Key=key, ConditionExpression="attribute_exists(write_id)",
                        UpdateExpression=f"SET {id_field} = :ids, rejected_actions = :rejected",
                        ExpressionAttributeValues={":ids": accepted, ":rejected": rejected})
    return len(accepted), [batch[int(position)] for position, status in rejected.items() if status == 429]


def _index_journaled(client, journal, source_key, file_id, parent_file_id, documents):
    indexed = 0
    for start in range(0, len(documents), JOURNAL_BATCH_SIZE):
        batch = documents[start:start + JOURNAL_BATCH_SIZE]
        for attempt in range(JOURNAL_ATTEMPTS):
            accepted, batch = _submit_journaled(client, journal, source_key, file_id, parent_file_id, batch)
            indexed += accepted
            if not batch:
                break
            if attempt + 1 < JOURNAL_ATTEMPTS:
                time.sleep(0.25 * 2 ** attempt)
    return indexed == len(documents)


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
