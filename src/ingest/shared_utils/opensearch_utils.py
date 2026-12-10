"""OpenSearch Serverless helpers shared by the ingest processors.

Each processor's Dockerfile copies this file next to its own code, so
processors import it as a top-level module:
``from opensearch_utils import bulk_add_to_opensearch``.
"""

import json
import logging
import os
import time
from collections import Counter, defaultdict
from hashlib import sha256
from uuid import uuid4

import boto3
from boto3.dynamodb.conditions import Attr, Key
from opensearchpy import AWSV4SignerAuth, OpenSearch, RequestsHttpConnection

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

REGION = os.getenv("AWS_REGION")
OPENSEARCH_ENDPOINT = os.getenv("OPENSEARCH_ENDPOINT")
INDEX_NAME = os.getenv("INDEX_NAME")
JOURNAL_BATCH_SIZE = 128
JOURNAL_ATTEMPTS = 3
WRITE_TAG = "scraper-index-write-id"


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


def _fingerprint(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _passage_fingerprint(document):
    metadata = {**document["metadata"]}
    metadata.pop(WRITE_TAG, None)
    # Embeddings and generated media IDs can change when a processor reruns.
    if document["type"] in ("podcast", "video"):
        metadata.pop("doc_id", None)
    return _fingerprint((document["type"], document["passage"], metadata))


def _accepted_passages(client, journal, entry):
    rejected = entry.get("rejected_actions", {})
    expected = int(entry["expected"]) - len(rejected)
    accepted = entry.get("accepted_ids")
    fingerprints = entry.get("passage_fingerprints")
    if fingerprints is not None:
        fingerprints = [value for pos, value in enumerate(fingerprints) if str(pos) not in rejected]
        if accepted is not None and len(accepted) == expected == len(fingerprints):
            return fingerprints
    if accepted == [] and expected == 0:
        return []

    write_id = entry["write_id"]
    field = f"metadata.{WRITE_TAG}"
    query = {"ids": {"values": accepted}} if accepted is not None else {
        "bool": {"should": [{"term": {name: write_id}} for name in (field, field + ".keyword")],
                 "minimum_should_match": 1},
    }
    response = client.search(index=INDEX_NAME, body={
        "query": query, "size": expected + 1, "_source": ["passage", "type", "metadata"],
    })
    hits = response["hits"]["hits"]
    ids = {hit["_id"] for hit in hits}
    known_ids = accepted if accepted is not None else entry.get("acknowledged_ids", [])
    if (response.get("timed_out") or response.get("terminated_early")
            or response.get("_shards", {}).get("failed", 0)
            or expected <= 0 or len(hits) != expected or len(ids) != expected
            or not set(known_ids).issubset(ids)
            or any(hit["_source"]["metadata"].get(WRITE_TAG) != write_id for hit in hits)):
        raise RuntimeError(f"Index write {write_id} could not be verified for retry")

    observed = [_passage_fingerprint(hit["_source"]) for hit in hits]
    if fingerprints is not None and Counter(observed) != Counter(fingerprints):
        raise RuntimeError(f"Index write {write_id} returned different passages than it submitted")
    if accepted is None:
        journal.update_item(
            Key={"source_key": entry["source_key"], "write_id": write_id},
            ConditionExpression=Attr("write_id").exists() & Attr("accepted_ids").not_exists(),
            UpdateExpression="SET accepted_ids = :ids",
            ExpressionAttributeValues={":ids": sorted(ids)},
        )
    return observed


def _publication_progress(client, journal, publication, prefix, passage_count):
    accepted, sequence, prepared_fingerprint = Counter(), 0, None
    has_legacy_writes = changed_input = False
    fingerprint = publication["publication_fingerprint"]
    pages = journal.meta.client.get_paginator("query").paginate(
        TableName=journal.name, ConsistentRead=True,
        KeyConditionExpression=Key("source_key").eq(publication["source_key"]),
        FilterExpression=Attr("file_id").eq(publication["file_id"]),
    )
    for page in pages:
        for entry in page["Items"]:
            if entry.get("parent_file_id") != publication.get("parent_file_id"):
                continue
            if entry.get("observed") or entry.get("delete_acknowledged"):
                raise RuntimeError("The publication has index writes pending retirement")
            previous = entry.get("publication_fingerprint")
            different_input = previous is not None and previous != fingerprint
            changed_input |= different_input
            undispatched = entry.get("prepared") and "dispatched_at" not in entry
            if entry["write_id"].startswith(prefix):
                if prepared_fingerprint is not None or entry["write_id"] != f"{prefix}{sequence:016x}":
                    raise RuntimeError("The publication index journal has a missing attempt")
                if undispatched:
                    prepared_fingerprint = entry["publication_fingerprint"]
                else:
                    sequence += 1
            if undispatched:
                continue
            expected = int(entry["expected"])
            if previous is None and expected > passage_count:
                raise RuntimeError(f"The publication retry has fewer passages than index write {entry['write_id']}")
            if (expected > 0 and entry.get("accepted_ids") == [] and not entry.get("acknowledged_ids")
                    and len(entry.get("rejected_actions", {})) == expected):
                continue
            if different_input:
                raise RuntimeError("The publication retry produced a different set of passages")
            batch_passages = _accepted_passages(client, journal, entry)
            has_legacy_writes |= previous is None and bool(batch_passages)
            accepted.update(batch_passages)
    if changed_input and has_legacy_writes:
        raise RuntimeError("The publication retry produced a different set of passages after a legacy write")
    return accepted, sequence, prepared_fingerprint


def _submit_journaled(client, journal, publication, write_id, batch, *, prepared_fingerprint):
    key = {"source_key": publication["source_key"], "write_id": write_id}
    fingerprint = publication["publication_fingerprint"]
    if prepared_fingerprint is None:
        journal.put_item(Item={**publication, "write_id": write_id, "prepared": True},
                         ConditionExpression=Attr("write_id").not_exists())
        prepared_fingerprint = fingerprint
    token = uuid4().hex
    journal.update_item(
        Key=key,
        ConditionExpression=(
            (Attr("prepared").eq(True) & Attr("dispatched_at").not_exists()
             & Attr("publication_fingerprint").eq(prepared_fingerprint))
            | Attr("dispatch_token").eq(token)
        ),
        UpdateExpression=(
            "SET dispatched_at = :now, dispatch_token = :token, #expected = :expected, "
            "publication_fingerprint = :fingerprint, passage_fingerprints = :passages REMOVE prepared"
        ),
        ExpressionAttributeNames={"#expected": "expected"},
        ExpressionAttributeValues={":now": int(time.time()), ":token": token, ":expected": len(batch),
                                   ":fingerprint": fingerprint, ":passages": [value for value, _ in batch]},
    )
    tagged = [{**doc, "metadata": {**doc["metadata"], WRITE_TAG: write_id}} for _, doc in batch]
    accepted, rejected = _bulk_outcomes(client.bulk(body=_bulk_body(tagged)), len(batch))
    id_field = "accepted_ids" if len(accepted) + len(rejected) == len(batch) else "acknowledged_ids"
    journal.update_item(Key=key, ConditionExpression=Attr("dispatch_token").eq(token),
                        UpdateExpression=f"SET {id_field} = :ids, rejected_actions = :rejected",
                        ExpressionAttributeValues={":ids": accepted, ":rejected": rejected})
    return len(accepted), rejected


def _index_journaled(client, journal, source_key, file_id, parent_file_id, documents):
    publication = {"source_key": source_key, "file_id": file_id}
    if parent_file_id:
        publication["parent_file_id"] = parent_file_id
    # Competing invocations share the next attempt ID and only one may dispatch it.
    prefix = _fingerprint(publication)
    passages = [(_passage_fingerprint(document), document) for document in documents]
    publication["publication_fingerprint"] = _fingerprint(sorted(value for value, _ in passages))
    accepted, sequence, prepared_fingerprint = _publication_progress(
        client, journal, publication, prefix, len(passages),
    )
    pending = []
    for fingerprint, document in passages:
        if accepted[fingerprint]:
            accepted[fingerprint] -= 1
        else:
            pending.append((fingerprint, document))
    if any(accepted.values()) or (prepared_fingerprint is not None and not pending):
        raise RuntimeError("The publication retry produced different passages than its previous writes")

    indexed = 0
    for start in range(0, len(pending), JOURNAL_BATCH_SIZE):
        batch = pending[start:start + JOURNAL_BATCH_SIZE]
        for attempt in range(JOURNAL_ATTEMPTS):
            count, rejected = _submit_journaled(
                client, journal, publication, f"{prefix}{sequence:016x}", batch,
                prepared_fingerprint=prepared_fingerprint,
            )
            indexed += count
            sequence += 1
            prepared_fingerprint = None
            batch = [batch[int(position)] for position, status in rejected.items() if status == 429]
            if not batch:
                break
            if attempt + 1 < JOURNAL_ATTEMPTS:
                time.sleep(0.25 * 2 ** attempt)
    return indexed == len(pending)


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
