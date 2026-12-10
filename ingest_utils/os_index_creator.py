"""Create the configured vector index or prepare a fresh generation for rebuild."""
import argparse
import json
import re
from uuid import uuid4

import boto3
from opensearchpy import AWSV4SignerAuth, OpenSearch, RequestsHttpConnection

from confluence_processor.stack_config import load_config

REBUILD_SUFFIX = re.compile(r"-rebuild-[0-9a-f]{32}$")
LITERAL_INDEX = re.compile(r"[a-z0-9][a-z0-9._-]{0,254}")
GENERATION_FIELD = "i2cc_index_generation"
PREVIOUS_FIELD = "i2cc_previous_index"
COMPLETED_FIELD = "i2cc_index_rebuild_completed"
SOURCE_EXCLUSIONS = {"restricted_drive", "retired", "unsupported_format"}


def search_client(config):
    credentials = boto3.Session().get_credentials()
    auth = AWSV4SignerAuth(credentials, config["aws_region"], "aoss")
    return OpenSearch(
        hosts=[{"host": config["opensearch_endpoint"], "port": 443}],
        http_auth=auth,
        use_ssl=True,
        verify_certs=True,
        timeout=300,
        connection_class=RequestsHttpConnection,
    )


INDEX_DEFINITION = {
    "settings": {
        "index": {
            "knn": True
        }
    },
    "mappings": {
        "properties": {
            "passage": {
                "type": "text",
                "fields": {"keyword": {"type": "keyword"}},
            },
            "embedding": {
                "type": "knn_vector",
                "dimension": 1024,
                "method": {
                    "engine": "nmslib",
                    "space_type": "cosinesimil",
                    "name": "hnsw",
                    "parameters": {},
                },
            },
            "source_url": {
                "type": "text",
                "fields": {"keyword": {"type": "keyword"}},
            },
        }
    }
}


def verify_generation(search, index, *, completed=False):
    response = search.indices.get_mapping(index=index)
    metadata = response.get(index, {}).get("mappings", {}).get("_meta", {})
    if metadata.get(GENERATION_FIELD) != index:
        raise RuntimeError(f"Index {index} was not prepared as a fresh rebuild generation")
    if completed and metadata.get(COMPLETED_FIELD) != index:
        raise RuntimeError(f"Complete the rebuild of {index} before starting another")
    return metadata


def prepare_rebuild(search, current_index):
    if not LITERAL_INDEX.fullmatch(current_index):
        raise ValueError("A rebuild requires a literal previous index name")
    if REBUILD_SUFFIX.search(current_index):
        verify_generation(search, current_index, completed=True)
    base = REBUILD_SUFFIX.sub("", current_index)[:200]
    index = f"{base}-rebuild-{uuid4().hex}"
    definition = {**INDEX_DEFINITION, "mappings": {
        **INDEX_DEFINITION["mappings"], "_meta": {GENERATION_FIELD: index, PREVIOUS_FIELD: current_index},
    }}
    search.indices.create(index=index, body=definition)
    verify_generation(search, index)
    return index


def complete_rebuild(search, index, previous_index):
    if not REBUILD_SUFFIX.search(index):
        raise ValueError("The deployed index must be the prepared rebuild generation")
    metadata = verify_generation(search, index)
    if (previous_index != metadata.get(PREVIOUS_FIELD) or previous_index == index
            or not LITERAL_INDEX.fullmatch(previous_index)):
        raise ValueError("The previous index must match the exact name recorded at preparation")
    if search.indices.exists(index=previous_index):
        search.indices.delete(index=previous_index)
    if search.indices.exists(index=previous_index):
        raise RuntimeError(f"The previous index {previous_index} still exists. Retry completion after it is removed.")
    search.indices.put_mapping(index=index, body={"_meta": {**metadata, COMPLETED_FIELD: index}})
    verify_generation(search, index, completed=True)


def verify_ingestion(config, execution_arn):
    session = boto3.Session(region_name=config["aws_region"])
    execution = session.client("stepfunctions").describe_execution(executionArn=execution_arn)
    if (execution["stateMachineArn"] != config["step_function_arn"] or execution["status"] != "SUCCEEDED"
            or json.loads(execution.get("input", "null")) != {}):
        raise RuntimeError("Completion requires a successful full ingestion from the deployed stack")
    table = session.resource("dynamodb").Table(config["ingest_run_table"])
    run = table.get_item(Key={"execution_arn": execution_arn}, ConsistentRead=True).get("Item")
    if run is None:
        raise RuntimeError(f"No ingestion run record for {execution_arn} in {config['ingest_run_table']}")
    if run.get("search_index") != config["deployed_search_index"]:
        raise RuntimeError(f"Ingestion recorded search_index={run.get('search_index')!r}, "
                           f"expected deployed index {config['deployed_search_index']!r}")
    if "total" not in run:
        raise RuntimeError(f"Ingestion run {execution_arn} has no routed-file total")
    completed, failed = run.get("completed", 0), run.get("failed", 0)
    if completed != run["total"] or failed != 0:
        raise RuntimeError(f"Ingestion did not complete every routed file: "
                           f"total={run['total']}, completed={completed}, failed={failed}")
    if not full_source_coverage(run.get("source_coverage")):
        raise RuntimeError("Ingestion did not cover the complete source inventory for the rebuild generation")


def full_source_coverage(raw):
    try:
        coverage = json.loads(raw)
    except (ValueError, TypeError):
        return False
    if not isinstance(coverage, dict) or coverage.get("complete") is not True:
        return False
    expected, covered, failed = (coverage.get(field) for field in ("expected", "covered", "failed"))
    excluded = coverage.get("excluded")
    if not isinstance(excluded, dict) or not SOURCE_EXCLUSIONS.issuperset(excluded):
        return False
    return (all(type(count) is int and count >= 0 for count in (expected, covered, failed, *excluded.values()))
            and failed == 0 and expected == covered + sum(excluded.values()))


def check_create_index(search, index):
    if REBUILD_SUFFIX.search(index):
        verify_generation(search, index)
    elif not search.indices.exists(index=index):
        search.indices.create(index=index, body=INDEX_DEFINITION)
    print(f"Index {index} is ready.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    rebuild = parser.add_mutually_exclusive_group()
    rebuild.add_argument("--prepare-rebuild", action="store_true",
                         help="Create and print a fresh index name for the rebuild rollout")
    rebuild.add_argument("--complete-rebuild", nargs=2, metavar=("PREVIOUS_INDEX", "INGESTION_EXECUTION_ARN"),
                         help="Retire the previous index after verifying the deployed rebuild ingestion")
    rebuild.add_argument("--check-rebuild-run", metavar="INGESTION_EXECUTION_ARN",
                         help="Check the ingestion run against the deployed index without changing either index")
    args = parser.parse_args()
    if args.check_rebuild_run:
        config = load_config(needs=("deployed_search_index", "step_function_arn", "ingest_run_table"))
        verify_ingestion(config, args.check_rebuild_run)
        print(f"Ingestion verified for deployed index {config['deployed_search_index']}.")
        return
    migrating = args.prepare_rebuild or args.complete_rebuild is not None
    needs = ("opensearch_endpoint", "deployed_search_index") if migrating else ("opensearch_endpoint",)
    if args.complete_rebuild is not None:
        needs += ("step_function_arn", "ingest_run_table")
    config = load_config(needs=needs)
    search = search_client(config)
    index = config["opensearch_index_name"]
    if migrating and config["deployed_search_index"] != index:
        parser.error("config.yaml must name the index used by the deployed stack")
    if args.prepare_rebuild:
        print(prepare_rebuild(search, index))
    elif args.complete_rebuild is not None:
        previous_index, execution_arn = args.complete_rebuild
        verify_ingestion(config, execution_arn)
        complete_rebuild(search, index, previous_index)
        print(f"Index rebuild completed for {index}.")
    else:
        check_create_index(search, index)


if __name__ == "__main__":
    main()
