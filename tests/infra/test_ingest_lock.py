"""Template checks for the ingest lock wiring (rule, unlock lambda, acquire state)."""
import json
import os
import sys
from pathlib import Path

import aws_cdk
import pytest
from aws_cdk.assertions import Match, Template

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))  # so `import cdk.ingest` works under plain `pytest`


@pytest.fixture(scope="module")
def template():
    # from_asset paths in ingest.py are relative to the repo root
    old = os.getcwd()
    os.chdir(ROOT)
    try:
        from cdk.ingest import RagIngest

        # Skip docker bundling of the text lambda
        app = aws_cdk.App(context={"aws:cdk:bundling-stacks": []})
        stack = aws_cdk.Stack(
            app, "T", env=aws_cdk.Environment(account="123456789012", region="us-east-1")
        )
        RagIngest(
            stack,
            "RagIngest",
            opensearch_index_name="idx",
            opensearch_collection_name="coll",
            embeddings_model_id="amazon.titan-embed-text-v2:0",
            video_text_model_id="m",
            region="us-east-1",
            max_concurrency=2,
            step_function_timeout_hours=2,
            chunk_size="1000",
            overlap="100",
        )
        yield Template.from_stack(stack)
    finally:
        os.chdir(old)


def test_rule_uses_real_eventbridge_detail_type(template):
    template.has_resource_properties(
        "AWS::Events::Rule",
        {
            "EventPattern": Match.object_like(
                {
                    "source": ["aws.states"],
                    "detail-type": ["Step Functions Execution Status Change"],
                    "detail": Match.object_like(
                        {"status": ["SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"]}
                    ),
                }
            )
        },
    )


def test_unlock_handler_points_at_existing_file(template):
    fns = template.find_resources(
        "AWS::Lambda::Function",
        {"Properties": {"Environment": {"Variables": {"LOCK_KEY": "ingest-lock"}}}},
    )
    assert len(fns) == 1
    handler = next(iter(fns.values()))["Properties"]["Handler"]
    module, func = handler.rsplit(".", 1)
    src = ROOT / "src" / "cleanup" / f"{module}.py"
    assert src.exists(), f"Handler '{handler}' but {src} does not exist"
    assert f"def {func}(" in src.read_text()


def test_lock_table_key(template):
    template.has_resource_properties(
        "AWS::DynamoDB::Table",
        {"KeySchema": [{"AttributeName": "PK", "KeyType": "HASH"}]},
    )


def test_acquire_lock_is_conditional_and_first(template):
    sm = next(iter(template.find_resources("AWS::StepFunctions::StateMachine").values()))
    definition = json.dumps(sm["Properties"]["DefinitionString"])
    assert "attribute_not_exists(PK)" in definition
    assert "DynamoDB.ConditionalCheckFailedException" in definition
    assert "IngestAlreadyRunning" in definition
    assert '\\"StartAt\\":\\"acquire-lock\\"' in definition.replace("\\\\", "\\")


def test_distributed_ingestion_uses_the_manifest_and_reports_to_the_parent_run(template):
    sm = next(iter(template.find_resources("AWS::StepFunctions::StateMachine").values()))
    parts = sm["Properties"]["DefinitionString"]["Fn::Join"][1]
    states = json.loads(''.join(part if isinstance(part, str) else 'resource' for part in parts))["States"]
    fan_out = states["Map"]
    assert fan_out["ItemReader"]["Parameters"]["Key.$"] == "$.routing_result.Payload.manifest_key"
    assert fan_out["ItemProcessor"]["ProcessorConfig"] == {"Mode": "DISTRIBUTED", "ExecutionType": "STANDARD"}
    assert fan_out["ItemSelector"]["execution.$"] == "$$.Execution.Id"
    assert fan_out["ItemProcessor"]["States"]["CountCompleted"]["Parameters"]["Key"] == {
        "execution_arn": {"S.$": "$.execution"},
    }
    progress = states["SetTotalDocuments"]["Parameters"]
    assert "source_coverage = :coverage" in progress["UpdateExpression"]
    assert progress["ExpressionAttributeValues"][":coverage"] == {
        "S.$": "States.JsonToString($.routing_result.Payload.source_coverage)",
    }
    assert fan_out["ResultWriter"]["Parameters"]["Prefix"] == "results"
