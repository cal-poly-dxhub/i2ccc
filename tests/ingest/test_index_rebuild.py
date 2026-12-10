import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


def test_rebuild_completion_requires_a_full_ingestion_for_the_deployed_generation(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / 'ingest_utils'))
    import os_index_creator as creator

    index = 'previous-rebuild-' + 'a' * 32
    config = {'opensearch_index_name': index, 'deployed_search_index': index,
              'aws_region': 'us-east-1', 'step_function_arn': 'pipeline', 'ingest_run_table': 'runs'}
    execution = {'stateMachineArn': 'pipeline', 'status': 'SUCCEEDED', 'input': '{}'}
    run = {'search_index': 'previous', 'total': 2, 'completed': 2}
    session = SimpleNamespace(
        client=lambda _: SimpleNamespace(describe_execution=lambda **_: execution),
        resource=lambda _: SimpleNamespace(Table=lambda _: SimpleNamespace(get_item=lambda **_: {'Item': run})),
    )
    finished = []
    monkeypatch.setattr(creator.boto3, 'Session', lambda **_: session)
    monkeypatch.setattr(creator, 'load_config', lambda **_: config)
    monkeypatch.setattr(creator, 'search_client', lambda _: object())
    monkeypatch.setattr(creator, 'complete_rebuild', lambda _, target, previous: finished.append((target, previous)))
    monkeypatch.setattr(sys, 'argv', ['os_index_creator.py', '--complete-rebuild', 'previous', 'run-arn'])

    with pytest.raises(RuntimeError, match='every routed file'):
        creator.main()
    run.update(search_index=index, completed=1, failed=1)
    with pytest.raises(RuntimeError, match='every routed file'):
        creator.main()

    run.update(completed=2, failed=0)
    with pytest.raises(RuntimeError, match='source inventory'):
        creator.main()
    assert not finished

    run['source_coverage'] = json.dumps({
        'complete': True, 'expected': 2, 'covered': 1, 'failed': 0, 'excluded': {'restricted_drive': 1},
    })
    creator.main()
    assert finished == [(index, 'previous')]
