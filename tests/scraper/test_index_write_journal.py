import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest

from i2cc_scraper.aws.invalidate import IngestInvalidator

SOURCE_KEY = 'files/paper'
FILE_ID = 'publication-id'
URI = f's3://input/i2cc-scraper/{SOURCE_KEY}/generation/Paper.pdf'
WRITE_FIELD = 'metadata.scraper-index-write-id'


class Search:
    def __init__(self, lose_response):
        self.lose_response = lose_response
        self.documents = {}
        self.visible = False

    def bulk(self, *, body):
        if 'index' in body[0]:
            ident = f'passage-{len(self.documents)}'
            self.documents[ident] = body[1]['metadata']
            if self.lose_response:
                raise ConnectionError('Indexing response was lost')
            return {'errors': False, 'items': [{'index': {'status': 201, '_id': ident}}]}
        for action in body:
            self.documents.pop(action['delete']['_id'], None)
        return {'items': [{'delete': {'status': 200, '_id': action['delete']['_id']}} for action in body]}

    def field_caps(self, **kwargs):
        return {'fields': {WRITE_FIELD: {'keyword': {'searchable': True}}}}

    def search(self, *, body, **kwargs):
        matches = []
        if self.visible:
            query = body['query']
            for ident, metadata in self.documents.items():
                if ident in query.get('ids', {}).get('values', ()) or (
                    query.get('term', {}).get(WRITE_FIELD) == metadata.get('scraper-index-write-id')
                    and 'scraper-index-write-id' in metadata
                ):
                    matches.append({'_id': ident})
        return {'hits': {'hits': matches}}


@pytest.fixture
def journal_writer(aws_backend, monkeypatch):
    ddb = aws_backend.dynamodb
    ddb.create_table(
        TableName='index-writes', BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'source_key', 'KeyType': 'HASH'}, {'AttributeName': 'write_id', 'KeyType': 'RANGE'}],
        AttributeDefinitions=[{'AttributeName': key, 'AttributeType': 'S'} for key in ('source_key', 'write_id')],
    )
    monkeypatch.setenv('INDEX_WRITES_TABLE', 'index-writes')
    monkeypatch.setenv('SCRAPER_PREFIX', 'i2cc-scraper/')
    module_path = Path(__file__).resolve().parents[2] / 'src/ingest/shared_utils/opensearch_utils.py'
    spec = importlib.util.spec_from_file_location('index_writer_under_test', module_path)
    writer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(writer)
    return writer


@pytest.mark.parametrize(('lose_response', 'split_part'), [(False, False), (True, False), (False, True)])
def test_retirement_waits_for_identity_of_every_submitted_write(aws_backend, monkeypatch, journal_writer,
                                                              lose_response, split_part):
    writer = journal_writer
    search = Search(lose_response)
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    metadata = {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID}
    if split_part:
        metadata.update({'scraper-file-id': 'split-part-id', 'scraper-parent-file-id': FILE_ID})
    document = writer.create_document('Paper', [0.1], 'pdf', metadata)
    assert writer.bulk_add_to_opensearch([document]) is (not lose_response)
    invalidator = IngestInvalidator(opensearch=search, index='papers', dynamodb=aws_backend.dynamodb)

    with pytest.raises(RuntimeError, match='pending'):
        invalidator.invalidate(URI, FILE_ID)
    assert len(search.documents) == 1

    search.visible = True
    invalidator.invalidate(URI, FILE_ID)
    invalidator.invalidate(URI, FILE_ID)
    assert not search.documents
    assert aws_backend.dynamodb.scan(TableName='index-writes')['Items'] == []


@pytest.mark.parametrize('permanent_throttle', [False, True])
def test_partial_bulk_response_retries_only_rejections_and_can_be_retired(
    aws_backend, monkeypatch, journal_writer, permanent_throttle,
):
    class ThrottledSearch(Search):
        def bulk(self, *, body):
            if 'index' not in body[0]:
                return super().bulk(body=body)
            items = []
            for document in body[1::2]:
                if document['passage'] == 'throttled' and (len(body) == 4 or permanent_throttle):
                    result = {'status': 429, 'error': {'type': 'rejected_execution_exception'}}
                else:
                    ident = f'passage-{len(self.documents)}'
                    self.documents[ident] = document['metadata']
                    result = {'status': 201, '_id': ident}
                items.append({'index': result})
            return {'errors': any('error' in action['index'] for action in items), 'items': items}

    search = ThrottledSearch(False)
    writer = journal_writer
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    metadata = {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID}
    documents = [writer.create_document(text, [0.1], 'pdf', metadata) for text in ('accepted', 'throttled')]
    assert writer.bulk_add_to_opensearch(documents) is (not permanent_throttle)
    assert len(search.documents) == (1 if permanent_throttle else 2)

    search.visible = True
    invalidator = IngestInvalidator(opensearch=search, index='papers', dynamodb=aws_backend.dynamodb)
    invalidator.invalidate(URI, FILE_ID)
    assert not search.documents
    assert aws_backend.dynamodb.scan(TableName='index-writes')['Items'] == []


def test_intent_interrupted_before_dispatch_can_be_retired(aws_backend, monkeypatch, journal_writer):
    writer = journal_writer
    journal = writer.boto3.resource('dynamodb').Table('index-writes')
    put = journal.put_item

    def interrupt_after_put(**kwargs):
        put(**kwargs)
        raise ConnectionError('Intent response lost before dispatch')

    monkeypatch.setattr(journal, 'put_item', interrupt_after_put)
    monkeypatch.setattr(writer, 'boto3', SimpleNamespace(resource=lambda _: SimpleNamespace(Table=lambda _: journal)))
    search = Search(False)
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    document = writer.create_document('Paper', [0.1], 'pdf', {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID})
    assert not writer.bulk_add_to_opensearch([document])
    assert not search.documents

    invalidator = IngestInvalidator(opensearch=search, index='papers', dynamodb=aws_backend.dynamodb)
    invalidator.invalidate(URI, FILE_ID)
    assert aws_backend.dynamodb.scan(TableName='index-writes')['Items'] == []


def test_an_ambiguous_partial_response_keeps_evidence_until_the_full_batch_is_observed(
    aws_backend, monkeypatch, journal_writer,
):
    class IncompleteSearch(Search):
        def bulk(self, *, body):
            response = super().bulk(body=body)
            if 'index' in body[0]:
                response['errors'] = True
                response['items'].append({'index': {'status': 408, 'error': {'type': 'timeout_exception'}}})
            return response

    writer = journal_writer
    search = IncompleteSearch(False)
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    metadata = {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID}
    documents = [writer.create_document(text, [0.1], 'pdf', metadata) for text in ('confirmed', 'uncertain')]
    assert not writer.bulk_add_to_opensearch(documents)
    ddb = aws_backend.dynamodb
    entry, = ddb.scan(TableName='index-writes')['Items']
    ddb.update_item(TableName='index-writes', Key={field: entry[field] for field in ('source_key', 'write_id')},
                    UpdateExpression='SET dispatched_at = :before', ExpressionAttributeValues={':before': {'N': '1'}})
    search.visible = True
    invalidator = IngestInvalidator(opensearch=search, index='papers', dynamodb=ddb)

    with pytest.raises(RuntimeError, match='needs repair'):
        invalidator.invalidate(URI, FILE_ID)
    assert search.documents.keys() == {'passage-0'}
    retained, = ddb.scan(TableName='index-writes')['Items']
    assert retained['acknowledged_ids'] == {'L': [{'S': 'passage-0'}]}

    search.documents['late-passage'] = {**metadata, 'scraper-index-write-id': entry['write_id']['S']}
    invalidator.invalidate(URI, FILE_ID)
    assert not search.documents
    assert ddb.scan(TableName='index-writes')['Items'] == []


def test_reconciliation_clears_multiple_retired_identities_and_preserves_live_writes(
    aws_backend, monkeypatch, journal_writer,
):
    from i2cc_scraper.aws.invalidate import Reconciliation

    writer = journal_writer
    search = Search(False)
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    metadata = {'scraper-key': SOURCE_KEY}
    publications = [
        {**metadata, 'scraper-file-id': FILE_ID},
        {**metadata, 'scraper-file-id': 'split-part-id', 'scraper-parent-file-id': 'retired-video'},
        {**metadata, 'scraper-file-id': 'live-file'},
    ]
    assert writer.bulk_add_to_opensearch([writer.create_document('Paper', [0.1], 'pdf', meta)
                                         for meta in publications])
    search.visible = True
    ddb = aws_backend.dynamodb
    invalidator = IngestInvalidator(opensearch=search, index='papers', dynamodb=ddb)

    assert invalidator.reconcile_writes(SOURCE_KEY, file_ids={FILE_ID, 'retired-video'},
                                        check=lambda: None) is Reconciliation.VERIFIED
    assert [doc['scraper-file-id'] for doc in search.documents.values()] == ['live-file']
    assert [row['file_id']['S'] for row in ddb.scan(TableName='index-writes')['Items']] == ['live-file']
