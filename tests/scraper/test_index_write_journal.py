import importlib.util
from pathlib import Path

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
            self.documents['passage'] = body[1]['metadata']
            if self.lose_response:
                raise ConnectionError('Indexing response was lost')
            return {'errors': False, 'items': [{'index': {'status': 201, '_id': 'passage'}}]}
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


@pytest.mark.parametrize(('lose_response', 'split_part'), [(False, False), (True, False), (False, True)])
def test_retirement_waits_for_identity_of_every_submitted_write(aws_backend, monkeypatch, lose_response, split_part):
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
    search = Search(lose_response)
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    metadata = {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID}
    if split_part:
        metadata.update({'scraper-file-id': 'split-part-id', 'scraper-parent-file-id': FILE_ID})
    document = writer.create_document('Paper', [0.1], 'pdf', metadata)
    assert writer.bulk_add_to_opensearch([document]) is (not lose_response)
    invalidator = IngestInvalidator(opensearch=search, index='papers', dynamodb=ddb)

    with pytest.raises(RuntimeError, match='pending'):
        invalidator.invalidate(URI, FILE_ID)
    assert search.documents.keys() == {'passage'}

    search.visible = True
    invalidator.invalidate(URI, FILE_ID)
    invalidator.invalidate(URI, FILE_ID)
    assert not search.documents
    assert ddb.scan(TableName='index-writes')['Items'] == []
