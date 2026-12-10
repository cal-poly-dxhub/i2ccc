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
    def __init__(self, *, lose_response=False, reject=None):
        self.lose_response = lose_response
        self.reject = reject
        self.documents = {}
        self.visible = False

    def accept(self, document):
        ident = f'passage-{len(self.documents)}'
        self.documents[ident] = document
        return {'status': 201, '_id': ident}

    def bulk(self, *, body):
        if 'index' in body[0]:
            items = []
            for action, document in zip(body[::2], body[1::2], strict=True):
                assert '_id' not in action['index']
                status = self.reject(document, len(body) // 2) if self.reject else None
                result = {'status': status, 'error': {'type': 'simulated'}} if status else self.accept(document)
                items.append({'index': result})
            if self.lose_response:
                raise ConnectionError('Indexing response was lost')
            return {'errors': any('error' in item['index'] for item in items), 'items': items}
        for action in body:
            self.documents.pop(action['delete']['_id'], None)
        return {'items': [{'delete': {'status': 200, '_id': action['delete']['_id']}} for action in body]}

    def field_caps(self, **kwargs):
        return {'fields': {WRITE_FIELD: {'keyword': {'searchable': True}}}}

    def search(self, *, body, **kwargs):
        matches = []
        if self.visible:
            query = body['query']
            clauses = [query, *query.get('bool', {}).get('should', [])]
            tags = [value for clause in clauses for field, value in clause.get('term', {}).items()
                    if field in (WRITE_FIELD, WRITE_FIELD + '.keyword')]
            for ident, document in self.documents.items():
                if (ident in query.get('ids', {}).get('values', ())
                        or document['metadata'].get('scraper-index-write-id') in tags):
                    hit = {'_id': ident}
                    if body.get('_source'):
                        hit['_source'] = document
                    matches.append(hit)
        return {'hits': {'hits': matches[:body['size']]}}

    def passages(self):
        return sorted(doc['passage'] for doc in self.documents.values())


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
    search = Search(lose_response=lose_response)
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
    def reject_throttled(document, batch_size):
        if document['passage'] == 'throttled' and (batch_size == 2 or permanent_throttle):
            return 429

    search = Search(reject=reject_throttled)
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


def test_retrying_a_partially_indexed_file_writes_each_passage_once(
    aws_backend, monkeypatch, journal_writer,
):
    writer = journal_writer
    search = Search(reject=lambda doc, _: 429 if doc['passage'] == 'throttled' else None)
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    monkeypatch.setattr(writer.time, 'sleep', lambda _: None)
    metadata = {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID}
    documents = [writer.create_document(text, [0.1], 'pdf', metadata) for text in ('accepted', 'throttled')]

    assert not writer.bulk_add_to_opensearch(documents)
    assert search.passages() == ['accepted']

    search.reject = None
    assert writer.bulk_add_to_opensearch(documents)
    assert search.passages() == ['accepted', 'throttled']

    search.visible = True
    invalidator = IngestInvalidator(opensearch=search, index='papers', dynamodb=aws_backend.dynamodb)
    invalidator.invalidate(URI, FILE_ID)
    assert not search.passages()


def test_retry_needs_every_passage_even_when_the_remaining_ones_are_already_indexed(monkeypatch, journal_writer):
    writer = journal_writer
    search = Search(reject=lambda doc, _: 429 if doc['passage'] == 'throttled' else None)
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    monkeypatch.setattr(writer.time, 'sleep', lambda _: None)
    metadata = {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID}
    documents = [writer.create_document(text, [0.1], 'pdf', metadata)
                 for text in ('accepted', 'accepted', 'throttled')]

    assert not writer.bulk_add_to_opensearch(documents)
    assert search.passages() == ['accepted', 'accepted']

    search.reject = None
    assert not writer.bulk_add_to_opensearch(documents[:2])
    assert search.passages() == ['accepted', 'accepted']
    assert writer.bulk_add_to_opensearch(list(reversed(documents)))
    assert search.passages() == ['accepted', 'accepted', 'throttled']


def test_retry_waits_for_an_unacknowledged_bulk_before_it_can_be_completed(monkeypatch, journal_writer):
    writer = journal_writer
    search = Search(lose_response=True)
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    metadata = {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID}
    documents = [writer.create_document(text, [0.1], 'pdf', metadata) for text in ('one', 'two')]

    assert not writer.bulk_add_to_opensearch(documents)
    assert search.passages() == ['one', 'two']

    search.lose_response = False
    assert not writer.bulk_add_to_opensearch(documents)
    assert search.passages() == ['one', 'two']

    search.visible = True
    assert writer.bulk_add_to_opensearch(documents)
    assert search.passages() == ['one', 'two']


def test_retry_verifies_accepted_passages_from_older_journal_rows(monkeypatch, journal_writer):
    writer = journal_writer
    search = Search()
    search.visible = True
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    monkeypatch.setattr(writer.time, 'sleep', lambda _: None)
    metadata = {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID}
    documents = [writer.create_document(text, [0.1], 'pdf', metadata) for text in ('accepted', 'throttled')]
    write_id = '0123456789abcdef0123456789abcdef'
    previously_accepted = {**documents[0], 'metadata': {**metadata, 'scraper-index-write-id': write_id}}
    result = search.accept(previously_accepted)
    journal = writer.boto3.resource('dynamodb').Table('index-writes')
    identity = {'source_key': SOURCE_KEY, 'file_id': FILE_ID}
    journal.put_item(Item={**identity, 'write_id': write_id, 'expected': 2, 'accepted_ids': [result['_id']],
                           'rejected_actions': {'1': 429}, 'dispatched_at': 1})
    journal.put_item(Item={**identity, 'write_id': 'legacy-throttle-retry', 'expected': 1, 'accepted_ids': [],
                           'rejected_actions': {'0': 429}, 'dispatched_at': 2})

    assert not writer.bulk_add_to_opensearch(documents[:1])
    assert search.passages() == ['accepted']

    search.reject = lambda *_: 429
    assert not writer.bulk_add_to_opensearch(documents)

    search.reject = None
    replacement = writer.create_document('different passage', [0.1], 'pdf', metadata)
    assert not writer.bulk_add_to_opensearch([documents[0], replacement])
    assert search.passages() == ['accepted']
    assert writer.bulk_add_to_opensearch(documents)
    assert search.passages() == ['accepted', 'throttled']


def test_fully_rejected_podcast_can_retry_after_regenerating_passages(monkeypatch, journal_writer):
    writer = journal_writer
    rejected_bios = set()

    def reject_episode(document, _):
        rejected_bios.add(document['metadata']['speaker']['bio'])
        return 429

    search = Search(reject=reject_episode)
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    monkeypatch.setattr(writer.time, 'sleep', lambda _: None)

    def episode(bio):
        metadata = {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID, 'speaker': {'bio': bio}}
        return [writer.create_document(f'{bio} {text}', [0.1], 'podcast', metadata) for text in ('first', 'second')]

    assert not writer.bulk_add_to_opensearch(episode('Original bio.'))
    assert not search.passages()
    assert not writer.bulk_add_to_opensearch(episode('Updated bio.'))
    assert rejected_bios == {'Original bio.', 'Updated bio.'}
    assert not search.passages()

    search.reject = None
    assert writer.bulk_add_to_opensearch(episode('Final bio.'))
    assert search.passages() == ['Final bio. first', 'Final bio. second']
    assert writer.bulk_add_to_opensearch(episode('Final bio.'))
    assert not writer.bulk_add_to_opensearch(episode('Another bio.'))
    assert search.passages() == ['Final bio. first', 'Final bio. second']


def test_competing_retries_can_dispatch_only_once_after_preparing_an_attempt(monkeypatch, journal_writer):
    writer = journal_writer
    journal = writer.boto3.resource('dynamodb').Table('index-writes')
    put = journal.put_item
    search = Search()
    monkeypatch.setattr(writer, 'initialize_opensearch', lambda **kwargs: search)
    monkeypatch.setattr(writer, 'boto3', SimpleNamespace(resource=lambda _: SimpleNamespace(Table=lambda _: journal)))
    metadata = {'scraper-key': SOURCE_KEY, 'scraper-file-id': FILE_ID}
    original = writer.create_document('Original', [0.1], 'podcast', metadata)
    replacement = writer.create_document('Replacement', [0.1], 'podcast', metadata)

    def prepare_then_retry(**kwargs):
        put(**kwargs)
        assert writer.bulk_add_to_opensearch([replacement])

    monkeypatch.setattr(journal, 'put_item', prepare_then_retry)

    assert not writer.bulk_add_to_opensearch([original])
    assert search.passages() == ['Replacement']


def test_intent_interrupted_before_dispatch_can_be_retired(aws_backend, monkeypatch, journal_writer):
    writer = journal_writer
    journal = writer.boto3.resource('dynamodb').Table('index-writes')
    put = journal.put_item

    def interrupt_after_put(**kwargs):
        put(**kwargs)
        raise ConnectionError('Intent response lost before dispatch')

    monkeypatch.setattr(journal, 'put_item', interrupt_after_put)
    monkeypatch.setattr(writer, 'boto3', SimpleNamespace(resource=lambda _: SimpleNamespace(Table=lambda _: journal)))
    search = Search()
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
    writer = journal_writer
    search = Search(reject=lambda doc, _: 408 if doc['passage'] == 'uncertain' else None)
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

    late_document = {**documents[1], 'metadata': {**metadata, 'scraper-index-write-id': entry['write_id']['S']}}
    search.documents['late-passage'] = late_document
    invalidator.invalidate(URI, FILE_ID)
    assert not search.documents
    assert ddb.scan(TableName='index-writes')['Items'] == []


def test_reconciliation_clears_multiple_retired_identities_and_preserves_live_writes(
    aws_backend, monkeypatch, journal_writer,
):
    from i2cc_scraper.aws.invalidate import Reconciliation

    writer = journal_writer
    search = Search()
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
    assert [doc['metadata']['scraper-file-id'] for doc in search.documents.values()] == ['live-file']
    assert [row['file_id']['S'] for row in ddb.scan(TableName='index-writes')['Items']] == ['live-file']
