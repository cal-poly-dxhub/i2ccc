"""Durable dashboard deletion queued by an insert in the operations table."""
import logging
import os
import time
from datetime import datetime, timezone

import boto3
from boto3.dynamodb.types import TypeDeserializer

from .deletion import DeletionConflict, delete_document
from .invalidate import VISIBILITY_DELAY, IngestInvalidator, opensearch_client
from .s3store import S3Store

log = logging.getLogger(__name__)
GENERATION = ('run_id', 'crawl_ts', 'updated_at', 'list_key', 'root_url', 'item_status')
LOCK_KEY = 'ingest-lock'
LEASE_GRACE = 120
MIN_REMAINING_MS = 20_000
EMPTY_SEARCH_MESSAGE = 'No passages found for this document yet. We’ll check again shortly.'
VERIFIED_EMPTY_MESSAGE = 'Deleted. No indexed passages were found.'


def number(value):
    return {'N': str(int(value))}


def string(value):
    return {'S': value}


def native(row):
    decoder = TypeDeserializer()
    return {key: decoder.deserialize(value) for key, value in row.items()}


def conditions(generation):
    names, values, clauses = {}, {}, []
    for i, attribute in enumerate(GENERATION):
        name, value = f'#g{i}', f':g{i}'
        names[name] = attribute
        if attribute in generation:
            values[value] = generation[attribute]
            clauses.append(f'{name} = {value}')
        else:
            clauses.append(f'attribute_not_exists({name})')
    return names, values, ' AND '.join(clauses)


class DeleteWorker:
    def __init__(self, ddb, *, documents, operations, locks, store, invalidator,
                 clock=time.time, monotonic=time.monotonic):
        self.ddb = ddb
        self.documents, self.operations, self.locks = documents, operations, locks
        self.store, self.invalidator, self.clock = store, invalidator, clock
        self.monotonic = monotonic

    def read(self, table, key):
        return self.ddb.get_item(TableName=table, Key=key, ConsistentRead=True).get('Item', {})

    def run(self, operation_id, context):
        op_key = {'operation_id': string(operation_id)}
        job = self.read(self.operations, op_key)
        if not job or job['status'] != string('queued'):
            return
        doc_key = {'item_url': job['url']}
        owner = context.aws_request_id
        deadline = number(self.clock() + context.get_remaining_time_in_millis() / 1000 + LEASE_GRACE)
        try:
            claimed = self.claim(op_key, doc_key, owner, deadline)
        except self.ddb.exceptions.TransactionCanceledException:
            # A duplicate delivery or an already expired queue record is harmless.
            current = self.read(self.operations, op_key)
            if current.get('status') == string('queued') and int(current['deadline']['N']) > self.clock():
                self.fail(op_key, doc_key, None, 'The document changed before deletion started. Refresh and try again.')
            return
        if not claimed:
            return

        lock_key = {'PK': string(LOCK_KEY)}
        lock_attempted = False
        next_owner_check = 0.0

        def check_time():
            if context.get_remaining_time_in_millis() < MIN_REMAINING_MS:
                raise TimeoutError('The cleanup worker reached its time limit')

        def check(*, force=False):
            nonlocal next_owner_check
            check_time()
            now = self.clock()
            if not force and now < next_owner_check:
                return
            lock = self.read(self.locks, lock_key)
            if lock.get('delete_owner') != string(owner) or int(lock['expires_at']['N']) <= now:
                raise RuntimeError('Deletion no longer owns the storage lock')
            next_owner_check = now + 2

        try:
            check_time()
            row = self.read(self.documents, doc_key)
            if row.get('delete_operation_id') != string(operation_id) or any(
                row.get(field) != job['generation']['M'].get(field) for field in GENERATION
            ):
                raise DeletionConflict('The document changed before deletion started. Refresh and try again.')
            if self.active_writers(check_time):
                raise DeletionConflict('A crawl or ingestion is still writing. Try again when it finishes.')
            lock_attempted = True
            try:
                self.ddb.put_item(
                    TableName=self.locks, Item={**lock_key, 'delete_owner': string(owner), 'expires_at': deadline,
                                                'delete_deadline': string(datetime.fromtimestamp(
                                                    int(deadline['N']), timezone.utc).isoformat().replace('+00:00', 'Z'))},
                    ConditionExpression='attribute_not_exists(PK) OR '
                                        '(attribute_exists(delete_owner) AND expires_at <= :now)',
                    ExpressionAttributeValues={':now': number(self.clock())},
                )
            except self.ddb.exceptions.ConditionalCheckFailedException as exc:
                raise DeletionConflict('An ingestion or deletion is active. Try again when it finishes.') from exc
            check()
            if self.active_writers(check):
                raise DeletionConflict('A crawl or ingestion is still writing. Try again when it finishes.')
            visibility_deadline = self.monotonic() + VISIBILITY_DELAY

            # The existing child index is eventually consistent. This scan is authoritative
            # while the writer fence is held, including recently discovered children.
            rows = list(self.rows(check))
            before = self.read(self.documents, doc_key)
            if before != row:
                raise DeletionConflict('The document changed before cleanup acquired its lock. Try again.')
            before = native(before)
            if 'root_url' not in job and any(item.get('root_url') == before['item_url'] for item in rows):
                raise DeletionConflict('Delete this crawl’s documents before deleting its root.')

            def on_recheck(waiting):
                check(force=True)
                self.set_recheck_message(op_key, doc_key, lock_key, owner, waiting)

            empty_confirmed = False

            def on_empty_confirmed():
                nonlocal empty_confirmed
                empty_confirmed = True

            delete_document(self.store, self.invalidator, before, other_rows=rows, check=check,
                            visibility_deadline=visibility_deadline, clock=self.monotonic, on_recheck=on_recheck,
                            on_empty_confirmed=on_empty_confirmed)
            check(force=True)
            self.complete(op_key, doc_key, lock_key, owner, job['generation']['M'], empty_confirmed)
        except DeletionConflict as exc:
            self.fail(op_key, doc_key, owner, str(exc))
        except Exception:
            log.exception('Deletion operation %s did not complete', operation_id)
            self.fail(op_key, doc_key, owner, 'Deletion could not be verified. Try again.')
        finally:
            if lock_attempted:
                try:
                    self.ddb.delete_item(TableName=self.locks, Key=lock_key,
                                         ConditionExpression='delete_owner = :owner',
                                         ExpressionAttributeValues={':owner': string(owner)})
                except self.ddb.exceptions.ConditionalCheckFailedException:
                    pass

    def rows(self, check):
        pages = self.ddb.get_paginator('scan').paginate(TableName=self.documents, ConsistentRead=True,
                                                        ProjectionExpression='item_url, root_url, store_key')
        for page in pages:
            check()
            yield from map(native, page.get('Items', ()))

    def active_writers(self, check):
        pages = self.ddb.get_paginator('scan').paginate(
            TableName=self.locks, ConsistentRead=True, ProjectionExpression='PK',
            FilterExpression='(begins_with(PK, :writer) OR begins_with(PK, :run)) AND expires_at > :now '
                             'AND attribute_not_exists(closed_at)',
            ExpressionAttributeValues={':writer': string('writer#'), ':run': string('scraper-run#'),
                                       ':now': number(self.clock())},
        )
        for page in pages:
            check()
            if page.get('Items'):
                return True
        return False

    def lock_condition(self, lock_key, owner):
        return {'ConditionCheck': {'TableName': self.locks, 'Key': lock_key,
                                   'ConditionExpression': 'delete_owner = :owner AND expires_at > :now',
                                   'ExpressionAttributeValues': {':owner': string(owner), ':now': number(self.clock())}}}

    def set_recheck_message(self, op_key, doc_key, lock_key, owner, waiting):
        values = {':active': string('deleting')}
        if waiting:
            values[':message'] = string(EMPTY_SEARCH_MESSAGE)
        update = 'SET {} = :message' if waiting else 'REMOVE {}'
        self.ddb.transact_write_items(TransactItems=[
            self.lock_condition(lock_key, owner),
            {'Update': {'TableName': self.operations, 'Key': op_key,
                        'UpdateExpression': update.format('message'),
                        'ConditionExpression': 'lease_owner = :owner AND #status = :active',
                        'ExpressionAttributeNames': {'#status': 'status'},
                        'ExpressionAttributeValues': {**values, ':owner': string(owner)}}},
            {'Update': {'TableName': self.documents, 'Key': doc_key,
                        'UpdateExpression': update.format('delete_message'),
                        'ConditionExpression': 'delete_operation_id = :operation AND delete_status = :active',
                        'ExpressionAttributeValues': {**values, ':operation': op_key['operation_id']}}},
        ])

    def claim(self, op_key, doc_key, owner, deadline):
        active = {':queued': string('queued'), ':active': string('deleting'), ':deadline': deadline}
        self.ddb.transact_write_items(TransactItems=[
            {'Update': {'TableName': self.operations, 'Key': op_key,
                        'UpdateExpression': 'SET #status = :active, lease_owner = :owner, deadline = :deadline',
                        'ConditionExpression': '#status = :queued AND deadline > :now',
                        'ExpressionAttributeNames': {'#status': 'status'},
                        'ExpressionAttributeValues': {**active, ':owner': string(owner), ':now': number(self.clock())}}},
            {'Update': {'TableName': self.documents, 'Key': doc_key,
                        'UpdateExpression': 'SET delete_status = :active, delete_deadline = :deadline',
                        'ConditionExpression': 'delete_operation_id = :operation AND delete_status = :queued',
                        'ExpressionAttributeValues': {**active, ':operation': op_key['operation_id']}}},
        ])
        return True

    def complete(self, op_key, doc_key, lock_key, owner, generation, empty_confirmed=False):
        names, values, where = conditions(generation)
        completion = {':done': string('deleted'), ':owner': string(owner), ':active': string('deleting')}
        if empty_confirmed:
            completion[':message'] = string(VERIFIED_EMPTY_MESSAGE)
        self.ddb.transact_write_items(TransactItems=[
            self.lock_condition(lock_key, owner),
            {'Delete': {'TableName': self.documents, 'Key': doc_key,
                        'ConditionExpression': 'delete_operation_id = :operation AND ' + where,
                        'ExpressionAttributeNames': names,
                        'ExpressionAttributeValues': {**values, ':operation': op_key['operation_id']}}},
            {'Update': {'TableName': self.operations, 'Key': op_key,
                        'UpdateExpression': 'SET #status = :done, message = :message' if empty_confirmed else
                                            'SET #status = :done REMOVE message',
                        'ConditionExpression': 'lease_owner = :owner AND #status = :active',
                        'ExpressionAttributeNames': {'#status': 'status'},
                        'ExpressionAttributeValues': completion}},
        ])

    def fail(self, op_key, doc_key, owner, message):
        values = {':failed': string('delete_failed'), ':message': string(message)}
        operation = {'TableName': self.operations, 'Key': op_key,
                     'UpdateExpression': 'SET #status = :failed, message = :message',
                     'ConditionExpression': '#status = :active AND lease_owner = :owner' if owner else '#status = :active',
                     'ExpressionAttributeNames': {'#status': 'status'},
                     'ExpressionAttributeValues': {**values, ':active': string('deleting' if owner else 'queued'),
                                                   **({':owner': string(owner)} if owner else {})}}
        try:
            self.ddb.transact_write_items(TransactItems=[
                {'Update': operation},
                {'Update': {'TableName': self.documents, 'Key': doc_key,
                            'UpdateExpression': 'SET delete_status = :failed, delete_message = :message',
                            'ConditionExpression': 'delete_operation_id = :operation',
                            'ExpressionAttributeValues': {**values, ':operation': op_key['operation_id']}}},
            ])
        except self.ddb.exceptions.TransactionCanceledException:
            # The document may have been removed or changed. Never overwrite verified success.
            try:
                self.ddb.update_item(**operation)
            except self.ddb.exceptions.ConditionalCheckFailedException:
                pass


def handler(event, context):
    ddb = boto3.client('dynamodb')
    store = S3Store(os.environ['SCRAPER_BUCKET'], os.environ['SCRAPER_PREFIX'],
                    metadata_bucket=os.environ['SCRAPER_METADATA_BUCKET'])
    search = opensearch_client(os.environ['OPENSEARCH_ENDPOINT'], os.environ['AWS_REGION'])
    invalidator = IngestInvalidator(os.environ['PROCESSED_FILES_TABLE'], search, os.environ['INDEX_NAME'], dynamodb=ddb)
    worker = DeleteWorker(ddb, documents=os.environ['DOCUMENTS_TABLE'], operations=os.environ['DELETIONS_TABLE'],
                          locks=os.environ['LOCK_TABLE'], store=store, invalidator=invalidator)
    for record in event['Records']:
        if record['eventName'] == 'INSERT':
            worker.run(record['dynamodb']['Keys']['operation_id']['S'], context)
