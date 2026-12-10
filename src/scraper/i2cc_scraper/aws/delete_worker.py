"""Durable dashboard deletion queued by an insert in the operations table."""
import hashlib
import json
import logging
import os
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timezone

import boto3
from boto3.dynamodb.types import TypeDeserializer

from ..downloader.commit import store_keys_for_url
from .deletion import (DeletionConflict, PreparedDeletion, finish_steps, prepare_document,
                       processed_prefixes, resolve_document)
from .invalidate import VISIBILITY_DELAY, IngestInvalidator, opensearch_client, wait_for_visibility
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


def generation_hash(generation):
    canonical = json.dumps(generation, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(canonical.encode()).hexdigest()


@dataclass
class Member:
    data: dict
    path: str
    generation: dict = field(default_factory=dict)
    prepared: PreparedDeletion | None = None
    steps: Iterator[float] | None = None

    @property
    def doc_key(self):
        return {'item_url': self.data['url']}


class DeleteWorker:
    def __init__(self, ddb, *, documents, operations, locks, store, invalidator,
                 clock=time.time, monotonic=time.monotonic, sleep=time.sleep):
        self.ddb = ddb
        self.documents, self.operations, self.locks = documents, operations, locks
        self.store, self.invalidator, self.clock = store, invalidator, clock
        self.monotonic, self.sleep = monotonic, sleep

    def read(self, table, key):
        return self.ddb.get_item(TableName=table, Key=key, ConsistentRead=True).get('Item', {})

    def claim(self, op_key, members, owner, deadline):
        """Give the job and every still-owned row the same execution deadline atomically."""
        reserved = members
        assignments = ['#s = :active', 'lease_owner = :owner', 'deadline = :deadline']
        assignments.extend(member.path + '#s = :active' for member in members if member.path)
        for attempt in range(3):
            job_update = {'TableName': self.operations, 'Key': op_key,
                          'UpdateExpression': 'SET ' + ', '.join(assignments),
                          'ConditionExpression': '#s = :queued AND deadline > :now',
                          'ExpressionAttributeNames': {'#s': 'status'},
                          'ExpressionAttributeValues': {':queued': string('queued'), ':active': string('deleting'),
                                                        ':owner': string(owner), ':deadline': deadline,
                                                        ':now': number(self.clock())}}
            row_updates = [{'Update': {'TableName': self.documents, 'Key': member.doc_key,
                                       'UpdateExpression': 'SET delete_status = :active, delete_deadline = :deadline',
                                       'ConditionExpression': 'delete_operation_id = :op AND delete_status = :queued',
                                       'ExpressionAttributeValues': {':deadline': deadline, ':op': op_key['operation_id'],
                                                                     ':active': string('deleting'),
                                                                     ':queued': string('queued')}}}
                           for member in reserved]
            try:
                self.ddb.transact_write_items(TransactItems=[{'Update': job_update}, *row_updates])
                return True
            except self.ddb.exceptions.TransactionCanceledException as exc:
                job = self.read(self.operations, op_key)
                if job.get('status') != string('queued') or int(job['deadline']['N']) <= self.clock():
                    return False
                reasons = exc.response.get('CancellationReasons', [])
                if attempt == 2 or any(r.get('Code') not in (None, 'None', 'ConditionalCheckFailed', 'TransactionConflict')
                                       for r in reasons):
                    raise
                # A missing/replaced row has no reservation to extend. Its member
                # receives its own conflict in prepare; the other rows can proceed.
                reserved = []
                for member in members:
                    row = self.read(self.documents, member.doc_key)
                    if (row.get('delete_operation_id') == op_key['operation_id']
                            and row.get('delete_status') == string('queued')):
                        reserved.append(member)

    def run(self, operation_id, context):
        op_key = {'operation_id': string(operation_id)}
        job = self.read(self.operations, op_key)
        if not job:
            return
        group = 'members' in job
        if job['status'] != string('queued'):
            if group and job['status'] == string('deleting'):
                self.finalize_group(op_key, job)
            return
        if group:
            members = [Member(entry['M'], f'members[{i}].') for i, entry in enumerate(job['members']['L'])
                       if entry['M']['status'] == string('queued')]
        else:
            members = [Member(job, '')]

        owner = context.aws_request_id
        deadline = number(self.clock() + context.get_remaining_time_in_millis() / 1000 + LEASE_GRACE)
        if not self.claim(op_key, members, owner, deadline):
            return

        lock_key = {'PK': string(LOCK_KEY)}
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

        def run_phase(items, action):
            succeeded = []
            for member in items:
                try:
                    action(member)
                    succeeded.append(member)
                except Exception as exc:
                    self.fail(op_key, member, owner, self.error_message(exc, operation_id))
            return succeeded

        try:
            check_time()
            if self.active_writers(check_time):
                raise DeletionConflict('A crawl or ingestion is still writing. Try again when it finishes.')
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

            # Eligibility and ownership use the same pre-deletion snapshot for every member.
            rows = list(self.rows(check))
            roots_with_children = {row['root_url'] for row in rows if row.get('root_url')}
            keys = {key for member in members for key in store_keys_for_url(member.data['url']['S'])}
            prefixes = {prefix for key in keys for prefix in processed_prefixes(self.store, key)}
            inventory = self.invalidator.processed_uris(prefixes, check=check)

            def prepare(member):
                check()
                row = self.read(self.documents, member.doc_key)
                member.generation = {name: row[name] for name in GENERATION if name in row}
                current = (generation_hash(member.generation) == member.data['generation_hash']['S'] if group
                           else member.generation == member.data['generation']['M'])
                if (not current or row.get('delete_operation_id') != op_key['operation_id']
                        or row.get('delete_status') != string('deleting')):
                    raise DeletionConflict('The document changed before deletion started. Refresh and try again.')
                if 'root_url' not in member.data and member.data['url']['S'] in roots_with_children:
                    raise DeletionConflict('Delete this crawl’s documents before deleting its root.')
                member.prepared = prepare_document(self.store, self.invalidator, native(row), other_rows=rows,
                                                   inventory=inventory, check=check)
                if member.prepared.first_empty:
                    self.set_recheck_message(op_key, member, lock_key, owner, True)

            members = run_phase(members, prepare)
            if members:
                wait_for_visibility(max(0, visibility_deadline - self.monotonic()), check=check,
                                    clock=self.monotonic, sleep=self.sleep)

            def resolve(member):
                check()
                if member.prepared.first_empty:
                    self.set_recheck_message(op_key, member, lock_key, owner, False)
                resolved = resolve_document(self.store, self.invalidator, member.prepared, other_rows=rows,
                                            inventory=inventory, check=check)
                target, query = resolved
                if target:
                    acknowledged = member.prepared.acknowledged
                    acknowledged.update(self.invalidator.submit_visible(query, check=check, acknowledged=acknowledged))
                member.steps = iter(finish_steps(self.store, self.invalidator, member.prepared, resolved=resolved,
                                                 check=check, fenced_inventory=True))

            members = run_phase(members, resolve)
            # A stale index replica pauses only its own document. Other members can
            # finish while it refreshes, and all outstanding reads share one sleep.
            def advance(member):
                check()
                interval = next(member.steps, None)
                if interval is None:
                    empty = member.prepared.first_empty and not member.prepared.acknowledged
                    self.complete(op_key, member, lock_key, owner, empty)
                    member.steps = None
                else:
                    intervals.append(interval)

            while members:
                intervals = []
                members = [member for member in run_phase(members, advance) if member.steps is not None]
                if members:
                    wait_for_visibility(min(intervals), check=check, clock=self.monotonic, sleep=self.sleep)
        except Exception as exc:
            message = self.error_message(exc, operation_id)
            for member in members:
                self.fail(op_key, member, owner, message)
        finally:
            try:
                self.ddb.delete_item(TableName=self.locks, Key=lock_key,
                                     ConditionExpression='delete_owner = :owner',
                                     ExpressionAttributeValues={':owner': string(owner)})
            except self.ddb.exceptions.ConditionalCheckFailedException:
                pass
        if group:
            self.finalize_group(op_key, self.read(self.operations, op_key))

    @staticmethod
    def error_message(exc, operation_id):
        if isinstance(exc, DeletionConflict):
            return str(exc)
        log.exception('Deletion operation %s could not be verified', operation_id)
        return 'Deletion could not be verified. Try again.'

    def finalize_group(self, op_key, job):
        statuses = [entry['M']['status']['S'] for entry in job['members']['L']]
        if any(status in ('queued', 'deleting') for status in statuses):
            return
        result = 'deleted' if all(status == 'deleted' for status in statuses) else 'delete_failed'
        try:
            self.ddb.update_item(TableName=self.operations, Key=op_key, UpdateExpression='SET #s = :result',
                                 ConditionExpression='#s = :active AND lease_owner = :owner',
                                 ExpressionAttributeNames={'#s': 'status'}, ExpressionAttributeValues={
                                     ':result': string(result), ':active': string('deleting'), ':owner': job['lease_owner']})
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

    def operation_update(self, op_key, member, owner, expression, required, values):
        # Old singleton operations store member state at the top level. Groups use a
        # stable list slot, so each transaction updates only its member's state.
        return {'TableName': self.operations, 'Key': op_key,
                'UpdateExpression': expression.replace('@', member.path),
                'ConditionExpression': 'lease_owner = :owner AND ' + required.replace('@', member.path),
                'ExpressionAttributeNames': {'#s': 'status'},
                'ExpressionAttributeValues': {**values, ':owner': string(owner)}}

    def set_recheck_message(self, op_key, member, lock_key, owner, waiting):
        values = {':active': string('deleting')}
        if waiting:
            values[':message'] = string(EMPTY_SEARCH_MESSAGE)
        expression = 'SET {} = :message' if waiting else 'REMOVE {}'
        op = self.operation_update(op_key, member, owner, expression.format('@message'), '@#s = :active', values)
        self.ddb.transact_write_items(TransactItems=[
            self.lock_condition(lock_key, owner),
            {'Update': op},
            {'Update': {'TableName': self.documents, 'Key': member.doc_key,
                        'UpdateExpression': expression.format('delete_message'),
                        'ConditionExpression': 'delete_operation_id = :operation AND delete_status = :active',
                        'ExpressionAttributeValues': {**values, ':operation': op_key['operation_id']}}},
        ])

    def complete(self, op_key, member, lock_key, owner, empty_confirmed):
        names, values, where = conditions(member.generation)
        terminal = {':done': string('deleted'), ':active': string('deleting')}
        if empty_confirmed:
            terminal[':message'] = string(VERIFIED_EMPTY_MESSAGE)
        expr = 'SET @#s = :done' + (', @message = :message' if empty_confirmed else ' REMOVE @message')
        op = self.operation_update(op_key, member, owner, expr, '@#s = :active', terminal)
        self.ddb.transact_write_items(TransactItems=[
            self.lock_condition(lock_key, owner),
            {'Delete': {'TableName': self.documents, 'Key': member.doc_key,
                        'ConditionExpression': 'delete_operation_id = :operation AND ' + where,
                        'ExpressionAttributeNames': names,
                        'ExpressionAttributeValues': {**values, ':operation': op_key['operation_id']}}},
            {'Update': op},
        ])

    def fail(self, op_key, member, owner, message):
        values = {':failed': string('delete_failed'), ':message': string(message)}
        op = self.operation_update(op_key, member, owner, 'SET @#s = :failed, @message = :message',
                                   '@#s IN (:queued, :active)', {**values, ':active': string('deleting'),
                                                                ':queued': string('queued')})
        try:
            self.ddb.transact_write_items(TransactItems=[
                {'Update': op},
                {'Update': {'TableName': self.documents, 'Key': member.doc_key,
                            'UpdateExpression': 'SET delete_status = :failed, delete_message = :message',
                            'ConditionExpression': 'delete_operation_id = :operation',
                            'ExpressionAttributeValues': {**values, ':operation': op_key['operation_id']}}},
            ])
        except self.ddb.exceptions.TransactionCanceledException:
            # A newer generation may own the row or a lost response may have already
            # finalized this member. Never undo a previous verified success.
            try:
                self.ddb.update_item(**op)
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
