"""Durable dashboard deletion queued by an insert in the operations table."""
import hashlib
import json
import logging
import os
import time
from collections import Counter, defaultdict
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timezone

import boto3
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
from botocore.exceptions import BotoCoreError, ClientError

from ..downloader.commit import store_keys_for_url
from .deletion import (DeletionConflict, PreparedDeletion, finish_steps, prepare_document,
                       processed_prefixes, resolve_document)
from .invalidate import VISIBILITY_DELAY, IngestInvalidator, opensearch_client, wait_for_visibility
from .s3store import S3Store, read_json, write_json
from .writer_gate import RUN_LIFETIME, SOURCE_DELETE_PREFIX, source_lock_key

log = logging.getLogger(__name__)
GENERATION = ('run_id', 'crawl_ts', 'updated_at', 'list_key', 'root_url', 'item_status')
BRANCH_GENERATION = (*GENERATION, 'parent_url', 'store_key', 'content_sha256', 'source_version')
LOCK_KEY = 'ingest-lock'
LEASE_GRACE = 120
RECOVERY_SECONDS = 3600
MIN_REMAINING_MS = 20_000
PROGRESS_UPDATE_INTERVAL = 2.0
QUEUE_POLL_INTERVAL = 5.0
MAX_OPERATIONS_PER_LEASE = 4
EMPTY_SEARCH_MESSAGE = 'No passages found for this document yet. We’ll check again shortly.'
VERIFIED_EMPTY_MESSAGE = 'Deleted. No indexed passages were found.'


class WorkerTimeExhausted(TimeoutError):
    pass


def number(value):
    return {'N': str(int(value))}


def string(value):
    return {'S': value}


def native(row):
    decoder = TypeDeserializer()
    return {key: decoder.deserialize(value) for key, value in row.items()}


def conditions(generation, fields=GENERATION):
    names, values, clauses = {}, {}, []
    for i, attribute in enumerate(fields):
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


def branch_generation(row):
    serializer = TypeSerializer()
    return {name: serializer.serialize(row[name]) for name in BRANCH_GENERATION if name in row}


def descendant_layers(parent, rows):
    """Group descendants deepest first, using base-table ownership and parent links."""
    url = parent['item_url']
    root = parent.get('root_url', url)
    candidates = {row['item_url']: row for row in rows if row.get('root_url') == root and row['item_url'] != url}
    by_parent = defaultdict(list)
    for row in candidates.values():
        link = row.get('parent_url')
        if root == url and link not in candidates:
            # A root still owns documents whose former parent was removed.
            link = url
        by_parent[link].append(row)
    layers = []
    level = by_parent[url]
    while level:
        layers.append(level)
        level = [child for row in level for child in by_parent[row['item_url']]]
    if root == url:
        inconsistent = sum(map(len, layers)) != len(candidates)
    else:
        ancestor = parent.get('parent_url')
        inconsistent = ancestor == url or any(row['item_url'] == ancestor for layer in layers for row in layer)
    if inconsistent:
        raise DeletionConflict('This item has inconsistent parent links. Its documents could not be verified.')
    return layers[::-1]


def unambiguous_store_key(row):
    keys = store_keys_for_url(row['item_url'])
    known = row.get('store_key')
    return keys[0] if len(keys) == 1 and (not known or known == keys[0]) else None


def branch_aliases(parent, layers, rows, check):
    """Keep one owner for each stored file until all its selected aliases are removed."""
    keys = {}
    for row in rows:
        check()
        if key := unambiguous_store_key(row):
            keys[row['item_url']] = key
    remaining = Counter(keys.values())
    selected = [row['item_url'] for layer in layers for row in layer] + [parent['item_url']]
    links = {}
    for url in selected:
        if key := keys.get(url):
            remaining[key] -= 1
            if remaining[key] > 0:
                links[url] = key
    return links, any(remaining[key] > 0 for key in links.values())


@dataclass
class Member:
    data: dict
    path: str
    generation: dict = field(default_factory=dict)
    prepared: PreparedDeletion | None = None
    steps: Iterator[float] | None = None
    completion_message: str = ''

    @property
    def doc_key(self):
        return {'item_url': self.data['url']}


@dataclass
class Operation:
    key: dict
    members: list[Member]
    group: bool
    branch: bool
    recovery_until: int
    recovering: bool
    plan_key: str
    source_scope: str | None

    @property
    def id(self):
        return self.key['operation_id']['S']

    @property
    def roots(self):
        return {member.data['url']['S'] for member in self.members if 'root_url' not in member.data}

    @property
    def child_roots(self):
        return {member.data['root_url']['S'] for member in self.members if 'root_url' in member.data}

    def overlaps_root(self, other):
        return bool(self.roots & other.child_roots or self.child_roots & other.roots)


class DeleteWorker:
    def __init__(self, ddb, *, documents, operations, locks, store, invalidator,
                 queue_index=None, source_scopes=False, clock=time.time, monotonic=time.monotonic, sleep=time.sleep):
        self.ddb = ddb
        self.documents, self.operations, self.locks = documents, operations, locks
        self.store, self.invalidator, self.clock = store, invalidator, clock
        self.monotonic, self.sleep = monotonic, sleep
        self.queue_index = queue_index
        self.source_scopes = source_scopes

    def read(self, table, key):
        return self.ddb.get_item(TableName=table, Key=key, ConsistentRead=True).get('Item', {})

    def claim(self, operation, owner, deadline):
        """Give the job and every still-owned row the same execution deadline atomically."""
        op_key, members = operation.key, operation.members
        reserved = members
        assignments = ['#s = :active', 'lease_owner = :owner', 'deadline = :deadline',
                       'recovery_until = :recover', '#progress = if_not_exists(#progress, :progress)']
        assignments.extend(member.path + '#s = :active' for member in members if member.path)
        condition = '#s = :prior AND deadline > :now'
        prior = 'queued'
        if operation.recovering:
            condition = '#s = :prior AND deadline <= :now AND recovery_until > :now'
            prior = 'deleting'
        for attempt in range(3):
            job_update = {'TableName': self.operations, 'Key': op_key,
                          'UpdateExpression': 'SET ' + ', '.join(assignments),
                          'ConditionExpression': condition,
                          'ExpressionAttributeNames': {'#s': 'status', '#progress': 'progress'},
                          'ExpressionAttributeValues': {':prior': string(prior), ':active': string('deleting'),
                                                        ':owner': string(owner), ':deadline': deadline,
                                                        ':recover': number(operation.recovery_until),
                                                        ':now': number(self.clock()),
                                                        ':progress': {'M': {'phase': string('preparing')}}}}
            row_updates = [{'Update': {'TableName': self.documents, 'Key': member.doc_key,
                                       'UpdateExpression': 'SET delete_status = :active, delete_deadline = :deadline, '
                                                           'delete_recovery_until = :recover',
                                       'ConditionExpression': 'delete_operation_id = :op AND delete_status IN (:queued, :active)',
                                       'ExpressionAttributeValues': {':deadline': deadline, ':op': op_key['operation_id'],
                                                                     ':recover': number(operation.recovery_until),
                                                                     ':active': string('deleting'),
                                                                     ':queued': string('queued')}}}
                           for member in reserved]
            try:
                self.ddb.transact_write_items(TransactItems=[{'Update': job_update}, *row_updates])
                return True
            except (BotoCoreError, ClientError) as exc:
                job = self.read(self.operations, op_key)
                if (job.get('status') == string('deleting') and job.get('lease_owner') == string(owner)
                        and job.get('deadline') == deadline):
                    return True  # The transaction committed before its response was lost.
                if not isinstance(exc, self.ddb.exceptions.TransactionCanceledException):
                    raise
                expires = int(job.get('deadline', {}).get('N', '0'))
                if job.get('status') != string(prior) or (expires <= self.clock()) != operation.recovering:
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
                            and row.get('delete_status') in (string('queued'), string('deleting'))):
                        reserved.append(member)

    def queued_operation(self, op_key, *, replay=False):
        job = self.read(self.operations, op_key)
        if not job:
            return None
        group = 'members' in job
        state = job['status']['S']
        now = self.clock()
        deadline = int(job['deadline']['N'])
        recovery_until = int(job.get('recovery_until', {}).get('N', '0'))
        recovering = replay and state == 'deleting' and deadline <= now < recovery_until
        if state != 'queued' and not recovering:
            if replay and group and state == 'deleting':
                self.finalize_group(op_key, job)
            return None
        if state == 'queued' and deadline <= now:
            return None
        if group:
            members = [Member(entry['M'], f'members[{i}].') for i, entry in enumerate(job['members']['L'])
                       if entry['M']['status']['S'] in ('queued', 'deleting')]
            if not members and recovering:
                self.finalize_group(op_key, job)
                return None
        else:
            members = [Member(job, '')]
        return Operation(op_key, members, group=group, branch='branch_generation' in job,
                         recovery_until=recovery_until if recovering else int(now) + RECOVERY_SECONDS,
                         recovering=recovering, plan_key=job.get('branch_plan', {}).get('S', ''),
                         source_scope=job.get('source_scope', {}).get('S'))

    def queued_keys(self):
        return self.ddb.query(
            TableName=self.operations, IndexName=self.queue_index,
            KeyConditionExpression='#s = :queued AND deadline > :now',
            ExpressionAttributeNames={'#s': 'status'},
            ExpressionAttributeValues={':queued': string('queued'), ':now': number(self.clock())},
            ProjectionExpression='operation_id', Limit=2 * MAX_OPERATIONS_PER_LEASE,
        )['Items']

    def resume_abandoned(self, context):
        if not self.queue_index:
            return
        now = int(self.clock())
        pages = self.ddb.get_paginator('query').paginate(
            TableName=self.operations, IndexName=self.queue_index,
            KeyConditionExpression='#s = :active AND deadline BETWEEN :first AND :now',
            ExpressionAttributeNames={'#s': 'status'},
            ExpressionAttributeValues={':active': string('deleting'), ':first': number(now - RECOVERY_SECONDS),
                                       ':now': number(now)},
            ProjectionExpression='operation_id',
        )
        for page in pages:
            for key in page['Items']:
                if context.get_remaining_time_in_millis() < MIN_REMAINING_MS:
                    return
                self.run(key['operation_id']['S'], context)

    def scoped_key(self, operation):
        if operation.source_scope is not None:
            return operation.source_scope or None
        if not self.source_scopes or operation.branch or len(operation.members) != 1:
            return None
        row = native(self.read(self.documents, operation.members[0].doc_key))
        if row.get('tracked_with_ingest_ids') and row.get('ingest_identity_since_creation') and row.get('store_key'):
            keys = store_keys_for_url(row['item_url'])
            if keys == (row['store_key'],):
                return row['store_key']
        return None

    @staticmethod
    def check_time(context):
        if context.get_remaining_time_in_millis() < MIN_REMAINING_MS:
            raise WorkerTimeExhausted('The cleanup worker reached its time limit')

    @contextmanager
    def storage_lease(self, context, deadline, *, branch=False, source=None):
        owner = context.aws_request_id
        global_key = {'PK': string(LOCK_KEY)}
        lock_key = source_lock_key(source) if source else global_key
        lease_expiry = 'delete_until' if source else 'expires_at'
        next_owner_check = 0.0
        acquired = cutoff_set = False

        def check_time():
            self.check_time(context)

        def check(*, force=False):
            nonlocal next_owner_check
            check_time()
            now = self.clock()
            if not force and now < next_owner_check:
                return
            lock = self.read(self.locks, lock_key)
            if lock.get('delete_owner') != string(owner) or int(lock[lease_expiry]['N']) <= now:
                raise RuntimeError('Deletion no longer owns the storage lock')
            next_owner_check = now + 2

        def arm_cutoff():
            nonlocal cutoff_set
            if source and not cutoff_set:
                # After a crash, reject crawls started before the abandoned lease expires.
                self.ddb.update_item(TableName=self.locks, Key=lock_key,
                                     UpdateExpression='SET crawl_after_ms = :cutoff',
                                     ConditionExpression='delete_owner = :owner AND delete_until > :now',
                                     ExpressionAttributeValues={':owner': string(owner), ':now': number(self.clock()),
                                                                ':cutoff': number(int(deadline['N']) * 1000)})
                cutoff_set = True

        try:
            check_time()
            if source:
                self.acquire_source(lock_key, global_key, owner, deadline)
            else:
                if self.active_writers(check_time):
                    raise DeletionConflict('A crawl or ingestion is still writing. Try again when it finishes.')
                self.acquire_global(lock_key, owner, deadline, branch)
            acquired = True
            check()
            if source:
                if self.active_writers(check, source=source):
                    raise DeletionConflict('This source is still being written. Try deleting it when the write finishes.')
            elif self.active_writers(check):
                raise DeletionConflict('A crawl, ingestion or deletion is still running. Try again when it finishes.')
            yield lock_key, self.monotonic() + VISIBILITY_DELAY, check, arm_cutoff
        finally:
            if acquired:
                self.release_lease(lock_key, owner, source, cutoff_set)

    def acquire_global(self, lock_key, owner, deadline, branch):
        lock = {**lock_key, 'delete_owner': string(owner), 'expires_at': deadline,
                'delete_deadline': string(datetime.fromtimestamp(
                    int(deadline['N']), timezone.utc).isoformat().replace('+00:00', 'Z'))}
        if branch:
            lock['branch_delete'] = {'BOOL': True}
        try:
            self.ddb.put_item(TableName=self.locks, Item=lock,
                              ConditionExpression='attribute_not_exists(PK) OR '
                                                  '(attribute_exists(delete_owner) AND expires_at <= :now)',
                              ExpressionAttributeValues={':now': number(self.clock())})
        except self.ddb.exceptions.ConditionalCheckFailedException as exc:
            raise DeletionConflict('An ingestion or deletion is active. Try again when it finishes.') from exc

    def acquire_source(self, lock_key, global_key, owner, deadline):
        now = number(self.clock())
        try:
            self.ddb.transact_write_items(TransactItems=[
                {'ConditionCheck': {'TableName': self.locks, 'Key': global_key,
                                    'ConditionExpression': 'attribute_not_exists(delete_owner) OR expires_at <= :now',
                                    'ExpressionAttributeValues': {':now': now}}},
                {'Update': {'TableName': self.locks, 'Key': lock_key,
                            'ConditionExpression': 'attribute_not_exists(delete_owner) OR delete_until <= :now',
                            'UpdateExpression': 'SET delete_owner = :owner, delete_until = :until, expires_at = :ttl',
                            'ExpressionAttributeValues': {':now': now, ':owner': string(owner), ':until': deadline,
                                                          ':ttl': number(int(deadline['N']) + RUN_LIFETIME)}}},
            ])
        except self.ddb.exceptions.TransactionCanceledException as exc:
            reasons = exc.response.get('CancellationReasons', ())
            if any(reason.get('Code') == 'ConditionalCheckFailed' for reason in reasons):
                raise DeletionConflict('This source or a parent is already being deleted. Try again when it finishes.') from exc
            raise

    def release_lease(self, key, owner, source, cutoff_set):
        values = {':owner': string(owner)}
        try:
            if source:
                expression = 'REMOVE delete_owner, delete_until'
                if cutoff_set:
                    now = self.clock()
                    expression = 'SET crawl_after_ms = :cutoff, expires_at = :ttl ' + expression
                    values.update({':cutoff': number(now * 1000), ':ttl': number(now + RUN_LIFETIME)})
                self.ddb.update_item(TableName=self.locks, Key=key, UpdateExpression=expression,
                                     ConditionExpression='delete_owner = :owner', ExpressionAttributeValues=values)
            else:
                self.ddb.delete_item(TableName=self.locks, Key=key,
                                     ConditionExpression='delete_owner = :owner', ExpressionAttributeValues=values)
        except self.ddb.exceptions.ConditionalCheckFailedException:
            pass

    def run(self, operation_id, context):
        operation = self.queued_operation({'operation_id': string(operation_id)}, replay=True)
        if operation is None:
            return
        source = self.scoped_key(operation)
        owner = context.aws_request_id
        deadline = number(self.clock() + context.get_remaining_time_in_millis() / 1000 + LEASE_GRACE)
        if not self.claim(operation, owner, deadline):
            return

        active = {operation.id: operation}
        pending = []
        shared = nullcontext() if source else self.storage_lease(context, deadline, branch=operation.branch)

        def scoped_steps(op, key):
            try:
                with self.storage_lease(context, deadline, source=key) as lease:
                    lock_key, visibility_deadline, check, arm_cutoff = lease
                    yield from self.delete_operation(op, lock_key, owner, visibility_deadline, check,
                                                     source=key, before_delete=arm_cutoff)
            except WorkerTimeExhausted:
                raise
            except Exception as exc:
                self.fail_operation(op, owner, exc)
                if op.group:
                    self.finalize_group(op.key, self.read(self.operations, op.key))

        try:
            with shared as lease:
                def active_steps(op, key):
                    if key:
                        return scoped_steps(op, key)
                    lock_key, visibility_deadline, check_lease, _ = lease
                    return self.delete_operation(op, lock_key, owner, visibility_deadline, check_lease)

                def check():
                    if lease:
                        lease[2]()
                    else:
                        self.check_time(context)

                self.run_jobs(operation, source, context, deadline, active, pending, active_steps, check)
        except WorkerTimeExhausted:
            return
        except Exception as exc:
            for op in active.values():
                self.fail_operation(op, owner, exc)
                if op.group:
                    self.finalize_group(op.key, self.read(self.operations, op.key))
        finally:
            for _, _, steps in pending:
                steps.close()

    def run_jobs(self, operation, source, context, deadline, active, pending, operation_steps, check):
        owner = context.aws_request_id
        steps = operation_steps(operation, source)
        if (ready_at := next(steps, None)) is None:
            return
        pending.append((ready_at, operation, steps))
        # Bound each lease even when new requests arrive continuously. Branches
        # retain their exclusive run so they can verify descendant ownership.
        slots = MAX_OPERATIONS_PER_LEASE - 1 if self.queue_index and not operation.branch else 0
        next_poll = self.monotonic()
        while pending:
            check()
            if context.get_remaining_time_in_millis() < VISIBILITY_DELAY * 1000 + MIN_REMAINING_MS:
                slots = 0
            if slots and self.monotonic() >= next_poll:
                next_poll = self.monotonic() + QUEUE_POLL_INTERVAL
                try:
                    for key in self.queued_keys():
                        if key['operation_id']['S'] in active:
                            continue
                        candidate = self.queued_operation(key)
                        if candidate is None:
                            continue
                        if candidate.branch:
                            slots = 0
                            break
                        candidate_source = self.scoped_key(candidate)
                        if bool(candidate_source) != bool(source):
                            continue
                        if any(candidate.overlaps_root(op) for op in active.values()):
                            continue
                        check()
                        if self.claim(candidate, owner, deadline):
                            active[candidate.id] = candidate
                            pending.append((self.monotonic(), candidate, operation_steps(candidate, candidate_source)))
                            slots -= 1
                            if not slots:
                                break
                except (BotoCoreError, ClientError) as exc:
                    code = exc.response['Error']['Code'] if isinstance(exc, ClientError) else type(exc).__name__
                    log.warning('Could not pick up additional queued deletions (%s). Retrying on the next poll.', code)

            waiting = []
            for ready_at, op, steps in pending:
                if ready_at <= self.monotonic():
                    ready_at = next(steps, None)
                if ready_at is None:
                    del active[op.id]
                else:
                    waiting.append((ready_at, op, steps))
            pending[:] = waiting
            if pending:
                wake_at = min(ready_at for ready_at, _, _ in pending)
                if slots:
                    wake_at = min(wake_at, next_poll)
                wait_for_visibility(max(0, wake_at - self.monotonic()), check=check,
                                    clock=self.monotonic, sleep=self.sleep)

    def branch_members(self, operation, layers, rows, lock_key, owner, check):
        live_urls = {row['item_url'] for layer in layers for row in layer}
        if operation.plan_key:
            plan = read_json(self.store.client, self.store.metadata_bucket, operation.plan_key)
        else:
            plan = [[{'url': row['item_url'], 'generation': branch_generation(row)} for row in layer]
                    for layer in layers]
            key = f'{self.store.prefix}.runs/.deletions/{operation.id}/{owner}.json'
            check()
            write_json(self.store.client, self.store.metadata_bucket, key, plan)
            self.ddb.transact_write_items(TransactItems=[
                self.lock_condition(lock_key, owner),
                {'Update': {'TableName': self.operations, 'Key': operation.key,
                            'UpdateExpression': 'SET branch_plan = :plan',
                            'ConditionExpression': 'lease_owner = :owner AND attribute_not_exists(branch_plan)',
                            'ExpressionAttributeValues': {':owner': string(owner), ':plan': string(key)}}},
            ])
        planned = {target['url'] for layer in plan for target in layer}
        changed = 'The branch changed before deletion could finish. Review the remaining documents and try again.'
        if live_urls - planned:
            raise DeletionConflict(changed)
        pending, removed = [], 0
        for layer in plan:
            batch = []
            for target in layer:
                check()
                url, generation = target['url'], target['generation']
                member = Member({'url': string(url)}, '', generation)
                if operation.plan_key and self.read(self.locks, self.target_checkpoint(operation, member)).get('verified'):
                    if url in rows:
                        raise DeletionConflict(changed)
                    removed += 1
                else:
                    row = rows.get(url)
                    if not row or url not in live_urls or branch_generation(row) != generation:
                        raise DeletionConflict(changed)
                    batch.append(member)
            if batch:
                pending.append(batch)
        return pending, removed

    @staticmethod
    def target_checkpoint(operation, member):
        digest = hashlib.sha256(member.data['url']['S'].encode()).hexdigest()
        return {'PK': string(f'delete-target#{operation.id}#{digest}')}

    def checkpoint_target(self, operation, member, target, lock_key, owner):
        key = self.target_checkpoint(operation, member)
        previous = self.read(self.locks, key)
        etag = string(target.record.etag if target.record else '')
        store_key = string(target.key)
        if 'store_key' in previous:
            if previous['store_key'] != store_key or (target.record and previous['record_etag'] != etag):
                raise DeletionConflict('Stored content changed before deletion could finish. Refresh and try again.')
            return
        self.ddb.transact_write_items(TransactItems=[
            self.lock_condition(lock_key, owner),
            {'Put': {'TableName': self.locks, 'ConditionExpression': 'attribute_not_exists(PK)',
                     'Item': {**key, 'expires_at': number(operation.recovery_until),
                              'store_key': store_key, 'record_etag': etag}}},
        ])

    def delete_operation(self, operation, lock_key, owner, visibility_deadline, check, *, source=None,
                         before_delete=lambda: None):
        op_key, members = operation.key, operation.members
        branch, group = operation.branch, operation.group
        phase = 'preparing'
        total = None
        removed = 0
        last_progress = (phase, total, removed)
        last_progress_at = self.monotonic()

        def report_progress(next_phase=None):
            nonlocal phase, last_progress, last_progress_at
            if next_phase is not None:
                phase = next_phase
            progress = (phase, total, removed)
            now = self.monotonic()
            if progress == last_progress:
                return
            # Publish a new step immediately. Coalesce count-only updates for large branches.
            last_phase, last_total, _ = last_progress
            if phase == last_phase and total == last_total and now - last_progress_at < PROGRESS_UPDATE_INTERVAL:
                return
            self.set_progress(op_key, owner, phase, total, removed)
            last_progress, last_progress_at = progress, now

        def complete_child(member):
            nonlocal removed
            self.complete_descendant(member, operation, lock_key, owner)
            removed += 1
            report_progress()

        try:
            # Eligibility and ownership use the same pre-deletion snapshot for every member.
            rows = {row['item_url']: row for row in self.rows(check)}
            roots_with_children = {row['root_url'] for row in rows.values() if row.get('root_url')}
            batches = []
            aliases, shared_content_kept = {}, False

            def reserved_row(member):
                check()
                row = self.read(self.documents, member.doc_key)
                member.generation = {name: row[name] for name in GENERATION if name in row}
                generation_field = 'branch_generation' if branch else 'generation'
                current = (generation_hash(member.generation) == member.data['generation_hash']['S'] if group
                           else member.generation == member.data[generation_field]['M'])
                if revision := member.data.get('confirmed_revision'):
                    member.generation = {name: row[name] for name in BRANCH_GENERATION if name in row}
                    current = current and generation_hash({**member.generation, **member.doc_key}) == revision['S']
                if (not current or row.get('delete_operation_id') != op_key['operation_id']
                        or row.get('delete_status') != string('deleting')):
                    raise DeletionConflict('The document changed before deletion started. Refresh and try again.')
                if source and (row.get('store_key') != string(source)
                               or store_keys_for_url(member.data['url']['S']) != (source,)
                               or not row.get('tracked_with_ingest_ids', {}).get('BOOL')
                               or not row.get('ingest_identity_since_creation', {}).get('BOOL')
                               or (operation.source_scope and not row.get('source_scope_safe', {}).get('BOOL'))):
                    raise DeletionConflict('The document changed storage before deletion started. Refresh and try again.')
                return row

            if branch:
                parent = members[0]
                parent_row = native(reserved_row(parent))
                layers = descendant_layers(parent_row, rows.values())
                if any(row.get('item_status') == 'crawl_in_progress' or (
                    row.get('delete_status') in ('queued', 'deleting') and
                    max(row.get('delete_deadline', 0), row.get('delete_recovery_until', 0)) > self.clock()
                ) for layer in layers for row in layer):
                    raise DeletionConflict('A document under this parent is being crawled or deleted. Try again when it finishes.')
                batches, removed = self.branch_members(operation, layers, rows, lock_key, owner, check)
                total = 1 + removed + sum(map(len, batches))
                report_progress()
                aliases, shared_content_kept = branch_aliases(parent_row, layers, rows.values(), check)
            branch_alias_keys = frozenset(aliases.values())
            if batches:
                # A branch can have more documents than will fit in an exact DynamoDB filter.
                prefixes = (self.store.uri(''), f's3://{self.store.bucket}/quarantine/{self.store.prefix}')
            else:
                keys = {key for member in members for key in store_keys_for_url(member.data['url']['S'])}
                prefixes = {prefix for key in keys for prefix in processed_prefixes(self.store, key)}
            inventory = self.invalidator.processed_uris(prefixes, check=check)

            def delete_batch(batch, *, descendants=False):
                report_progress('preparing')
                failure = None

                def run_phase(items, action):
                    nonlocal failure
                    succeeded = []
                    for member in items:
                        try:
                            action(member)
                            succeeded.append(member)
                        except WorkerTimeExhausted:
                            raise
                        except Exception as exc:
                            if descendants:
                                check(force=True)
                                message = self.error_message(exc, operation.id)
                                if failure is None:
                                    failure = member.data['url']['S'], message
                            else:
                                self.fail(op_key, member, owner, self.error_message(exc, operation.id))
                    return succeeded

                def current_row(member):
                    if descendants:
                        check()
                        row = self.read(self.documents, member.doc_key)
                        current = {name: row[name] for name in BRANCH_GENERATION if name in row}
                        if not row or current != member.generation:
                            raise DeletionConflict('The document changed before deletion started. Refresh and try again.')
                    else:
                        row = reserved_row(member)
                        if not branch and 'root_url' not in member.data and member.data['url']['S'] in roots_with_children:
                            raise DeletionConflict('Delete this crawl’s documents before deleting its root.')
                    return native(row)

                def remove_alias(member):
                    url = member.data['url']['S']
                    if unambiguous_store_key(current_row(member)) != aliases[url]:
                        raise DeletionConflict('A link to shared content changed before deletion started. Refresh and try again.')
                    if descendants:
                        complete_child(member)
                    else:
                        self.complete(op_key, member, lock_key, owner, False)
                    rows.pop(url)

                # Within each layer, commit alias removal before the last selected owner
                # can start deleting the file. A failed unlink leaves that owner's content intact.
                run_phase([member for member in batch if member.data['url']['S'] in aliases], remove_alias)
                if failure:
                    return failure

                def prepare(member):
                    member.prepared = prepare_document(self.store, self.invalidator, current_row(member),
                                                       other_rows=rows.values(),
                                                       inventory=inventory, check=check, now=self.clock(),
                                                       branch_alias_keys=branch_alias_keys, before_delete=before_delete,
                                                       before_target=lambda target: self.checkpoint_target(
                                                           operation, member, target, lock_key, owner))
                    if not descendants and member.prepared.first_empty and not member.prepared.verified_empty:
                        self.set_recheck_message(op_key, member, lock_key, owner, True)

                def complete_prepared(member):
                    check()
                    before_delete()
                    if descendants:
                        complete_child(member)
                    else:
                        empty = member.prepared.first_empty and not member.prepared.acknowledged
                        self.complete(op_key, member, lock_key, owner, empty)

                prepared = run_phase([member for member in batch if member.data['url']['S'] not in aliases], prepare)
                run_phase([member for member in prepared if member.prepared.verified_empty], complete_prepared)
                prepared = [member for member in prepared if not member.prepared.verified_empty]
                if prepared:
                    if visibility_deadline > self.monotonic():
                        report_progress('waiting_for_search')
                        yield visibility_deadline
                    report_progress('verifying')

                def resolve(member):
                    check()
                    if not descendants and member.prepared.first_empty:
                        self.set_recheck_message(op_key, member, lock_key, owner, False)
                    resolved = resolve_document(self.store, self.invalidator, member.prepared, other_rows=rows.values(),
                                                inventory=inventory, check=check)
                    target, query = resolved
                    if target:
                        self.checkpoint_target(operation, member, target, lock_key, owner)
                        before_delete()
                        acknowledged = member.prepared.acknowledged
                        acknowledged.update(self.invalidator.submit_visible(query, check=check, acknowledged=acknowledged))
                    member.steps = iter(finish_steps(self.store, self.invalidator, member.prepared, resolved=resolved,
                                                     check=check, fenced_inventory=True))

                pending = run_phase(prepared, resolve)
                # A stale index replica pauses only its own document. Other members can
                # finish while it refreshes, and all outstanding reads share one sleep.
                def advance(member):
                    check()
                    interval = next(member.steps, None)
                    if interval is None:
                        complete_prepared(member)
                        member.steps = None
                    else:
                        intervals.append(interval)

                while pending:
                    intervals = []
                    pending = [member for member in run_phase(pending, advance) if member.steps is not None]
                    if pending:
                        report_progress('waiting_for_search')
                        yield self.monotonic() + min(intervals)
                return failure

            for batch in batches:
                if failure := (yield from delete_batch(batch, descendants=True)):
                    url, reason = failure
                    raise DeletionConflict(f'The parent was kept because {url} could not be deleted. {reason}')
            if total and total > 1:
                parent.completion_message = 'Deleted the selected item and all documents under it.'
            if shared_content_kept:
                parent.completion_message = (
                    'Removed the selected dashboard entries. Shared content is still available through other entries.'
                )
            yield from delete_batch(members)
        except WorkerTimeExhausted:
            raise
        except Exception as exc:
            self.fail_operation(operation, owner, exc)
        if group:
            self.finalize_group(op_key, self.read(self.operations, op_key))

    def fail_operation(self, operation, owner, exc):
        message = self.error_message(exc, operation.id)
        for member in operation.members:
            self.fail(operation.key, member, owner, message)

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
        fields = ('item_url', *BRANCH_GENERATION, 'delete_status', 'delete_deadline', 'delete_recovery_until')
        pages = self.ddb.get_paginator('scan').paginate(TableName=self.documents, ConsistentRead=True,
                                                        ProjectionExpression=', '.join(fields))
        for page in pages:
            check()
            yield from map(native, page.get('Items', ()))

    def active_writers(self, check, *, source=None):
        condition = ('(begins_with(PK, :writer) OR begins_with(PK, :run)) AND expires_at > :now '
                     'AND attribute_not_exists(closed_at)')
        values = {':writer': string('writer#'), ':run': string('scraper-run#'), ':now': number(self.clock())}
        if source:
            condition += ' AND (attribute_not_exists(scope_safe) OR scope_safe = :unsafe OR contains(source_keys, :key))'
            values.update({':unsafe': {'BOOL': False}, ':key': string(source)})
        else:
            condition = ('(' + condition + ') OR (begins_with(PK, :source) AND '
                         'attribute_exists(delete_owner) AND delete_until > :now)')
            values[':source'] = string(SOURCE_DELETE_PREFIX)
        pages = self.ddb.get_paginator('scan').paginate(
            TableName=self.locks, ConsistentRead=True, ProjectionExpression='PK',
            FilterExpression=condition, ExpressionAttributeValues=values,
        )
        for page in pages:
            check()
            if page.get('Items'):
                return True
        return False

    def lock_condition(self, lock_key, owner):
        expiry = 'delete_until' if lock_key['PK']['S'].startswith(SOURCE_DELETE_PREFIX) else 'expires_at'
        return {'ConditionCheck': {'TableName': self.locks, 'Key': lock_key,
                                   'ConditionExpression': f'delete_owner = :owner AND {expiry} > :now',
                                   'ExpressionAttributeValues': {':owner': string(owner), ':now': number(self.clock())}}}

    def operation_update(self, op_key, member, owner, expression, required, values):
        # Old singleton operations store member state at the top level. Groups use a
        # stable list slot, so each transaction updates only its member's state.
        return {'TableName': self.operations, 'Key': op_key,
                'UpdateExpression': expression.replace('@', member.path),
                'ConditionExpression': 'lease_owner = :owner AND ' + required.replace('@', member.path),
                'ExpressionAttributeNames': {'#s': 'status'},
                'ExpressionAttributeValues': {**values, ':owner': string(owner)}}

    def set_progress(self, op_key, owner, phase, total, removed):
        progress = {'phase': string(phase)}
        if total is not None:
            progress.update(total=number(total), removed=number(removed))
        try:
            self.ddb.update_item(
                TableName=self.operations, Key=op_key, UpdateExpression='SET #progress = :progress',
                ConditionExpression='lease_owner = :owner AND #s = :active AND deadline > :now',
                ExpressionAttributeNames={'#s': 'status', '#progress': 'progress'},
                ExpressionAttributeValues={':owner': string(owner), ':active': string('deleting'),
                                           ':now': number(self.clock()), ':progress': {'M': progress}},
            )
        except self.ddb.exceptions.ConditionalCheckFailedException:
            return
        except (ClientError, BotoCoreError):
            log.warning('Could not report progress for deletion %s', op_key['operation_id']['S'], exc_info=True)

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
        fields = BRANCH_GENERATION if 'confirmed_revision' in member.data else GENERATION
        names, values, where = conditions(member.generation, fields)
        terminal = {':done': string('deleted'), ':active': string('deleting')}
        message = member.completion_message or (VERIFIED_EMPTY_MESSAGE if empty_confirmed else '')
        if message:
            terminal[':message'] = string(message)
        expr = 'SET @#s = :done' + (', @message = :message' if message else ' REMOVE @message')
        op = self.operation_update(op_key, member, owner, expr, '@#s = :active', terminal)
        self.ddb.transact_write_items(TransactItems=[
            self.lock_condition(lock_key, owner),
            {'Delete': {'TableName': self.documents, 'Key': member.doc_key,
                        'ConditionExpression': 'delete_operation_id = :operation AND ' + where,
                        'ExpressionAttributeNames': names,
                        'ExpressionAttributeValues': {**values, ':operation': op_key['operation_id']}}},
            {'Update': op},
        ])

    def complete_descendant(self, member, operation, lock_key, owner):
        names, values, where = conditions(member.generation, BRANCH_GENERATION)
        request = {'TableName': self.documents, 'Key': member.doc_key,
                   'ConditionExpression': 'attribute_exists(item_url) AND ' + where, 'ExpressionAttributeNames': names}
        if values:
            request['ExpressionAttributeValues'] = values
        checkpoint = self.target_checkpoint(operation, member)
        try:
            self.ddb.transact_write_items(TransactItems=[
                self.lock_condition(lock_key, owner), {'Delete': request},
                {'Update': {'TableName': self.locks, 'Key': checkpoint,
                            'UpdateExpression': 'SET verified = :verified, expires_at = :expiry',
                            'ConditionExpression': 'attribute_not_exists(verified)',
                            'ExpressionAttributeValues': {':verified': {'BOOL': True},
                                                          ':expiry': number(operation.recovery_until)}}},
            ])
        except (BotoCoreError, ClientError):
            if not self.read(self.locks, checkpoint).get('verified'):
                raise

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
                          locks=os.environ['LOCK_TABLE'], store=store, invalidator=invalidator,
                          queue_index=os.environ.get('DELETION_QUEUE_INDEX'),
                          source_scopes=os.environ.get('SOURCE_SCOPED_DELETION') == 'enabled')
    if event.get('resume_abandoned') is True:
        worker.resume_abandoned(context)
        return
    for record in event['Records']:
        if record['eventName'] == 'INSERT':
            worker.run(record['dynamodb']['Keys']['operation_id']['S'], context)
