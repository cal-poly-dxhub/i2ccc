"""Durable dashboard deletion queued by an insert in the operations table."""
import hashlib
import json
import logging
import os
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field

import boto3
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
from botocore.exceptions import BotoCoreError, ClientError

from ..downloader.commit import store_keys_for_url
from .deletion import DeletionConflict, DeletionNeedsRepair, document_deletion_steps, processed_prefixes
from .documents import INGESTION_CONTENT_REVISION, INGESTION_REVISION, ROOT
from .invalidate import VISIBILITY_DELAY, IngestInvalidator, opensearch_client, wait_for_visibility
from .s3store import S3Store, read_json, write_json
from .deletion_gate import (ITEM_PREFIX, ROUTE_LIFETIME, WRITER_PREFIX, DeletionInProgress, WriteScope,
                            cancellation_codes, condition_check, identity_ids, idle_expression, item_id, lock_key,
                            number, owning_root, route_revision, string)

log = logging.getLogger(__name__)
GENERATION = ('run_id', 'crawl_ts', 'updated_at', 'list_key', 'root_url', 'item_status')
BRANCH_GENERATION = (*GENERATION, 'parent_url', 'store_key', 'content_sha256', 'source_version')
CONFIRMED_GENERATION = ('item_url', *BRANCH_GENERATION)
LEASE_GRACE = 120
RECOVERY_SECONDS = 3600
RECOVERY_RETRY_SECONDS = 60
MIN_REMAINING_MS = 20_000
PROGRESS_UPDATE_INTERVAL = 2.0
QUEUE_POLL_INTERVAL = 5.0
MAX_COALESCED_OPERATIONS = 4
WRITER_DRAIN_SECONDS = 15
WRITER_POLL_SECONDS = 2
CUTOFF_FIELDS = ('cutoff_ms', 'subtree_cutoff_ms')
EMPTY_SEARCH_MESSAGE = 'No passages found for this document yet. We’ll check again shortly.'
VERIFIED_EMPTY_MESSAGE = 'Deleted. No indexed passages were found.'
STORAGE_CHANGED_MESSAGE = 'Stored content changed before deletion could finish. Refresh and try again.'


class WorkerTimeExhausted(TimeoutError):
    pass


class StorageLeaseBusy(DeletionConflict):
    pass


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
    url: str
    revision: str
    revision_fields: tuple[str, ...]
    path: str = ''
    root_url: str | None = None
    generation: dict = field(default_factory=dict)
    completion_message: str = ''

    @property
    def doc_key(self):
        return {'item_url': string(self.url)}

    @classmethod
    def reserved(cls, data, path=''):
        if 'confirmed_revision' in data:
            revision, fields = data['confirmed_revision']['S'], CONFIRMED_GENERATION
        else:
            fields = GENERATION
            if 'generation_hash' in data:
                revision = data['generation_hash']['S']
            else:
                revision = generation_hash((data.get('branch_generation') or data['generation'])['M'])
        return cls(data['url']['S'], revision, fields, path, data.get('root_url', {}).get('S'))

    def matches(self, row):
        self.generation = {name: row[name] for name in self.revision_fields if name in row}
        return bool(row) and generation_hash(self.generation) == self.revision


@dataclass
class Operation:
    key: dict
    members: list[Member]
    group: bool
    branch: bool
    recovery_until: int
    recovering: bool
    plan_key: str

    @property
    def id(self):
        return self.key['operation_id']['S']


@dataclass
class StorageLease:
    key: dict
    owner: str
    turn: str
    deadline: dict
    recovery_until: int
    branch: bool
    visibility_deadline: float
    check: Callable[..., None]
    routes: dict[str, dict] = field(default_factory=dict)
    armed: set[str] = field(default_factory=set)

    @property
    def cutoff_fields(self):
        return CUTOFF_FIELDS if self.branch else CUTOFF_FIELDS[:1]


@dataclass
class WriterCheck:
    lease: StorageLease
    after_routing: bool


@dataclass
class DeletionProgress:
    publish: Callable[[str, int | None, int], None]
    clock: Callable[[], float]
    phase: str = 'preparing'
    total: int | None = None
    removed: int = 0
    last_progress: tuple[str, int | None, int] = ('preparing', None, 0)
    last_report_at: float = 0.0

    def report(self, phase=None):
        if phase is not None:
            self.phase = phase
        progress = (self.phase, self.total, self.removed)
        if progress == self.last_progress:
            return
        now = self.clock()
        # Report phase changes immediately and coalesce count updates for large branches.
        if progress[:2] == self.last_progress[:2] and now - self.last_report_at < PROGRESS_UPDATE_INTERVAL:
            return
        self.publish(*progress)
        self.last_progress, self.last_report_at = progress, now


@dataclass
class DeletionWork:
    operation: Operation
    lease: StorageLease
    rows: dict
    inventory: set[str]
    aliases: dict[str, str]
    branch_alias_keys: frozenset[str]
    progress: DeletionProgress
    history_rebuilt: bool


@dataclass
class SelectionInventory:
    rows: dict[str, dict]
    processed: set[str]
    history_rebuilt: bool


class DeleteWorker:
    def __init__(self, ddb, *, documents, operations, locks, store, invalidator,
                 queue_index=None, clock=time.time, monotonic=time.monotonic, sleep=time.sleep):
        self.ddb = ddb
        self.documents, self.operations, self.locks = documents, operations, locks
        self.store, self.invalidator, self.clock = store, invalidator, clock
        self.monotonic, self.sleep = monotonic, sleep
        self.queue_index = queue_index

    def read(self, table, key):
        return self.ddb.get_item(TableName=table, Key=key, ConsistentRead=True).get('Item', {})

    def claim(self, operation, owner, deadline):
        """Give the job and every still-owned row the same execution deadline atomically."""
        assignments = ['#s = :active', 'lease_owner = :owner', 'deadline = :deadline',
                       'recovery_until = :recover', '#progress = if_not_exists(#progress, :progress)']
        assignments.extend(member.path + '#s = :active' for member in operation.members if member.path)
        condition = '#s = :prior AND deadline > :now'
        prior = 'queued'
        if operation.recovering:
            condition = '#s = :prior AND deadline <= :now AND recovery_until > :now'
            prior = 'deleting'
        return self._update_reservations(operation, owner, deadline, {
            'UpdateExpression': 'SET ' + ', '.join(assignments),
            'ConditionExpression': condition,
            'ExpressionAttributeNames': {'#s': 'status', '#progress': 'progress'},
            'ExpressionAttributeValues': {':prior': string(prior), ':recover': number(operation.recovery_until),
                                          ':now': number(self.clock()),
                                          ':progress': {'M': {'phase': string('preparing')}}},
        })

    def defer_recovery(self, operation, owner):
        retry_at = number(min(self.clock() + RECOVERY_RETRY_SECONDS, operation.recovery_until))
        self._update_reservations(operation, owner, retry_at, {
            'UpdateExpression': 'SET deadline = :deadline',
            'ConditionExpression': '#s = :active AND lease_owner = :owner',
            'ExpressionAttributeNames': {'#s': 'status'},
            'ExpressionAttributeValues': {},
        })

    def _update_reservations(self, operation, owner, deadline, update):
        op_key, members = operation.key, operation.members
        job_values = update['ExpressionAttributeValues']
        job_values.update({':active': string('deleting'), ':owner': string(owner), ':deadline': deadline})
        job_update = {'TableName': self.operations, 'Key': op_key, **update}
        reserved = members
        for attempt in range(3):
            if ':now' in job_values:
                job_values[':now'] = number(self.clock())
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
                if ':prior' in job_values:
                    expires = int(job.get('deadline', {}).get('N', '0'))
                    if job.get('status') != job_values[':prior'] or (expires <= self.clock()) != operation.recovering:
                        return False
                elif job.get('status') != job_values[':active'] or job.get('lease_owner') != job_values[':owner']:
                    return False
                reasons = exc.response.get('CancellationReasons', [])
                if reasons and reasons[0].get('Code') == 'ConditionalCheckFailed':
                    return False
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
            members = [Member.reserved(entry['M'], f'members[{i}].') for i, entry in enumerate(job['members']['L'])
                       if entry['M']['status']['S'] in ('queued', 'deleting')]
            if not members and recovering:
                self.finalize_group(op_key, job)
                return None
        else:
            members = [Member.reserved(job)]
        return Operation(op_key, members, group=group, branch='branch_generation' in job,
                         recovery_until=recovery_until if recovering else int(now) + RECOVERY_SECONDS,
                         recovering=recovering, plan_key=job.get('branch_plan', {}).get('S', ''))

    def queued_keys(self):
        return self.ddb.query(
            TableName=self.operations, IndexName=self.queue_index,
            KeyConditionExpression='#s = :queued AND deadline > :now',
            ExpressionAttributeNames={'#s': 'status'},
            ExpressionAttributeValues={':queued': string('queued'), ':now': number(self.clock())},
            ProjectionExpression='operation_id', Limit=2 * MAX_COALESCED_OPERATIONS,
        )['Items']

    def resume_abandoned(self, context):
        if not self.queue_index:
            return
        now = int(self.clock())
        for state, condition, times in (
            ('deleting', 'deadline BETWEEN :first AND :now', {':first': number(now - RECOVERY_SECONDS)}),
            ('queued', 'deadline > :now', {}),
        ):
            pages = self.ddb.get_paginator('query').paginate(
                TableName=self.operations, IndexName=self.queue_index,
                KeyConditionExpression='#s = :state AND ' + condition,
                ExpressionAttributeNames={'#s': 'status'},
                ExpressionAttributeValues={':state': string(state), ':now': number(now), **times},
                ProjectionExpression='operation_id',
                PaginationConfig={'PageSize': 8},
            )
            for page in pages:
                if context.get_remaining_time_in_millis() < MIN_REMAINING_MS:
                    return
                self.run_many((key['operation_id']['S'] for key in page['Items']), context)

    @staticmethod
    def check_time(context):
        if context.get_remaining_time_in_millis() < MIN_REMAINING_MS:
            raise WorkerTimeExhausted('The cleanup worker reached its time limit')

    @contextmanager
    def storage_lease(self, operation, member, context, deadline):
        owner = context.aws_request_id
        scope = WriteScope(self.ddb, self.documents)
        try:
            scope.subject(member.url)
        except DeletionInProgress as exc:
            raise DeletionConflict(str(exc)) from exc
        key = lock_key(item_id(member.url))
        turn = operation.id
        self.acquire_item(key, owner, deadline, operation, scope)
        next_owner_check = 0.0

        def check(*, force=False):
            nonlocal next_owner_check
            self.check_time(context)
            now = self.clock()
            if force or now >= next_owner_check:
                item = self.read(self.locks, key)
                if item.get('delete_owner') != string(owner) or int(item['delete_until']['N']) <= now:
                    raise RuntimeError('Deletion no longer owns the item lease')
                next_owner_check = now + 2

        lease = StorageLease(key, owner, turn, deadline, operation.recovery_until, operation.branch, 0, check)
        try:
            check()
            yield lease
        finally:
            item = self.read(self.locks, key)
            if item.get('delete_owner') == string(owner):
                recovering = ('delete_recovery_until' in item and self.member_pending(operation, member))
                self.release_lease(lease, recovering=recovering)

    def member_pending(self, operation, member):
        job = self.read(self.operations, operation.key)
        if job.get('status') != string('deleting'):
            return False
        if not operation.group:
            return True
        return any(entry['M']['url'] == string(member.url) and entry['M']['status'] == string('deleting')
                   for entry in job['members']['L'])

    def acquire_item(self, key, owner, deadline, operation, scope):
        # A withdrawn owner can be replaced by the worker resuming this operation.
        condition = (idle_expression() + ' OR ((attribute_not_exists(delete_owner) OR delete_until <= :now) '
                     'AND delete_turn = :turn)')
        values = {':now': number(self.clock()), ':owner': string(owner), ':turn': string(operation.id),
                  ':deadline': deadline, ':expires': number(max(int(deadline['N']), operation.recovery_until))}
        ancestors = scope.ancestors - scope.subjects
        if ancestors:
            expression = ', delete_ancestors = :ancestors'
            values[':ancestors'] = {'SS': sorted(ancestors)}
            remove = []
        else:
            expression = ''
            remove = ['delete_ancestors']
        if operation.branch:
            expression += ', branch_delete = :branch'
            values[':branch'] = {'BOOL': True}
        else:
            remove.append('branch_delete')
        update = ('SET delete_owner = :owner, delete_turn = :turn, delete_until = :deadline, expires_at = :expires'
                  + expression + (' REMOVE ' + ', '.join(remove) if remove else ''))
        actions = [*scope.documents_checks(), *[
            condition_check(self.locks, lock_key(ancestor), idle_expression(subtree_only=True),
                            {':now': values[':now']}) for ancestor in sorted(ancestors)
        ], {'Update': {'TableName': self.locks, 'Key': key, 'ConditionExpression': condition,
                        'UpdateExpression': update, 'ExpressionAttributeValues': values}}]
        try:
            self.ddb.transact_write_items(TransactItems=actions)
        except self.ddb.exceptions.TransactionCanceledException as exc:
            if cancellation_codes(exc) <= {'ConditionalCheckFailed', 'TransactionConflict'}:
                raise StorageLeaseBusy('This item or an ancestor has a deletion in progress. Retrying shortly.') from exc
            raise

    def release_lease(self, lease, *, recovering):
        try:
            values = {':owner': string(lease.owner)}
            if recovering:
                self.ddb.update_item(TableName=self.locks, Key=lease.key,
                                     UpdateExpression='REMOVE delete_owner, delete_until',
                                     ConditionExpression='delete_owner = :owner', ExpressionAttributeValues=values)
                return
            self.ddb.delete_item(TableName=self.locks, Key=lease.key, ConditionExpression='delete_owner = :owner',
                                 ExpressionAttributeValues=values)
        except self.ddb.exceptions.ConditionalCheckFailedException:
            return
        # A crash before these updates leaves the bounded recovery cutoffs in place.
        now = int(self.clock() * 1000)
        for identity in lease.armed:
            route = lease.routes[identity]
            values = {':version': route['route_version'], ':next_version': string(uuid.uuid4().hex)}
            assignments = ['route_version = :next_version']
            for field in lease.cutoff_fields:
                prior = int(route[f'prior_{field}']['N'])
                values[f':{field}'] = number(max(now, prior))
                assignments.append(f'{field} = :{field}')
            try:
                self.ddb.update_item(TableName=self.locks, Key=lock_key(identity),
                                     UpdateExpression='SET ' + ', '.join(assignments),
                                     ConditionExpression='route_version = :version', ExpressionAttributeValues=values)
            except self.ddb.exceptions.ConditionalCheckFailedException:
                pass

    def routes_for_row(self, row):
        url = row['item_url']
        return identity_ids(url, (*store_keys_for_url(url), row.get('store_key')))

    def route_targets(self, lease, identities):
        desired = sorted(identities - lease.routes.keys())
        for offset in range(0, len(desired), 25):
            lease.check()
            batch = desired[offset:offset + 25]
            previous = {identity: self.read(self.locks, lock_key(identity)) for identity in batch}
            now = int(self.clock())
            routed = defaultdict(set)
            puts, installed = [], {}
            for identity, route in previous.items():
                condition, values = route_revision(route)
                if route and route['lease_key'] != lease.key['PK']:
                    routed[route['lease_key']['S']].add(route['lease_turn']['S'])
                cutoffs = {}
                live = route and int(route['expires_at']['N']) > now
                same_turn = route.get('lease_key') == lease.key['PK'] and route.get('lease_turn') == string(lease.turn)
                for field in CUTOFF_FIELDS:
                    current = route.get(field) if live else None
                    if current is not None:
                        cutoffs[field] = current
                    prior_field = f'prior_{field}'
                    # Releasing this turn can shorten its own recovery cutoff while
                    # retaining any cutoff inherited from a different operation.
                    prior = route.get(prior_field, current) if live and same_turn else current
                    cutoffs[prior_field] = prior if prior is not None else number(0)
                item = {**lock_key(identity), **cutoffs, 'route_version': string(uuid.uuid4().hex),
                        'lease_key': lease.key['PK'], 'lease_turn': string(lease.turn),
                        'subtree': {'BOOL': lease.branch},
                        'expires_at': number(max(int(lease.deadline['N']), now) + ROUTE_LIFETIME)}
                put = {'TableName': self.locks, 'Item': item, 'ConditionExpression': condition}
                if values:
                    put['ExpressionAttributeValues'] = values
                puts.append({'Put': put})
                installed[identity] = item
            checks = []
            for other, turns in routed.items():
                values = {':now': number(now)}
                for i, turn in enumerate(sorted(turns)):
                    values[f':turn{i}'] = string(turn)
                condition = idle_expression() + ' OR (' + ' AND '.join(
                    f'delete_turn <> :turn{i}' for i in range(len(turns))) + ')'
                checks.append(condition_check(self.locks, lock_key(other), condition, values))
            try:
                self.ddb.transact_write_items(TransactItems=[self.lock_condition(lease.key, lease.owner), *checks, *puts])
            except self.ddb.exceptions.TransactionCanceledException as exc:
                if cancellation_codes(exc) <= {'ConditionalCheckFailed', 'TransactionConflict'}:
                    raise StorageLeaseBusy('Shared storage is still being changed. Retrying shortly.') from exc
                raise
            lease.routes.update(installed)

    def arm_cutoff(self, lease, identities):
        pending = identities - lease.armed
        if not pending <= lease.routes.keys():
            raise DeletionConflict(STORAGE_CHANGED_MESSAGE)
        identities = sorted(pending)
        deadline_ms = max(int(lease.deadline['N']), lease.recovery_until) * 1000
        for offset in range(0, len(identities), 25):
            lease.check()
            batch = identities[offset:offset + 25]
            updates = []
            for identity in batch:
                route = lease.routes[identity]
                values = {':version': route['route_version']}
                assignments = []
                for field in lease.cutoff_fields:
                    cutoff = int(route.get(field, {}).get('N', 0))
                    values[f':{field}'] = number(max(deadline_ms, cutoff))
                    assignments.append(f'{field} = :{field}')
                updates.append({'Update': {'TableName': self.locks, 'Key': lock_key(identity),
                                            'UpdateExpression': 'SET ' + ', '.join(assignments),
                                            'ConditionExpression': 'route_version = :version',
                                            'ExpressionAttributeValues': values}})
            hold = self.lock_condition(lease.key, lease.owner)['ConditionCheck']
            hold['UpdateExpression'] = 'SET delete_recovery_until = :recovery'
            hold['ExpressionAttributeValues'][':recovery'] = number(lease.recovery_until)
            self.ddb.transact_write_items(TransactItems=[{'Update': hold}, *updates])
            lease.armed.update(batch)

    def active_conflicts(self, leases: list[StorageLease], context) -> list[bool]:
        now = int(self.clock())
        subjects = {lease.key['PK']['S']: lease for lease in leases}
        conflicting = set()
        pages = self.ddb.get_paginator('scan').paginate(
            TableName=self.locks, ConsistentRead=True,
            ProjectionExpression='PK, writer_subjects, writer_ancestors, writer_identities, '
                                 'writer_ancestor_identities, delete_ancestors, source_keys',
            FilterExpression='(begins_with(PK, :writer) AND expires_at > :now) OR '
                             '(begins_with(PK, :item) AND (delete_until > :now OR delete_recovery_until > :now))',
            ExpressionAttributeValues={':writer': string(WRITER_PREFIX), ':item': string(ITEM_PREFIX), ':now': number(now)},
        )
        for page in pages:
            self.check_time(context)
            for entry in page.get('Items', ()):
                if entry['PK']['S'].startswith(ITEM_PREFIX):
                    ancestors = entry.get('delete_ancestors', {}).get('SS', ())
                    conflicting.update(
                        subject for subject in ancestors if subject in subjects and subjects[subject].branch
                    )
                    continue
                writer_subjects = set(entry.get('writer_subjects', {}).get('SS', ()))
                writer_ancestors = set(entry.get('writer_ancestors', {}).get('SS', ()))
                identities = set(entry.get('writer_identities', {}).get('SS', ()))
                identities.update(identity_ids(store_keys=entry.get('source_keys', {}).get('SS', ())))
                ancestor_identities = entry.get('writer_ancestor_identities', {}).get('SS', ())
                conflicting.update(
                    subject for subject, lease in subjects.items()
                    if subject in writer_subjects or not lease.routes.keys().isdisjoint(identities)
                    or (lease.branch and (subject in writer_ancestors
                                         or not lease.routes.keys().isdisjoint(ancestor_identities)))
                )
            if len(conflicting) == len(subjects):
                break
        return [lease.key['PK']['S'] in conflicting for lease in leases]

    def run(self, operation_id, context):
        self.run_many((operation_id,), context)

    def run_many(self, operation_ids, context):
        owner = context.aws_request_id
        deadline = number(self.clock() + context.get_remaining_time_in_millis() / 1000 + LEASE_GRACE)
        active, pending = {}, []
        try:
            for operation_id in operation_ids:
                self.check_time(context)
                operation = self.queued_operation({'operation_id': string(operation_id)}, replay=True)
                if operation and self.claim(operation, owner, deadline):
                    active[operation.id] = operation
                    pending.append((self.monotonic(), operation, self.delete_operation(operation, context, deadline)))
            self.run_jobs(context, deadline, active, pending)
        except WorkerTimeExhausted:
            return
        finally:
            for _, _, steps in pending:
                steps.close()

    def run_jobs(self, context, deadline, active, pending):
        owner = context.aws_request_id
        slots = max(0, MAX_COALESCED_OPERATIONS - len(active)) if self.queue_index else 0
        next_poll = self.monotonic()
        while pending:
            self.check_time(context)
            if context.get_remaining_time_in_millis() < VISIBILITY_DELAY * 1000 + MIN_REMAINING_MS:
                slots = 0
            waiting = []
            for ready_at, op, steps in pending:
                if ready_at <= self.monotonic():
                    ready_at = next(steps, None)
                if ready_at is None:
                    del active[op.id]
                else:
                    waiting.append((ready_at, op, steps))
            pending[:] = waiting
            if pending and slots and self.monotonic() >= next_poll:
                next_poll = self.monotonic() + QUEUE_POLL_INTERVAL
                try:
                    for key in self.queued_keys():
                        if key['operation_id']['S'] in active:
                            continue
                        candidate = self.queued_operation(key)
                        if candidate and self.claim(candidate, owner, deadline):
                            active[candidate.id] = candidate
                            pending.append((self.monotonic(), candidate, self.delete_operation(candidate, context, deadline)))
                            slots -= 1
                            if not slots:
                                break
                except (BotoCoreError, ClientError) as exc:
                    code = exc.response['Error']['Code'] if isinstance(exc, ClientError) else type(exc).__name__
                    log.warning('Could not pick up additional queued deletions (%s). Retrying on the next poll.', code)

            if pending:
                wake_at = min(ready_at for ready_at, _, _ in pending)
                if slots:
                    wake_at = min(wake_at, next_poll)
                wait_for_visibility(max(0, wake_at - self.monotonic()), check=lambda: self.check_time(context),
                                    clock=self.monotonic, sleep=self.sleep)

    def branch_members(self, operation, lease, layers, rows, plan, removed):
        lock_key, owner, check = lease.key, lease.owner, lease.check
        live_urls = {row['item_url'] for layer in layers for row in layer}
        if plan is not None:
            lock_update = self.lock_condition(lock_key, owner)['ConditionCheck']
            lock_update['ExpressionAttributeValues'][':recover'] = number(operation.recovery_until)
            self.ddb.update_item(**lock_update, UpdateExpression='SET delete_recovery_until = :recover')
        else:
            plan = [[{'url': row['item_url'], 'generation': branch_generation(row)} for row in layer]
                    for layer in layers]
            key = f'{self.store.prefix}.runs/.deletions/{operation.id}/{owner}.json'
            check()
            write_json(self.store.client, self.store.metadata_bucket, key, plan)
            self.ddb.transact_write_items(TransactItems=[
                {'Update': {**self.lock_condition(lock_key, owner)['ConditionCheck'],
                            'UpdateExpression': 'SET delete_recovery_until = :recover',
                            'ExpressionAttributeValues': {':owner': string(owner), ':now': number(self.clock()),
                                                          ':recover': number(operation.recovery_until)}}},
                {'Update': {'TableName': self.operations, 'Key': operation.key,
                            'UpdateExpression': 'SET branch_plan = :plan',
                            'ConditionExpression': 'lease_owner = :owner AND attribute_not_exists(branch_plan)',
                            'ExpressionAttributeValues': {':owner': string(owner), ':plan': string(key)}}},
            ])
        planned = {target['url'] for layer in plan for target in layer}
        changed = 'The branch changed before deletion could finish. Review the remaining documents and try again.'
        if live_urls - planned:
            raise DeletionConflict(changed)
        pending = []
        for layer in plan:
            batch = []
            for target in layer:
                check()
                url, generation = target['url'], target['generation']
                member = Member(url, generation_hash(generation), BRANCH_GENERATION)
                if url in removed:
                    if url in rows:
                        raise DeletionConflict(changed)
                else:
                    row = rows.get(url)
                    if not row or url not in live_urls or branch_generation(row) != generation:
                        raise DeletionConflict(changed)
                    batch.append(member)
            if batch:
                pending.append(batch)
        return pending

    def removed_descendants(self, operation, plan, check):
        """Recover the storage and URL identities of descendants already verified absent."""
        removed = {}
        for layer in plan:
            for target in layer:
                check()
                url = target['url']
                checkpoint = self.read(self.locks, self.target_checkpoint(operation, url))
                if checkpoint.get('verified') == {'BOOL': True}:
                    saved_key = target['generation'].get('store_key', {}).get('S')
                    checkpoint_key = checkpoint.get('store_key', {}).get('S')
                    removed[url] = identity_ids(url, (*store_keys_for_url(url), saved_key, checkpoint_key))
        return removed

    @staticmethod
    def target_checkpoint(operation, url):
        digest = hashlib.sha256(url.encode()).hexdigest()
        return {'PK': string(f'delete-target#{operation.id}#{digest}')}

    def checkpoint_target(self, operation, member, target, lock_key, owner):
        key = self.target_checkpoint(operation, member.url)
        previous = self.read(self.locks, key)
        etag = string(target.record.etag if target.record else '')
        store_key = string(target.key)
        journalled = target.record is not None and target.record.index_journal_since_creation is True
        proof = {'index_journal_since_creation': {'BOOL': True}} if journalled else {}
        item = {**key, **proof, 'expires_at': number(operation.recovery_until),
                'store_key': store_key, 'record_etag': etag}
        request = {'TableName': self.locks, 'ConditionExpression': 'attribute_not_exists(PK)', 'Item': item}
        if 'store_key' in previous:
            if previous['store_key'] != store_key or (target.record and previous['record_etag'] != etag):
                raise DeletionConflict(STORAGE_CHANGED_MESSAGE)
            if not proof or previous.get('index_journal_since_creation') == proof['index_journal_since_creation']:
                return
            request.update(ConditionExpression='store_key = :key AND record_etag = :etag',
                           ExpressionAttributeValues={':key': store_key, ':etag': etag})
        self.ddb.transact_write_items(TransactItems=[self.lock_condition(lock_key, owner), {'Put': request}])

    def delete_operation(self, operation, context, deadline):
        owner = context.aws_request_id
        progress = DeletionProgress(
            lambda phase, total, removed: self.set_progress(operation.key, owner, phase, total, removed),
            self.monotonic,
        )
        busy = []
        pending = [(self.monotonic(), self.delete_selection(operation, member, context, deadline, progress, busy))
                   for member in operation.members]
        try:
            while pending:
                waiting, prepared = [], []
                writer_checks = defaultdict(list)
                for request, steps in pending:
                    if isinstance(request, (int, float)) and request <= self.monotonic():
                        request = next(steps, None)
                    if isinstance(request, WriterCheck):
                        writer_checks[request.after_routing].append((request.lease, steps))
                    elif isinstance(request, Member):
                        prepared.append((request, steps))
                    elif request is not None:
                        waiting.append((request, steps))
                for checks in writer_checks.values():
                    waiting.extend(self._resume_after_scan(
                        checks, lambda leases: self.active_conflicts(leases, context),
                    ))
                if prepared:
                    waiting.extend(self._resume_after_scan(
                        prepared, lambda members: self._selection_inventories(members, context),
                    ))
                pending = waiting
                if pending and all(isinstance(request, (int, float)) for request, _ in pending):
                    yield min(ready_at for ready_at, _ in pending)
        finally:
            for _, steps in pending:
                steps.close()
        if busy:
            self.defer_recovery(operation, owner)
        if operation.group:
            self.finalize_group(operation.key, self.read(self.operations, operation.key))

    @staticmethod
    def _resume_after_scan(pending, scan):
        try:
            results = scan([target for target, _ in pending])
        except WorkerTimeExhausted:
            raise
        except Exception as exc:
            for _, steps in pending:
                try:
                    steps.throw(exc)
                except StopIteration:
                    pass
            return
        for (_, steps), result in zip(pending, results, strict=True):
            try:
                request = steps.send(result)
            except StopIteration:
                continue
            yield request, steps

    def _selection_inventories(self, members, context):
        def check():
            self.check_time(context)

        rows = self._selection_rows(members, check)
        processed = self.processed_inventory(members, check)
        history_rebuilt = self.invalidator.index_history_rebuilt(check=check)
        return [SelectionInventory(rows[member.url], processed, history_rebuilt) for member in members]

    def _selection_rows(self, members, check):
        selected = {member.url: {} for member in members}
        roots = {member.url for member in members if member.root_url is None}
        by_storage = defaultdict(set)
        for member in members:
            for key in store_keys_for_url(member.url):
                by_storage[key].add(member.url)
        for row in self.rows(check):
            url, root = row['item_url'], row.get('root_url')
            related = {member_url for key in store_keys_for_url(url) for member_url in by_storage.get(key, ())}
            if url in selected:
                related.add(url)
            if root in roots:
                related.add(root)
            for member_url in related:
                selected[member_url][url] = row
        return selected

    def delete_selection(self, operation, member, context, deadline, progress, busy):
        owner = context.aws_request_id
        try:
            with self.storage_lease(operation, member, context, deadline) as lease:
                try:
                    plan, removed = yield from self.fence_selection(operation, member, lease)
                    shared = None
                    if operation.group:
                        shared = yield member
                    yield from self._wait_under_lease(
                        lease, self.prepare_selection(operation, member, lease, progress, plan, removed, shared),
                    )
                except (WorkerTimeExhausted, StorageLeaseBusy):
                    raise
                except Exception as exc:
                    self.fail(operation.key, member, owner, self.error_message(exc, operation.id))
        except WorkerTimeExhausted:
            raise
        except StorageLeaseBusy as exc:
            if self.clock() + RECOVERY_RETRY_SECONDS < operation.recovery_until:
                busy.append(member)
                self.set_busy_message(operation, member, owner, str(exc))
            else:
                self.fail(operation.key, member, owner, str(exc))
        except Exception as exc:
            self.fail(operation.key, member, owner, self.error_message(exc, operation.id))

    def _wait_under_lease(self, lease, steps):
        while True:
            try:
                ready_at = next(steps)
            except StopIteration as outcome:
                return outcome.value
            while (now := self.monotonic()) < ready_at:
                yield min(ready_at, now + 5)
                lease.check()

    def set_busy_message(self, operation, member, owner, message):
        values = {':message': string(message), ':active': string('deleting')}
        request = self.operation_update(operation.key, member, owner, 'SET @message = :message',
                                        '@#s = :active', values)
        try:
            self.ddb.update_item(**request)
        except self.ddb.exceptions.ConditionalCheckFailedException:
            pass

    def drain_writers(self, lease, *, after_routing=False):
        until = self.monotonic() + WRITER_DRAIN_SECONDS
        request = WriterCheck(lease, after_routing)
        while True:
            conflicting = yield request
            lease.check()
            if not conflicting:
                return
            now = self.monotonic()
            if now >= until:
                raise StorageLeaseBusy('This item has a write or deletion in progress. Retrying when it finishes.')
            yield min(until, now + WRITER_POLL_SECONDS)
            lease.check()

    def fence_selection(self, operation, member, lease):
        yield from self.drain_writers(lease)
        plan, removed = None, {}
        if operation.plan_key:
            plan = read_json(self.store.client, self.store.metadata_bucket, operation.plan_key)
            removed = self.removed_descendants(operation, plan, lease.check)
            recovered_identities = set().union(*removed.values())
            self.route_targets(lease, recovered_identities)
            self.arm_cutoff(lease, recovered_identities)
        selected_row = self._member_row(operation, member, lease)
        identities = self.routes_for_row(selected_row)
        if operation.branch:
            preliminary = list(self.rows(lease.check))
            for layer in descendant_layers(selected_row, preliminary):
                for row in layer:
                    identities.update(self.routes_for_row(row))
        self.route_targets(lease, identities)
        # A write admitted before routing can touch the subject through another URL,
        # through an ancestor that moved, or through a shared storage key.
        yield from self.drain_writers(lease, after_routing=True)

        lease.visibility_deadline = self.monotonic() + VISIBILITY_DELAY
        return plan, removed

    def processed_inventory(self, members, check):
        prefixes = {prefix for member in members for key in store_keys_for_url(member.url)
                    for prefix in processed_prefixes(self.store, key)}
        return self.invalidator.processed_uris(prefixes, check=check)

    def prepare_selection(self, operation, member, lease, progress, plan, removed, shared):
        rows = shared.rows if shared is not None else {row['item_url']: row for row in self.rows(lease.check)}
        selected_row = self._member_row(operation, member, lease)
        if not self.routes_for_row(selected_row) <= lease.routes.keys():
            raise DeletionConflict(STORAGE_CHANGED_MESSAGE)
        if not operation.branch and member.root_url is None:
            children = [row for row in rows.values() if row.get('root_url') == member.url]
            if children and all(self._descendant_reserved(row) and row.get('delete_operation_id') != operation.id
                                for row in children):
                raise StorageLeaseBusy('The documents under this root are being deleted. Retrying shortly.')
            if children:
                raise DeletionConflict('Delete this crawl’s documents before deleting its root.')
        batches, aliases = [], {}
        if operation.branch:
            layers = descendant_layers(selected_row, rows.values())
            if any(not self.routes_for_row(row) <= lease.routes.keys() for layer in layers for row in layer):
                raise StorageLeaseBusy('The subtree changed during preparation. Retrying shortly.')
            if any(self._descendant_busy(row, planned=bool(operation.plan_key)) for layer in layers for row in layer):
                raise StorageLeaseBusy('A document in this subtree is being crawled or deleted. Retrying shortly.')
            batches = self.branch_members(operation, lease, layers, rows, plan, removed)
            progress.removed = len(removed)
            progress.total = 1 + progress.removed + sum(map(len, batches))
            progress.report()
            aliases, shared_content_kept = branch_aliases(selected_row, layers, rows.values(), lease.check)
            if shared_content_kept:
                member.completion_message = (
                    'Removed the selected dashboard entries. Shared content is still available through other entries.'
                )
            elif progress.total > 1:
                member.completion_message = 'Deleted the selected item and all documents under it.'
        else:
            aliases, shared_content_kept = branch_aliases(selected_row, [], rows.values(), lease.check)
            if shared_content_kept:
                member.completion_message = 'Removed the dashboard entry. Shared content is still available.'

        if shared is None:
            if batches:
                # A branch can exceed the size of a DynamoDB filter listing exact prefixes.
                prefixes = (self.store.uri(''), f's3://{self.store.bucket}/quarantine/{self.store.prefix}')
                processed = self.invalidator.processed_uris(prefixes, check=lease.check)
            else:
                processed = self.processed_inventory([member], lease.check)
            shared = SelectionInventory(rows, processed, self.invalidator.index_history_rebuilt(check=lease.check))
        work = DeletionWork(operation, lease, rows, shared.processed, aliases,
                            frozenset(aliases.values()), progress, shared.history_rebuilt)
        for batch in batches:
            if failure := (yield from self._delete_batch(work, batch, descendants=True)):
                url, reason = failure
                raise DeletionConflict(f'The parent was kept because {url} could not be deleted. {reason}')
        yield from self._delete_batch(work, [member])

    def _descendant_busy(self, row, *, planned):
        return row.get('item_status') == 'crawl_in_progress' or (not planned and self._descendant_reserved(row))

    def _descendant_reserved(self, row):
        return (row.get('delete_status') in ('queued', 'deleting')
                and max(row.get('delete_deadline', 0), row.get('delete_recovery_until', 0)) > self.clock())

    def _member_row(self, operation, member, lease, *, descendant=False):
        lease.check()
        row = self.read(self.documents, member.doc_key)
        reserved = descendant or (row.get('delete_operation_id') == operation.key['operation_id']
                                  and row.get('delete_status') == string('deleting'))
        if not member.matches(row) or not reserved:
            raise DeletionConflict('The document changed before deletion started. Refresh and try again.')
        if not descendant and owning_root(member.url, row) != (member.root_url or member.url):
            raise DeletionConflict('The document’s crawl ownership changed. Refresh and try again.')
        return native(row)

    def _delete_batch(self, work, members, *, descendants=False):
        work.progress.report('preparing')
        aliases = [member for member in members if member.url in work.aliases]
        content = [member for member in members if member.url not in work.aliases]
        # Remove selected aliases before the last selected link can remove shared content.
        for group in (aliases, content):
            pending = [(self.monotonic(), self._delete_member(work, member, descendants=descendants)) for member in group]
            failure = None
            while pending:
                waiting = []
                for ready_at, steps in pending:
                    if ready_at <= self.monotonic():
                        try:
                            ready_at = next(steps)
                        except StopIteration as outcome:
                            if outcome.value and failure is None:
                                failure = outcome.value
                            continue
                    waiting.append((ready_at, steps))
                pending = waiting
                if pending:
                    work.progress.report('waiting_for_search')
                    yield min(ready_at for ready_at, _ in pending)
            if failure:
                return failure

    def _delete_member(self, work, member, *, descendants):
        operation, lease = work.operation, work.lease
        try:
            row = self._member_row(operation, member, lease, descendant=descendants)
            empty = False
            if alias := work.aliases.get(member.url):
                if unambiguous_store_key(row) != alias:
                    raise DeletionConflict('A link to shared content changed before deletion started. Refresh and try again.')
                self.arm_cutoff(lease, self.routes_for_row(row))
            else:
                empty = yield from self._verify_member(work, member, row, descendants=descendants)

            lease.check()
            if descendants:
                self.complete_descendant(member, operation, lease.key, lease.owner)
                work.progress.removed += 1
                work.progress.report()
            else:
                self.complete(operation.key, member, lease.key, lease.owner, empty)
            if alias:
                work.rows.pop(member.url)
        except (WorkerTimeExhausted, StorageLeaseBusy):
            raise
        except Exception as exc:
            message = self.error_message(exc, operation.id)
            if descendants:
                lease.check(force=True)
                if isinstance(exc, DeletionNeedsRepair):
                    reason = f'The parent was kept because {member.url} could not be deleted. {message}'
                    raise DeletionConflict(reason) from exc
                return member.url, message
            self.fail(operation.key, member, lease.owner, message)

    def _verify_member(self, work, member, row, *, descendants):
        operation, lease = work.operation, work.lease
        if operation.recovering and self.invalidator.index_writes_table:
            checkpoint = self.read(self.locks, self.target_checkpoint(operation, member.url))
            if checkpoint.get('index_journal_since_creation') == {'BOOL': True}:
                key = checkpoint['store_key']['S']
                if row.get('store_key', key) != key:
                    raise DeletionConflict(STORAGE_CHANGED_MESSAGE)
                row = {**row, 'store_key': key, 'index_journal_since_creation': True}

        cleanup_prepared = False

        def before_delete(target):
            nonlocal cleanup_prepared
            current = self._member_row(operation, member, lease, descendant=descendants)
            identities = self.routes_for_row(row)
            if self.routes_for_row(current) != identities:
                raise DeletionConflict(STORAGE_CHANGED_MESSAGE)
            self.arm_cutoff(lease, identities)
            if target is not None and not cleanup_prepared:
                # Physical cleanup can change searchable content before a row is removed.
                self.transact_with_root_revision(lease.key, lease.owner, current.get('root_url') or member.url)
                self.invalidator.invalidate_processed_success(target.processed, check=lease.check)
                cleanup_prepared = True

        steps = document_deletion_steps(
            self.store, self.invalidator, row, other_rows=work.rows.values(), check=lease.check,
            visibility_deadline=lease.visibility_deadline, clock=self.monotonic, now=self.clock(),
            inventory=work.inventory, branch_alias_keys=work.branch_alias_keys,
            history_rebuilt=work.history_rebuilt,
            checkpoint=lambda target: self.checkpoint_target(operation, member, target, lease.key, lease.owner),
            before_delete=before_delete,
        )
        while True:
            try:
                wait = next(steps)
            except StopIteration as outcome:
                return outcome.value.empty_confirmed
            rechecking = wait.rechecking_empty and not descendants
            if rechecking:
                self.set_recheck_message(operation.key, member, lease.key, lease.owner, True)
            if wait.seconds > 0:
                yield self.monotonic() + wait.seconds
            lease.check()
            if rechecking:
                self.set_recheck_message(operation.key, member, lease.key, lease.owner, False)
            work.progress.report('verifying')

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
        fields = ('item_url', *BRANCH_GENERATION, 'delete_operation_id', 'delete_status',
                  'delete_deadline', 'delete_recovery_until')
        pages = self.ddb.get_paginator('scan').paginate(TableName=self.documents, ConsistentRead=True,
                                                        ProjectionExpression=', '.join(fields))
        for page in pages:
            check()
            yield from map(native, page.get('Items', ()))

    def lock_condition(self, lock_key, owner):
        return condition_check(self.locks, lock_key, 'delete_owner = :owner AND delete_until > :now',
                               {':owner': string(owner), ':now': number(self.clock())})

    def transact_with_root_revision(self, lock_key, owner, root_url, *actions):
        """Record a source change under the lease, retrying writes to a shared root."""
        if not root_url:
            self.ddb.transact_write_items(TransactItems=[self.lock_condition(lock_key, owner), *actions])
            return
        key = {'item_url': string(root_url)}
        values = {':root': string(ROOT)}
        revise = {'Update': {'TableName': self.documents, 'Key': key, 'ConditionExpression': 'list_key = :root',
                             'UpdateExpression': f'SET {INGESTION_REVISION} = :revision, '
                                                 f'{INGESTION_CONTENT_REVISION} = :revision',
                             'ExpressionAttributeValues': {**values, ':revision': string(uuid.uuid4().hex)}}}
        missing = condition_check(self.documents, key, 'attribute_not_exists(list_key) OR list_key <> :root', values)
        root_action = revise
        for attempt in range(6):
            transaction = [self.lock_condition(lock_key, owner), *actions, root_action]
            try:
                self.ddb.transact_write_items(TransactItems=transaction)
                return
            except self.ddb.exceptions.TransactionCanceledException as exc:
                reasons = [reason.get('Code') for reason in exc.response.get('CancellationReasons', [])]
                retryable = {None, 'None', 'TransactionConflict'}
                if len(reasons) == len(transaction) and reasons[-1] == 'ConditionalCheckFailed' and (
                    set(reasons[:-1]) <= retryable
                ):
                    # An orphan can be removed without creating a replacement root.
                    root_action = missing if root_action is revise else revise
                elif not reasons or set(reasons) - retryable:
                    raise
                if attempt == 5:
                    raise StorageLeaseBusy('The source is being updated. Retrying deletion shortly.') from exc
                self.sleep(0.025 * (attempt + 1))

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
        names, values, where = conditions(member.generation, member.revision_fields)
        terminal = {':done': string('deleted'), ':active': string('deleting')}
        message = member.completion_message or (VERIFIED_EMPTY_MESSAGE if empty_confirmed else '')
        if message:
            terminal[':message'] = string(message)
        expr = 'SET @#s = :done' + (', @message = :message' if message else ' REMOVE @message')
        op = self.operation_update(op_key, member, owner, expr, '@#s = :active', terminal)
        root = owning_root(member.url, member.generation)
        self.transact_with_root_revision(
            lock_key, owner, root if root != member.url else None,
            {'Delete': {'TableName': self.documents, 'Key': member.doc_key,
                        'ConditionExpression': 'delete_operation_id = :operation AND ' + where,
                        'ExpressionAttributeNames': names,
                        'ExpressionAttributeValues': {**values, ':operation': op_key['operation_id']}}},
            {'Update': op},
        )

    def complete_descendant(self, member, operation, lock_key, owner):
        names, values, where = conditions(member.generation, member.revision_fields)
        request = {'TableName': self.documents, 'Key': member.doc_key,
                   'ConditionExpression': 'attribute_exists(item_url) AND ' + where, 'ExpressionAttributeNames': names}
        if values:
            request['ExpressionAttributeValues'] = values
        checkpoint = self.target_checkpoint(operation, member.url)
        try:
            root = owning_root(member.url, member.generation)
            self.transact_with_root_revision(
                lock_key, owner, root if root != member.url else None,
                {'Delete': request},
                {'Update': {'TableName': self.locks, 'Key': checkpoint,
                            'UpdateExpression': 'SET verified = :verified, expires_at = :expiry',
                            'ConditionExpression': 'attribute_not_exists(verified)',
                            'ExpressionAttributeValues': {':verified': {'BOOL': True},
                                                          ':expiry': number(operation.recovery_until)}}},
            )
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
    invalidator = IngestInvalidator(os.environ['PROCESSED_FILES_TABLE'], search, os.environ['INDEX_NAME'],
                                    dynamodb=ddb, index_writes_table=os.environ.get('INDEX_WRITES_TABLE'))
    worker = DeleteWorker(ddb, documents=os.environ['DOCUMENTS_TABLE'], operations=os.environ['DELETIONS_TABLE'],
                          locks=os.environ['LOCK_TABLE'], store=store, invalidator=invalidator,
                          queue_index=os.environ.get('DELETION_QUEUE_INDEX'))
    if event.get('resume_abandoned') is True:
        worker.resume_abandoned(context)
        return
    worker.run_many((record['dynamodb']['Keys']['operation_id']['S'] for record in event['Records']
                     if record['eventName'] == 'INSERT'), context)
