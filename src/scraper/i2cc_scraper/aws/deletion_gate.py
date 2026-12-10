"""Atomic admission for mutations that can overlap a dashboard deletion."""
import hashlib
import random
import time
import uuid
from contextlib import contextmanager

ITEM_PREFIX = 'item-delete#'
ROUTE_PREFIX = 'delete-route#'
WRITER_PREFIX = 'writer#'
ROUTE_LIFETIME = 2 * 86400
ADMISSION_ATTEMPTS = 6
OWNERSHIP_FIELDS = ('root_url', 'parent_url', 'list_key')
MAX_ANCESTORS = 30


class DeletionInProgress(RuntimeError):
    """An active deletion or a changed ownership path fenced the mutation."""


def number(value):
    return {'N': str(int(value))}


def string(value):
    return {'S': value}


def lock_key(value):
    return {'PK': string(value)}


def _digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def item_id(url):
    return ITEM_PREFIX + _digest(url)


def url_identity(url):
    return ROUTE_PREFIX + 'url#' + _digest(url)


def identity_ids(url='', store_keys=()):
    values = {ROUTE_PREFIX + 'storage#' + _digest(key) for key in store_keys if key}
    if url:
        values.add(url_identity(url))
    return values


def owning_root(url, row):
    return row.get('root_url', {}).get('S') or url


def idle_expression(*, subtree_only=False):
    inactive = ('((attribute_not_exists(delete_owner) OR delete_until <= :now) AND '
                '(attribute_not_exists(delete_recovery_until) OR delete_recovery_until <= :now))')
    return inactive + ' OR attribute_not_exists(branch_delete)' if subtree_only else inactive


def condition_check(table, key, condition, values=None):
    request = {'TableName': table, 'Key': key, 'ConditionExpression': condition}
    if values:
        request['ExpressionAttributeValues'] = values
    return {'ConditionCheck': request}


def snapshot_expression(row, fields=OWNERSHIP_FIELDS):
    clauses = ['attribute_exists(item_url)' if row else 'attribute_not_exists(item_url)']
    values = {}
    for i, field in enumerate(fields):
        if field in row:
            value = f':ownership{i}'
            values[value] = row[field]
            clauses.append(f'{field} = {value}')
        elif row:
            clauses.append(f'attribute_not_exists({field})')
    return ' AND '.join(clauses), values


class WriteScope:
    def __init__(self, client, documents):
        self.client = client
        self.documents = documents
        self.rows = {}
        self.subjects = set()
        self.ancestors = set()
        self.identities = set()
        self.ancestor_identities = set()

    def read(self, url):
        if not self.documents:
            return {}
        if url not in self.rows:
            self.rows[url] = self.client.get_item(
                TableName=self.documents, Key={'item_url': string(url)}, ConsistentRead=True,
                ProjectionExpression='item_url, ' + ', '.join(OWNERSHIP_FIELDS),
            ).get('Item', {})
        return self.rows[url]

    def subject(self, url, keys=(), *, next_root=None, next_parent=None):
        self.identities.update(identity_ids(url, keys))
        if not url:
            return {}
        self.subjects.add(item_id(url))
        current = self.read(url)
        root = owning_root(url, current)
        parent = current.get('parent_url', {}).get('S')
        self.follow(url, root, parent)
        if next_root is not None or next_parent is not None:
            self.follow(url, next_root or root, next_parent)
            if next_root and next_root != url and next_root != root:
                # Creating an owned child requires its root to remain. This also
                # serializes adding the first child with an exact root deletion.
                self.subjects.add(item_id(next_root))
                self.identities.add(url_identity(next_root))
        return current

    def follow(self, url, root, parent=None):
        if root == url and not parent:
            return
        seen = {url}
        while parent and parent != root:
            if parent in seen or len(seen) > MAX_ANCESTORS:
                raise DeletionInProgress('The document has inconsistent parent links')
            seen.add(parent)
            row = self.read(parent)
            if row and owning_root(parent, row) != root:
                break
            self.ancestor(parent)
            if not row:
                break
            parent = row.get('parent_url', {}).get('S')
        if root not in seen:
            self.ancestor(root)
        elif root != url or parent:
            raise DeletionInProgress('The document has inconsistent parent links')

    def ancestor(self, url):
        self.ancestors.add(item_id(url))
        self.ancestor_identities.add(url_identity(url))
        return self.read(url)

    def documents_checks(self, *, excluding=None):
        checks = []
        for url, row in self.rows.items():
            if url != excluding:
                condition, values = snapshot_expression(row)
                checks.append(condition_check(self.documents, {'item_url': string(url)}, condition, values))
        return checks


def read_route(client, table, identity):
    return client.get_item(TableName=table, Key=lock_key(identity), ConsistentRead=True).get('Item', {})


def route_revision(route):
    if route:
        return 'route_version = :version', {':version': route['route_version']}
    return 'attribute_not_exists(PK)', {}


def admission_checks(client, table, scope, started_ms):
    """Read routing, then commit only while the same records and leases apply."""
    now = int(time.time())
    checks = []
    routed = {}
    for identity in sorted(scope.identities | scope.ancestor_identities):
        route = read_route(client, table, identity)
        condition, values = route_revision(route)
        if route and int(route['expires_at']['N']) > now:
            owner = route['lease_key']['S']
            target = identity in scope.identities
            if target or route.get('subtree', {}).get('BOOL'):
                routed.setdefault(owner, set()).add(route['lease_turn']['S'])
            values.update({':now': number(now), ':started': number(started_ms)})
            cutoff = 'cutoff_ms' if target else 'subtree_cutoff_ms'
            condition += f' AND (expires_at <= :now OR attribute_not_exists({cutoff}) OR {cutoff} < :started)'
        checks.append(condition_check(table, lock_key(identity), condition, values))
    for lease in sorted(scope.subjects | scope.ancestors | routed.keys()):
        values = {':now': number(now)}
        condition = idle_expression(subtree_only=lease in scope.ancestors and lease not in scope.subjects)
        if lease not in scope.subjects and lease in routed:
            different_turn = []
            for index, turn in enumerate(sorted(routed[lease])):
                value = f':turn{index}'
                values[value] = string(turn)
                different_turn.append(f'delete_turn <> {value}')
            route_idle = idle_expression() + ' OR (' + ' AND '.join(different_turn) + ')'
            condition = f'({condition}) AND ({route_idle})' if lease in scope.ancestors else route_idle
        checks.append(condition_check(table, lock_key(lease), condition, values))
    return checks


def cancellation_codes(exc):
    return {reason.get('Code') for reason in exc.response.get('CancellationReasons', [])} - {None, 'None'}


def admitted_transaction(client, table, scope, started_ms, actions):
    for attempt in range(ADMISSION_ATTEMPTS):
        checks = admission_checks(client, table, scope, started_ms)
        if len(checks) + len(actions) > 100:
            raise DeletionInProgress('This document has too many parent links to verify')
        try:
            client.transact_write_items(TransactItems=[*checks, *actions])
            return
        except client.exceptions.TransactionCanceledException as exc:
            codes = cancellation_codes(exc)
            if codes != {'TransactionConflict'} or attempt + 1 == ADMISSION_ATTEMPTS:
                if 'ConditionalCheckFailed' in codes:
                    raise DeletionInProgress('This document is being deleted or its ownership changed') from exc
                raise
            time.sleep(random.uniform(0, 0.05 * 2 ** attempt))


@contextmanager
def register_writer(client, table, *, kind, scope, started_ms, expires_at, extra_checks=()):
    """Publish the bounded writer in the same transaction as all admission checks."""
    key = lock_key(f'{WRITER_PREFIX}{kind}#{uuid.uuid4().hex}')
    item = {**key, 'expires_at': number(expires_at)}
    for name, values in (('writer_subjects', scope.subjects), ('writer_ancestors', scope.ancestors),
                         ('writer_identities', scope.identities),
                         ('writer_ancestor_identities', scope.ancestor_identities)):
        if values:
            item[name] = {'SS': sorted(values)}
    put = {'Put': {'TableName': table, 'Item': item, 'ConditionExpression': 'attribute_not_exists(PK)'}}
    admitted_transaction(client, table, scope, started_ms, [*scope.documents_checks(), *extra_checks, put])
    try:
        yield
    finally:
        client.delete_item(TableName=table, Key=key)
