"""S3 publication manifests and retirement for the ingestion pipeline.

Each conditional manifest write publishes the current object paths and the identities to
retire. Fresh paths allow readers to finish while the retired generation waits for cleanup.
"""
import hashlib
import json
import logging
import mimetypes
import os
import re
import unicodedata
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import PurePosixPath
from typing import Callable, Iterable, Optional, Protocol

from botocore.exceptions import ClientError
from requests.utils import requote_uri

from ..downloader.errors import DownloadError, TransientError
from ..store import (KEY_PATTERN, METADATA_SUFFIX, STAGING_DIR, UNCHECKED, ConflictError, Content, Record,
                     Staged, check_expected, check_key, check_suffix)
from . import writer_gate
from .invalidate import Reconciliation
from .video_parts import has_complete_video_parts
from .writer_gate import source_mutation

log = logging.getLogger('i2cc_scraper.aws')

PART_SIZE = 8 << 20                  # multipart upload part size (S3's minimum is 5 MiB)
LEFTOVER_AGE = timedelta(minutes=30)  # an unlisted object younger than this may be another
                                      # writer's, placed but not yet listed in its Record
MEDIA_SUFFIXES = ('.mp4', '.webm', '.m4a', '.mp3', '.wav', '.flac')
VIDEO_SUFFIXES = ('.mp4', '.webm')  # videos routed through the downstream video chunker
_CONFLICT_CODES = {'PreconditionFailed', 'ConditionalRequestConflict', 'NoSuchKey', 'NotFound', '412', '409', '404'}
_RETIREMENTS = '.retirements/'


class Invalidator(Protocol):
    def invalidate(self, s3_uri: str, file_id: str) -> None:
        """Make ingestion forget the object: what it indexed from it, and that it was done."""


def file_id(object_key: str) -> str:
    """The scraper-file-id of the object at object_key: how its vectors are found again."""
    return hashlib.sha1(object_key.encode()).hexdigest()[:20]


def split_video_parts(names: Iterable[str], originals: Iterable[str]) -> set[str]:
    """Parts the ingest chunker places alongside an original, including older untagged parts."""
    patterns = []
    for name in originals:
        suffix = PurePosixPath(name).suffix
        if suffix.lower() in VIDEO_SUFFIXES:
            stem = name[:-len(suffix)]
            patterns.append(re.compile(re.escape(stem) + r'(?:_chunk_[0-9]{3,})+' + re.escape(suffix)))
    return {name for name in names if any(pattern.fullmatch(name) for pattern in patterns)}


def file_title(title: str, key: str) -> str:
    """title as an ASCII file name (no path or URL syntax), else the key's ID."""
    text = unicodedata.normalize('NFKD', title).encode('ascii', 'ignore').decode()
    text = re.sub(r"[^A-Za-z0-9 ._,()&+'-]+", ' ', text)
    text = re.sub(r'\s+', ' ', text).strip(' .')[:100].strip(' .')
    return text or key.rsplit('/', 1)[1]


def _ascii(text: str, limit: int = 512) -> str:
    """A metadata value: S3 user metadata must be ASCII, and is limited to 2 KB in all."""
    text = unicodedata.normalize('NFKD', text).encode('ascii', 'ignore').decode()
    return re.sub(r'[\x00-\x1f\x7f]', '', text)[:limit]


def object_metadata(record: Record, object_key: str) -> dict[str, str]:
    """The S3 metadata of one content object: i2ccc's S3Uploader fields, plus the scraper's."""
    metadata = {
        'member-content': 'true' if record.is_subscriber_content else 'false',
        'source-url': _ascii(requote_uri(record.source_url)),
        'scraper-key': record.key,
        'scraper-file-id': file_id(object_key),
    }
    if record.parent_folder_name:
        metadata['parent-folder-name'] = _ascii(record.parent_folder_name)
    if record.parent_folder_url:
        metadata['parent-folder-url'] = _ascii(requote_uri(record.parent_folder_url))
    if record.drive_visibility:
        metadata['scraper-visibility'] = record.drive_visibility
    if object_key.lower().endswith(MEDIA_SUFFIXES):  # i2ccc offsets video timestamps by it
        metadata['relative-start-time'] = str(record.relative_start_time or 0)
    return metadata


class S3Store:
    def __init__(self, bucket: str, prefix: str = '', client=None,
                 invalidator: Optional[Invalidator] = None, metadata_bucket: str = ''):
        import boto3
        if prefix and not prefix.endswith('/'):
            prefix += '/'
        self.bucket, self.prefix = bucket, prefix
        self.metadata_bucket = metadata_bucket or bucket
        self.client = client or boto3.client('s3')
        self.invalidator = invalidator

    # -- names -----------------------------------------------------------------------------

    def file_name(self, record: Record, suffix: str, generation: str) -> str:
        title = file_title(record.title, record.key)
        return f'{self._generation_directory(record, generation)}/{title}{check_suffix(suffix)}'

    @staticmethod
    def _generation_directory(record: Record, generation: str) -> str:
        return f'{record.key}/{record.content_sha256[:12]}-{generation}'

    def suffix_of(self, key: str, name: str) -> str:
        """From the end of the file name. Only captions have two-part suffixes ('.en.vtt'), so
        a title ending in e.g. 'v1.2' doesn't make '.2.pdf' a suffix."""
        match = (re.search(r'\.[a-z]{2,10}\.(?:vtt|srt)$', name)
                 or re.search(r'\.[a-z0-9]{1,10}$', name))
        return match[0] if match else ''

    def object_key(self, name: str) -> str:
        return self.prefix + name

    def uri(self, name: str) -> str:
        return f's3://{self.bucket}/{self.object_key(name)}'

    def _record_key(self, key: str) -> str:
        return self.prefix + check_key(key) + METADATA_SUFFIX

    # -- Store -----------------------------------------------------------------------------

    def get(self, key: str) -> Optional[Record]:
        record = self._manifest(key)
        return record if record is not None and not record.deleted else None

    def drive_records(self) -> Iterable[Record]:
        pages = self.client.get_paginator('list_objects_v2').paginate(
            Bucket=self.metadata_bucket, Prefix=self.object_key('google_drive/'))
        for page in pages:
            for entry in page.get('Contents', ()):
                name = entry['Key']
                key = name.removeprefix(self.prefix).removesuffix(METADATA_SUFFIX)
                if name.endswith(METADATA_SUFFIX) and KEY_PATTERN.fullmatch(key):
                    if (record := self.get(key)) is not None and record.key == key:
                        yield record

    def _manifest(self, key: str) -> Optional[Record]:
        try:
            response = get_object(self.client, self.metadata_bucket, self._record_key(key))
        except ClientError as exc:
            if exc.response['Error']['Code'] in ('NoSuchKey', '404'):
                return None
            raise
        with response['Body'] as body:
            record = Record.from_json(body.read().decode('utf-8'))
        record.etag = response['ETag']
        return record

    def read(self, name: str) -> bytes:
        """A stored file's content (from Record.files)."""
        with self.client.get_object(Bucket=self.bucket, Key=self.object_key(name))['Body'] as body:
            return body.read()

    def stage(self, chunks: Iterable[bytes]) -> Staged:
        key = f'{self.prefix}{STAGING_DIR}/{uuid.uuid4().hex}'
        digest, size, buffer = hashlib.sha256(), 0, bytearray()
        upload_id, parts = None, []
        try:
            for chunk in chunks:
                digest.update(chunk)
                size += len(chunk)
                buffer += chunk
                while len(buffer) >= PART_SIZE:
                    if upload_id is None:
                        upload_id = self.client.create_multipart_upload(
                            Bucket=self.bucket, Key=key)['UploadId']
                    parts.append(self._upload_part(key, upload_id, len(parts) + 1,
                                                   bytes(buffer[:PART_SIZE])))
                    del buffer[:PART_SIZE]
            if upload_id is None:
                self.client.put_object(Bucket=self.bucket, Key=key, Body=bytes(buffer))
            else:
                if buffer:
                    parts.append(self._upload_part(key, upload_id, len(parts) + 1, bytes(buffer)))
                self.client.complete_multipart_upload(
                    Bucket=self.bucket, Key=key, UploadId=upload_id,
                    MultipartUpload={'Parts': parts})
        except BaseException:
            if upload_id is not None:
                try:
                    self.client.abort_multipart_upload(Bucket=self.bucket, Key=key,
                                                       UploadId=upload_id)
                except Exception:  # the bucket's lifecycle rule aborts it later
                    log.warning('Could not abort the upload of %s', key, exc_info=True)
            raise
        return Staged(key, digest.hexdigest(), size)

    def _upload_part(self, key: str, upload_id: str, number: int, data: bytes) -> dict:
        response = self.client.upload_part(Bucket=self.bucket, Key=key, UploadId=upload_id,
                                           PartNumber=number, Body=data)
        return {'PartNumber': number, 'ETag': response['ETag']}

    def discard(self, staged: Staged) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=staged.ref)

    @source_mutation
    def put(self, record: Record, files: list[tuple[str, Content]],
            keep_other_files: bool = False, expected: object = UNCHECKED) -> Record:
        manifest = self._manifest(record.key)
        current = manifest if manifest is not None and not manifest.deleted else None
        check_expected(record.key, current, expected)
        if manifest is None:
            record.ingest_identity_since_creation = expected is None
            record.index_journal_since_creation = expected is None and bool(os.environ.get('INDEX_WRITES_TABLE'))
        else:
            record.ingest_identity_since_creation = manifest.ingest_identity_since_creation
            record.index_journal_since_creation = manifest.index_journal_since_creation
        record.deleted = False
        generation = uuid.uuid4().hex
        names = [self.file_name(record, suffix, generation) for suffix, _ in files]
        old = current.files if current else []
        uploads = [(name, content, record.content_type if i == 0 and not keep_other_files else '')
                   for i, (name, (_, content)) in enumerate(zip(names, files))]
        kept = []
        if keep_other_files:
            replaced = {suffix for suffix, _ in files}
            kept = [name for name in old if self.suffix_of(record.key, name) not in replaced]
        elif (names and old and record.content_sha256 and record.content_sha256 == current.content_sha256
              and PurePosixPath(names[0]).name == PurePosixPath(old[0]).name
              and not self._metadata_changed(current, record, old[0])):
            kept = old[:1]
            uploads = uploads[1:]

        self._publish(record, manifest, kept, uploads, generation)
        for _, content in files:
            if isinstance(content, Staged):
                self.discard(content)
        return record

    @source_mutation
    def put_record(self, record: Record, expected: object = UNCHECKED) -> None:
        manifest = self._manifest(record.key)
        current = manifest if manifest is not None and not manifest.deleted else None
        check_expected(record.key, current, expected)
        if record.files != (current.files if current else []):
            raise ConflictError(f'{record.key}: metadata updates must retain the current files')
        record.ingest_identity_since_creation = bool(manifest and manifest.ingest_identity_since_creation)
        record.index_journal_since_creation = bool(manifest and manifest.index_journal_since_creation)
        record.deleted = False
        self._publish(record, manifest, record.files, [], uuid.uuid4().hex)

    @source_mutation
    def delete(self, key: str) -> None:
        current = self._manifest(key)
        if current is None:
            return
        if current.deleted:
            self._retire(current)
            return
        tombstone = replace(current, files=[], content_sha256='', deleted=True)
        self._publish(tombstone, current, [], [], '')

    # -- internals -------------------------------------------------------------------------

    def _publish(self, record: Record, current: Optional[Record], kept: list[str],
                 uploads: list[tuple[str, Content, str]], generation: str) -> None:
        objects = self._publication_objects(record.key)
        if current is None and objects:
            record.index_journal_since_creation = False
        placed = []
        marker = ''
        try:
            record.files = []
            if current is not None:
                record.files = [self._copy_generation(current, record, name, generation, objects, placed)
                                if self._metadata_changed(current, record, name) else name for name in kept]
            for name, content, content_type in uploads:
                placed.append(self.object_key(name))
                self._place(name, content, record, content_type)
                record.files.append(name)
            record.retired_files = self._retirement_names(record, current, objects)
            record.retirement_marker = current.retirement_marker if current else ''
            if (record.retired_files or record.deleted) and not record.retirement_marker:
                record.retirement_marker = uuid.uuid4().hex
                marker = self._marker_key(record.key, record.retirement_marker)
                self.client.put_object(Bucket=self.metadata_bucket, Key=marker, Body=b'')
        except BaseException as exc:
            self._discard_unpublished(placed, marker)
            if isinstance(exc, ClientError) and exc.response['Error']['Code'] in _CONFLICT_CODES:
                latest = self._manifest(record.key)
                if current is not None and (latest is None or latest.etag != current.etag):
                    raise ConflictError(f'{record.key} changed while staging its replacement') from exc
            raise

        try:
            self._write_record(record, current)
        except ConflictError:
            winner = self._manifest(record.key)
            names = [self._relative_name(key) for key in placed]
            protected = set(winner.files + winner.retired_files) if winner else set()
            protected.update(split_video_parts(names, protected))
            rejected = [key for key in placed if self._relative_name(key) not in protected]
            if winner and winner.retirement_marker == record.retirement_marker:
                marker = ''
            self._discard_unpublished(rejected, marker)
            raise
        self._retire(record)

    def _marker_key(self, key: str, marker: str) -> str:
        return f'{self.prefix}{_RETIREMENTS}{key}/{marker}'

    def _discard_unpublished(self, placed: list[str], marker: str) -> None:
        try:
            self._delete(placed)
            if marker:
                self.client.delete_object(Bucket=self.metadata_bucket, Key=marker)
        except Exception:
            log.warning('Could not remove unpublished S3 objects', exc_info=True)

    def _write_record(self, record: Record, current: Optional[Record]) -> None:
        condition = {'IfMatch': current.etag} if current else {'IfNoneMatch': '*'}
        try:
            response = self.client.put_object(
                Bucket=self.metadata_bucket, Key=self._record_key(record.key),
                Body=record.to_json(manifest_revision=uuid.uuid4().hex).encode('utf-8'),
                ContentType='application/json',
                **condition)
        except ClientError as exc:
            if exc.response['Error']['Code'] in _CONFLICT_CODES:
                raise ConflictError(f'{record.key} was changed by someone else since it was '
                                    'read') from exc
            raise
        record.etag = response['ETag']

    def _place(self, name: str, content: Content, record: Record, content_type: str) -> None:
        key = self.object_key(name)
        extra = {'Metadata': object_metadata(record, key),
                 'ContentType': (content_type or mimetypes.guess_type(name)[0]
                                 or 'application/octet-stream')}
        if isinstance(content, Staged):  # server-side; multipart for big objects
            self.client.copy({'Bucket': self.bucket, 'Key': content.ref}, self.bucket, key,
                             ExtraArgs={**extra, 'MetadataDirective': 'REPLACE'})
        else:
            self.client.upload_file(str(content), self.bucket, key, ExtraArgs=extra)

    def _metadata_changed(self, before: Record, after: Record, name: str) -> bool:
        key = self.object_key(name)
        return (object_metadata(before, key) != object_metadata(after, key)
                or (name == before.files[0] and before.content_type != after.content_type))

    def _copy_generation(self, before: Record, after: Record, name: str, generation: str,
                         objects: dict[str, list[dict]], placed: list[str]) -> str:
        basename = PurePosixPath(name).name
        replacement = f'{self._generation_directory(after, generation)}/{basename}'
        is_video = name.lower().endswith(VIDEO_SUFFIXES)
        old_key = self.object_key(name)
        primary = objects.get(name)
        if primary and (not is_video or primary[0]['Key'] == old_key):
            content_type = after.content_type if name == before.files[0] else ''
            self._copy_object(primary[0], replacement, after, placed, content_type=content_type)
            return replacement
        if not is_video:
            raise TransientError(f'Cannot publish metadata without {name}')

        parts = {}
        for part in sorted(split_video_parts(objects, (name,))):
            obj = objects[part][0]
            if obj['Key'] != self.object_key(part):
                continue
            head = self.client.head_object(Bucket=self.bucket, Key=obj['Key'], IfMatch=obj['ETag'])
            prior = head.get('Metadata', {})
            if (prior.get('scraper-key') == before.key and prior.get('scraper-parent-file-id') == file_id(old_key)
                    and prior.get('scraper-file-id') == file_id(obj['Key']) and 'relative-start-time' in prior):
                parts[part] = head | {'Key': obj['Key']}
        counts = {part: head['Metadata'].get('scraper-parent-parts') for part, head in parts.items()}
        if not has_complete_video_parts(name, counts):
            raise DownloadError(f'Cannot update metadata for {name} because its split video parts could not be verified. '
                                'Restore the original video and rerun ingestion.')

        suffix_length = len(PurePosixPath(name).suffix)
        for part, head in parts.items():
            replacement_part = replacement[:-suffix_length] + part[len(name) - suffix_length:]
            extra = {'scraper-parent-file-id': file_id(self.object_key(replacement)),
                     'relative-start-time': head['Metadata']['relative-start-time'],
                     'scraper-parent-parts': head['Metadata']['scraper-parent-parts']}
            self._copy_object(head, replacement_part, after, placed, extra_metadata=extra)
        return replacement

    def _copy_object(self, source: dict, name: str, record: Record, placed: list[str], *,
                     content_type: str = '', extra_metadata: Optional[dict] = None) -> None:
        source_key = source['Key']
        key = self.object_key(name)
        target_key = 'quarantine/' + key if source_key.startswith('quarantine/' + self.prefix) else key
        content_type = content_type or source.get('ContentType')
        if not content_type:
            head = self.client.head_object(Bucket=self.bucket, Key=source_key, IfMatch=source['ETag'])
            content_type = head.get('ContentType', 'application/octet-stream')
        placed.append(target_key)
        self.client.copy({'Bucket': self.bucket, 'Key': source_key}, self.bucket, target_key,
                         ExtraArgs={'Metadata': object_metadata(record, key) | (extra_metadata or {}),
                                    'MetadataDirective': 'REPLACE', 'ContentType': content_type,
                                    'CopySourceIfMatch': source['ETag']})

    def document_prefix(self, key: str, *, quarantine: bool = False) -> str:
        folder = f'{self.prefix}{check_key(key)}/'
        return f'quarantine/{folder}' if quarantine else folder

    def _objects_under(self, key: str, *, quarantine: bool = False,
                       check: Callable[[], None] = lambda: None) -> list[dict]:
        prefix = self.document_prefix(key, quarantine=quarantine)
        return list(self._list_objects(prefix, check=check))

    def _list_objects(self, prefix: str, *, check: Callable[[], None]) -> Iterable[dict]:
        pages = self.client.get_paginator('list_objects_v2').paginate(Bucket=self.bucket, Prefix=prefix)
        for page in pages:
            check()
            yield from page.get('Contents', [])

    def _relative_name(self, key: str) -> str:
        quarantined = 'quarantine/' + self.prefix
        return key.removeprefix(quarantined) if key.startswith(quarantined) else key[len(self.prefix):]

    def _publication_objects(self, key: str, check: Callable[[], None] = lambda: None) -> dict[str, list[dict]]:
        objects = {}
        for quarantine in (False, True):
            for obj in self._objects_under(key, quarantine=quarantine, check=check):
                objects.setdefault(self._relative_name(obj['Key']), []).append(obj)
        return objects

    def _retirement_names(self, record: Record, before: Optional[Record],
                          objects: dict[str, list[dict]]) -> list[str]:
        cutoff = datetime.now(timezone.utc) - LEFTOVER_AGE
        active = set(record.files)
        removed = set(before.files) - active if before else set()
        pending = set(before.retired_files) if before else set()
        aged = {name for name, copies in objects.items() if all(obj['LastModified'] < cutoff for obj in copies)}
        return sorted((pending | removed | split_video_parts(objects, removed) | aged)
                      - active - split_video_parts(objects, active))

    def _delete(self, keys: list[str]) -> None:
        for key in keys:
            self.client.delete_object(Bucket=self.bucket, Key=key)

    def _retire(self, record: Record, *, check: Callable[[], None] = lambda: None) -> None:
        if not record.retired_files and not record.deleted:
            return
        try:
            self._retire_published(record, check)
        except ConflictError:
            pass
        except Exception:
            log.warning('S3 retirement for %s remains pending', record.key, exc_info=True)

    def _retire_published(self, record: Record, check: Callable[[], None]) -> None:
        names = set(record.retired_files)
        pending = set(names)
        if names:
            check()
            if writer_gate.has_ingest_readers(record.key):
                return
            objects = self._publication_objects(record.key, check)
            names.update(split_video_parts(objects, names))
            active = set(record.files) | split_video_parts(objects, record.files)
            if names & active or any(not name.startswith(record.key + '/') for name in names):
                raise ValueError(f'Invalid retirement identities for {record.key}')
            invalidator = self.invalidator
            journaled = bool(getattr(invalidator, 'index_writes_table', None))
            if journaled:
                rebuilt = invalidator.index_history_rebuilt(check=check)
                if not (rebuilt or record.index_journal_since_creation):
                    log.warning('Retirement of %s needs reconciliation of its pre-journal index history', record.key)
                    return
                ids = {name: file_id(self.object_key(name)) for name in names}
                outcome = invalidator.reconcile_writes(record.key, file_ids=set(ids.values()), check=check)
                if outcome is Reconciliation.WAITING:
                    return
                if outcome is Reconciliation.NEEDS_REPAIR:
                    log.warning('Retirement of %s needs repair of an unresolved index write', record.key)
                    return
                cached = {uri: ident for name, ident in ids.items() for uri in (
                    self.uri(name), f's3://{self.bucket}/quarantine/{self.object_key(name)}',
                )}
                invalidator.invalidate_files(cached, check=check)
            pending = set(names)
            try:
                for name in sorted(names):
                    check()
                    try:
                        if invalidator is not None and not journaled:
                            invalidator.invalidate(self.uri(name), file_id(self.object_key(name)))
                        self._delete([obj['Key'] for obj in objects.get(name, ())])
                    except Exception:
                        log.warning('S3 retirement for %s remains pending', name, exc_info=True)
                        continue
                    pending.remove(name)
            except Exception:
                log.warning('S3 retirement for %s remains pending', record.key, exc_info=True)
            if pending == names:
                return

        marker = record.retirement_marker
        if record.deleted and not pending:
            try:
                self.client.delete_object(Bucket=self.metadata_bucket, Key=self._record_key(record.key),
                                          IfMatch=record.etag)
            except ClientError as exc:
                if exc.response['Error']['Code'] in _CONFLICT_CODES:
                    raise ConflictError(f'{record.key} changed before retirement finished') from exc
                raise
        else:
            updated = replace(record, retired_files=sorted(pending), retirement_marker=marker if pending else '')
            self._write_record(updated, record)
            record.etag, record.retired_files, record.retirement_marker = (
                updated.etag, updated.retired_files, updated.retirement_marker)
        if marker and not pending:
            self.client.delete_object(Bucket=self.metadata_bucket, Key=self._marker_key(record.key, marker))

    def reconcile_retirements(self, *, check: Callable[[], None] = lambda: None) -> None:
        prefix = self.prefix + _RETIREMENTS
        cutoff = datetime.now(timezone.utc) - LEFTOVER_AGE
        pages = self.client.get_paginator('list_objects_v2').paginate(Bucket=self.metadata_bucket, Prefix=prefix)
        for page in pages:
            for obj in page.get('Contents', ()):
                check()
                key, _, marker = obj['Key'][len(prefix):].rpartition('/')
                try:
                    self._reconcile_marker(key, marker, obj['LastModified'] < cutoff, check)
                except writer_gate.SourceDeletionInProgress:
                    continue
                except (ValueError, ClientError):
                    log.warning('Could not reconcile S3 retirement marker %s', obj['Key'], exc_info=True)

    @source_mutation
    def _reconcile_marker(self, key: str, marker: str, stale: bool, check: Callable[[], None]) -> None:
        record = self._manifest(key)
        if record is not None and record.retirement_marker == marker:
            self._retire(record, check=check)
        elif stale:
            self.client.delete_object(Bucket=self.metadata_bucket, Key=self._marker_key(key, marker))


def get_object(client, bucket: str, key: str):
    """Preserve missing-key behavior with prefix-scoped ListBucket permissions.

    S3 may return 403 for a missing object when the caller lacks unrestricted ListBucket.
    Check only that key's prefix before translating to NoSuchKey; a real denied object or
    denied listing must remain an authorization error, never a cache miss.
    """
    try:
        return client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('AccessDenied', '403'):
            raise
        found = client.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)
        if any(item['Key'] == key for item in found.get('Contents', [])):
            raise
        raise client.exceptions.NoSuchKey({
            'Error': {'Code': 'NoSuchKey', 'Message': 'The specified key does not exist'},
            'ResponseMetadata': {'HTTPStatusCode': 404},
        }, 'GetObject') from exc


def read_json(client, bucket: str, key: str):
    with get_object(client, bucket, key)['Body'] as body:
        return json.loads(body.read())


def write_json(client, bucket: str, key: str, data) -> None:
    client.put_object(Bucket=bucket, Key=key, ContentType='application/json',
                      Body=json.dumps(data, ensure_ascii=False).encode('utf-8'))
