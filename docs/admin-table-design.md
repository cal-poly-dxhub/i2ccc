# Documents Table Design

## Table

| Property | Value |
|---|---|
| Construct ID | `DocumentsTable` |
| Partition key | `item_url` (String) |
| Sort key | none |
| Billing mode | `PAY_PER_REQUEST` |
| Removal policy | `RETAIN` |

## Global Secondary Indexes

### `query_all_roots`

Query all root items (the URL a crawl was started from).

| Property | Value |
|---|---|
| Partition key | `list_key` (String): `"ROOT"` or unset |
| Sort key | `crawl_ts` (String) |
| Projection | `INCLUDE`: `title`, `item_status`, `item_type`, `level` |

### `sort_children_within_root`

Query all child items within a root, sorted by crawl time.

| Property | Value |
|---|---|
| Partition key | `root_url` (String) |
| Sort key | `crawl_ts` (String) |
| Projection | `INCLUDE`: `title`, `item_status`, `item_type`, `level` |

## Root Item

A root is the URL a crawl was started from.

| Attribute | Description |
|---|---|
| `item_url` (PK) | The root URL |
| `title` | Page title, falls back to the URL |
| `crawl_ts` | Timestamp the crawl was started ISO 8601 with ms |
| `item_status` | `crawl_in_progress`, `crawl_complete`, `crawl_failed` |
| `item_type` | `page`, `document`, `pdf`, `video`, `audio` |
| `last_crawl` | Last finished run ID, outcome and failure count from the run report |
| `ingestion_status` | Set by the ingestion workflow to `in_progress`, `completed`, or `failed`. The dashboard checks the stored revision before displaying it. |
| `list_key` | `"ROOT"` |
| `level` | Always `0` (the root itself) |
| `crawl_depth` | The depth the root was crawled to (0-3), so it can be re-crawled the same way. Kept by a retry of some of its items. Missing on roots crawled before it was added |

The ingestion tracker saves the terminal execution outcome before finalizing root rows.
A scheduled check retries finalization when a deletion lease blocks it. Each update
requires the root to still belong to the same ingestion execution.

## Child Item

A child is a URL discovered under a root.

| Attribute | Description |
|---|---|
| `item_url` (PK) | The child URL |
| `title` | Page title, falls back to the URL |
| `crawl_ts` | Timestamp the crawl of this page was started ISO 8601 with ms |
| `item_status` | `crawl_in_progress`, `crawl_success`, `crawl_failed` |
| `item_type` | `page`, `document`, `pdf`, `video`, `audio` |
| `root_url` | URL of the root the crawl was started from |
| `parent_url` | Immediate parent in the displayed crawl hierarchy, when known |
| `level` | Crawl depth from the root: `0` = the root itself, `1` = linked directly from the root, `2` = linked from a level 1 page, and so on |

## Access Patterns

| Pattern | Index | Key condition |
|---|---|---|
| List all roots by crawl time | `query_all_roots` | `list_key = "ROOT"` |
| List children of a root by crawl time | `sort_children_within_root` | `root_url = <root URL>` |
| Get a single item | Table | `item_url = <URL>` |

## Deletion confirmations and recovery

The sources and children endpoints return a `delete_revision` for each selectable item. Group
and branch requests send the revision captured when the operator selected the item. The API
compares the revision and reserves the row in a conditional transaction.

For a branch request, the worker takes a lease on the selected parent URL. Writers check
their recorded ancestry, so the lease covers this branch while siblings can continue.
After overlapping writes finish, the worker saves the descendant URLs and their generations.
It removes children before the parent. A replacement worker uses the saved plan and checkpoints
to protect the URLs and shared files of children already removed. This prevents a crawl started
during recovery from republishing them after deletion finishes. If a generation changes, the
worker reports the conflict and keeps the parent.
