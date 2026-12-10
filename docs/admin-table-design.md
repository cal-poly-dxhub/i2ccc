# Documents Table Design

## Table

| Property | Value |
|---|---|
| Construct ID | `DocumentsTable` |
| Partition key | `item_url` (String) |
| Sort key | none |
| Billing mode | `PAY_PER_REQUEST` |
| Removal policy | `RETAIN` |

```python
# Ensures only unique URLS are crawled and added to the table
documents_table = dynamodb.Table(
    self,
    "DocumentsTable",
    partition_key=dynamodb.Attribute(name="item_url", type=dynamodb.AttributeType.STRING),
    billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
    removal_policy=RemovalPolicy.RETAIN,
)
```

## Global Secondary Indexes

### `query_all_roots`

Query all root items (the URL a crawl was started from).

| Property | Value |
|---|---|
| Partition key | `list_key` (String): `"ROOT"` or unset |
| Sort key | `crawl_ts` (String) |
| Projection | `INCLUDE`: `title`, `item_status`, `item_type`, `level` |

```python
# Used to query all root items
# root is defined as the url which a crawl was started from
# set list_key to "ROOT" if it is a root and leave it unset otherwise
documents_table.add_global_secondary_index(
    index_name="query_all_roots",
    partition_key=dynamodb.Attribute(name="list_key", type=dynamodb.AttributeType.STRING),
    sort_key=dynamodb.Attribute(name="crawl_ts", type=dynamodb.AttributeType.STRING),
    projection_type=dynamodb.ProjectionType.INCLUDE,
    non_key_attributes=["title", "item_status", "item_type", "level"],
)
```

### `sort_children_within_root`

Query all child items within a root, sorted by crawl time.

| Property | Value |
|---|---|
| Partition key | `root_url` (String) |
| Sort key | `crawl_ts` (String) |
| Projection | `INCLUDE`: `title`, `item_status`, `item_type`, `level` |

```python
# Used to query all children items within a root
documents_table.add_global_secondary_index(
    index_name="sort_children_within_root",
    partition_key=dynamodb.Attribute(name="root_url", type=dynamodb.AttributeType.STRING),
    sort_key=dynamodb.Attribute(name="crawl_ts", type=dynamodb.AttributeType.STRING),
    projection_type=dynamodb.ProjectionType.INCLUDE,
    non_key_attributes=["title", "item_status", "item_type", "level"],
)
```

## Root Item

A root is the URL a crawl was started from.

| Attribute | Description |
|---|---|
| `item_url` (PK) | The root URL |
| `title` | Page title, falls back to the URL |
| `crawl_ts` | Timestamp the crawl was started ISO 8601 with ms |
| `item_status` | `crawl_in_progress`, `crawl_complete`, `crawl_failed`, `ingestion_started`, `ingestion_complete` |
| `item_type` | `page`, `document`, `pdf`, `video`, `audio` |
| `list_key` | `"ROOT"` |
| `level` | Always `0` (the root itself) |
| `crawl_depth` | The depth the root was crawled to (0-3), so it can be re-crawled the same way. Kept by a retry of some of its items. Missing on roots crawled before it was added |

## Child Item

A child is a URL discovered under a root.

| Attribute | Description |
|---|---|
| `item_url` (PK) | The child URL |
| `title` | Page title, falls back to the URL |
| `crawl_ts` | Timestamp the crawl of this page was started ISO 8601 with ms |
| `item_status` | `crawl_in_progress`, `crawl_success`, `crawl_failed`, `ingestion_started`, `ingestion_success`, `ingestion_failed` |
| `item_type` | `page`, `document`, `pdf`, `video`, `audio` |
| `root_url` | URL of the root the crawl was started from |
| `level` | Crawl depth from the root: `0` = the root itself, `1` = linked directly from the root, `2` = linked from a level 1 page, and so on |

## Access Patterns

| Pattern | Index | Key condition |
|---|---|---|
| List all roots by crawl time | `query_all_roots` | `list_key = "ROOT"` |
| List children of a root by crawl time | `sort_children_within_root` | `root_url = <root URL>` |
| Get a single item | Table | `item_url = <URL>` |
