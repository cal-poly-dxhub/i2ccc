# i2cc-scraper

Crawl Internet2 pages and download what they link to — page text, Google Drive/Slides decks,
website files, YouTube and Panopto recordings — into a store, with a metadata record for each,
for a RAG ingestion pipeline to pick up. Re-runs write only what changed.

**How it's built:** see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — layers, data model,
change detection, failure model, and how it maps onto Step Functions.

## Install

```sh
python -m venv .venv && .venv/bin/pip install -e '.[dev,youtube,aws]'   # development
pip install -r requirements.txt && pip install --no-deps .         # deployment: exact versions
```

YouTube needs the `youtube` extra and a JavaScript runtime (`deno` or `node`) on `PATH`.
Give it a link to a single video (any usual form; a `&list=…` or `&t=…` is ignored) and it
downloads just that video without crawling anything; playlists, channels and search pages are
refused.

## Use

```sh
i2cc-scrape --depth 1 https://internet2.edu/cloud-forum/... > crawl.json   # find pages + links
i2cc-download --from-json crawl.json --out downloads                       # fetch into a store
```

`i2cc-download` prints a JSON result per item (`status`: `new` / `updated` / `unchanged` /
`failed` / `deferred`, with a `reason` for failures) and exits 1 if anything failed. `--force`
downloads everything again.

**Time budget.** `--budget SECONDS` (with `--reserve`) caps a whole run, crawl and downloads
together: it stops starting new items near the end, cuts off any transfer still running when the
time is up (nothing half-written), and reports the items it didn't reach as `deferred`. Exit code
`3` means "nothing failed, but not everything was reached: run it again" -- what is already
stored is skipped. One item failing, whatever the reason, never ends the run.

From Python, the same thing is `scraper.crawl_for_ingest()` then `downloader.download_all()`.
An orchestrator (e.g. Step Functions) runs the same steps one at a time, each taking and
returning JSON-serializable items, with a `downloader.Context`:

```
crawl_into_store(url, ctx)   pages stored as they're read; report.assets = what they link to
dedupe(assets)               one item per stored item (merges found_on, keeps both contexts)
expand(asset, ctx)           a Drive folder -> its files (per asset, can run in parallel)
dedupe(all expanded items)   a file may be linked directly and listed in a folder
ingest(item, ctx)            download + store, unless unchanged (per item, in parallel)
```

`ingest()` raises `TransientError` for failures worth retrying; everything else is a result.

## What gets stored

Each item is stored under a key built from its URL or ID (never its title), with a
`<key>.metadata.json` record next to its files. Downloads are streamed into the store as they
arrive — a video never needs local disk. In the local store files are `<key><suffix>`; in
S3 (below) they are named by title.

| key | content |
|---|---|
| `pages/<url hash>` | `.txt` (title, URL, extracted text) |
| `files/<url hash>` | the file (`.pdf`, `.pptx`, ...) |
| `google_drive/<file id>` | the file or export (`.pdf` by default) |
| `youtube/<video id>` | `.mp4` + `.en.vtt` captions |
| `panopto/<session id>` | `.mp4` + `.en.vtt` captions (converted from Panopto's SRT) |

The record has `source_url`, `found_on` (every page or Drive folder linking to it), `title`,
`link_text`, `context` (the heading above a page's link, e.g. the session name),
`folder_path` (the Drive folder it's in, e.g. `Slides 2026 / Day 2` — an item found both ways
has both), `content_type`, `content_sha256`, `source_version`, and `fetched_at`. Pages also list
the documents/videos they `links` to; an item no page links to any more gets `unlinked_at`
(nothing is deleted). Metadata for the RAG system includes `is_subscriber_content` (controls badge
display), `parent_folder_name` and `parent_folder_url` (for context about the parent collection),
and `relative_start_time` (for video chunks). See `i2cc_scraper/store.py`.

**Change detection.** Drive (with a service account) and website files with an `ETag` /
`Last-Modified` are skipped *without downloading* when unchanged. Everything else is downloaded
and compared by SHA-256; unchanged content isn't rewritten. Crawled pages are compared by their
extracted text, so markup-only changes don't count. A page whose text is unchanged but whose
document links changed is stored again, and items it stopped linking are flagged. Stored
Panopto recordings aren't fetched again; YouTube videos only if the quality setting changed
(default: at most 360p, which is enough for ingestion; a ready-made mp4 is preferred, so ffmpeg
is optional). A recording stored without captions is checked again for them (captions only) for
14 days. YouTube's automatic captions are stored with each line once (they arrive with every
line repeated three times).

**Failures.** Permanent failures (`not_found`, `access_denied`, `not_downloadable`, `blocked`,
`unsupported`, ...) are results. Temporary ones (timeouts, HTTP 429/5xx after retries) make
`ingest()` raise `TransientError`, so a caller can retry later; `download()`/`download_all()`
report them as `failed` with reason `unavailable`.

Several runs may share one store at once: Record updates are conditional (a writer that finds the
Record changed re-reads and merges), so overlapping runs don't lose each other's `found_on`
entries.

## Run in AWS (for i2ccc)

`i2cc_scraper.aws` (the `aws` extra) runs the scraper as a Step Functions state machine of Lambda
functions — crawl, plan, one Lambda per item (Distributed Map), report — storing content into i2ccc's
ingest bucket and its own metadata into a scraper metadata bucket, both under `i2cc-scraper/`:

```
ingest bucket    i2cc-scraper/<key>/<hash>/<Title>.pdf|.txt|.mp4|.en.vtt   what i2ccc ingests,
                                                          with the S3 metadata its ingest functions read
                 i2cc-scraper/.staging/<uuid>             downloads in progress (2-day lifecycle)
metadata bucket  i2cc-scraper/<key>.metadata.json         the Record: what is stored, and how to
                                                          tell whether the source has changed
                 i2cc-scraper/.runs/<run id>/...          each run's working files (30-day lifecycle)
```

The ingest bucket then holds only what is ingested. The metadata bucket is private, enforces
TLS, and is retained when the stack is deleted, since its Records are the change-detection cache.

The file name is the title because i2ccc shows it as the citation. When a stored file is
replaced, its entry in i2ccc's processed-files table and its OpenSearch vectors are deleted, so
the next ingestion run picks up the new version. The state machine doesn't start ingestion.

* `src/scraper/Dockerfile` — the Lambda image (this directory is the build context).
* `cdk/scraper.py` — the CDK construct, `ScraperPipeline` (its docstring shows how to wire it to
  `RagIngest`). Output: the state machine's ARN.
* Start an execution of the state machine with `{"url": "https://internet2.edu/...", "depth": 1}`
  (`depth` optional, 0-3), or `{"url": <root>, "retry": [<child URLs>]}` to fetch up to 100 of a
  root's children again without moving them out from under it. Its name is the run ID. The execution's output is the summary, and
  `i2cc-scraper/.runs/<execution name>/report.json` in the metadata bucket has every item's result.
  No HTTP endpoint is included: the admin backend that will submit crawls is separate.

### The admin dashboard's documents table

The handlers report each crawl into the admin dashboard's documents table
([docs/admin-table-design.md](../../docs/admin-table-design.md)), which the admin API construct
owns; `cdk/main.py` passes it to `ScraperPipeline` as `documents_table` and each function gets
its name as `DOCUMENTS_TABLE`. There is one dashboard for everyone: rows aren't per user. The
code is `i2cc_scraper/aws/documents.py`, and its `table_definition(name)` is the schema the tests
create.

One row per URL (`item_url`). A **root** is the URL a crawl started from: `list_key = "ROOT"`,
`level` 0. A **child** is a URL found under it: `root_url`, and its `level` (1 = linked from the
root, 2 = from a level-1 page, ...). Both have `title` (the page or file's own title once known,
the link text before that, else the URL), `crawl_ts` (ISO 8601 UTC with milliseconds, when this
crawl of it started), `item_type` (`page`, `pdf`, `document`, `video`, `audio`: by the stored
file once there is one, by the link before), and `item_status`:

| | in progress | done | failed |
| --- | --- | --- | --- |
| Root | `crawl_in_progress` | `crawl_complete` (even if some children failed) | `crawl_failed`: its own page failed, or the run did |
| Child | `crawl_in_progress` | `crawl_success` (stored, unchanged, or nothing to store) | `crawl_failed` |

The scraper doesn't track ingestion: that is the regularly scheduled ingestion run's job. Each
row also has `run_id` (the crawl that last owned it), `content_sha256` and `source_version` (the
stored file's SHA-256 and the source's change marker), `error_reason` and `error_message` when it
failed, `note` (why a success stored nothing, e.g. `no_text`), `updated_at`, and on roots
`finished_at`.

* **One crawl per root.** The Crawl step claims the root and fails with `CrawlInProgress` while
  another crawl of it is running. The dashboard reserves new roots before starting the workflow, so rejected starts can leave a failed row.
* **Unchanged content is skipped.** A download is skipped when its source's change marker
  (HTTP ETag/Last-Modified, Drive `modifiedTime`) matches the stored one. A page, or a file whose
  source has no marker, is fetched and its SHA-256 compared: if it matches, nothing is stored
  again. The comparison uses the item's Record (in the metadata bucket), which holds the same
  hash and marker as its row.
* **Shared URLs.** A URL has one row and one root. Another root's crawl that finds it keeps its
  `root_url`, `level`, and `crawl_ts`; it writes the row only when the content it fetched was new,
  updated, or failed (status, hash, and marker), and never while the row's own crawl is running.
  A root found as another crawl's link only gets its hash updated. A URL submitted as a root
  becomes a root, leaving the listing of a root it was found under.
* **Drive folders have no rows.** Their files sit at the folder's level, one below the page that
  linked it; files in subfolders share it. A folder that can't be listed is in `report.json` only.
* **Fencing and closing.** Writes to a crawl's own rows are conditioned on its `run_id`, so a late
  task can't overwrite a newer crawl. Report closes the crawl: whatever is still in progress fails
  (`unavailable`), then the root completes. The workflow's catch, terminal execution events, and
  a five-minute schedule that looks for roots still in progress close crawls whose execution
  ended early (`timed_out`, `aborted`, ...). Rows of an earlier crawl that the new one doesn't
  find again keep their last status.

### Scraper permissions

Each function has its own role. `cdk/scraper.py` grants exact runtime actions rather than
generic S3 or DynamoDB read/write bundles:

| Function | S3 | Documents table | Other access |
| --- | --- | --- | --- |
| Crawl | Content read/write/cleanup; Records; write `crawl.json` | `GetItem`, `UpdateItem` | Clear scraper-owned processed-file rows; clean vectors in the configured index |
| Plan | Read `crawl.json`; write `items.json`/`plan.json` | `GetItem`, `UpdateItem`, `DeleteItem` (a link that lists as a folder) | Read the configured Google secret |
| Download | Content/staging read/write/cleanup; Records; write per-item results | `GetItem`, `UpdateItem` | Read the Google secret; clear scraper-owned processed-file rows and vectors |
| Report | Read run inputs/results; write `report.json` | `GetItem`, `UpdateItem`; `Query` on `sort_children_within_root` | None |
| Failure | None | as Report | None |
| Reconciler | None | as Report, plus `Query` on `query_all_roots` | Describe this state machine's executions |

Content and staging are in the ingest bucket; Records and run files are in the scraper's
metadata bucket, under the same prefixes. No scraper function can start executions: only the
workflow itself may, for its Distributed Map's child executions. Rows are written with
conditional `UpdateItem` only; there is no `PutItem`, `Scan`, or batch write. DynamoDB IAM can't
limit which `item_url`s a function writes, so the conditions in `documents.py` are what keep a
crawl to its own rows.

Content access is confined to the scraper's `pages/`, `files/`, `google_drive/`, `youtube/`,
and `panopto/` paths. Bucket listing always requires a permitted `s3:prefix`; it cannot list
unrelated ingestion content. Plan and Report cannot delete objects or change stored content.
There are no ACL, retention, legal-hold, tagging, or object-version API grants.
Missing-key reads confirm an ambiguous S3 403 through a list of that exact key prefix; an
existing denied object or a denied list remains an authorization error.

Processed-file deletion is restricted by `dynamodb:LeadingKeys` to S3 URIs under the scraper's content paths;
the `ForAllValues` conditions also require the key to be present with `Null: false`.

The workflow reads only run `items.json` objects and writes only its Map-results path. It can
invoke scraper workers and operate its own Distributed Map children. Its service trust is
bound to this account and region. Each Lambda writes only its own pre-created log group;
the account-wide `AWSLambdaBasicExecutionRole` managed policy is removed from scraper roles.
Google-secret access is `GetSecretValue` only, on that secret, for Plan and Download.

OpenSearch uses the required collection-scoped `aoss:APIAccessAll` IAM gate plus a separate
data policy granting just `ReadDocument`/`WriteDocument` on the configured index to Crawl and
Download. There are no index-management grants. These data permissions are **index-wide**:
they cannot enforce a `scraper-file-id` filter or distinguish bulk deletion from other document
writes. The application supplies that filter. Data policies are additive; any other policy
granting these roles broader access still applies. Strict document isolation would require
a separate index or a more restricted cleanup service.

The SDK-action baseline can be regenerated locally with IAM Policy Autopilot (no upload flag):

```sh
DISABLE_IAM_POLICY_AUTOPILOT_TELEMETRY=true uvx iam-policy-autopilot@latest generate-policies \
  "$PWD/src/scraper/i2cc_scraper/aws/handlers.py" \
  "$PWD/src/scraper/i2cc_scraper/aws/documents.py" \
  "$PWD/src/scraper/i2cc_scraper/aws/s3store.py" \
  "$PWD/src/scraper/i2cc_scraper/aws/invalidate.py" \
  --region us-east-1 --service-hints s3 dynamodb secretsmanager stepfunctions states --pretty
```

That generated baseline includes optional SDK features and dynamically resolved resources;
it is not a deployable least-privilege policy. The CDK construct narrows it to the actual
handlers, encryption settings, table, prefixes, secret, and state machine. Synthesized-policy
regression tests check those boundaries; Moto tests check runtime behavior, **not IAM
enforcement**. No live permissions are changed by running either test suite.

`.venv/bin/python -m pytest` also runs the S3 store and the handlers end to end against Moto's
in-process S3 and DynamoDB (`tests/scraper/test_s3store.py`, `tests/scraper/test_handlers.py`), plus
the documents table's rules: claims, levels, folders, shared URLs, fencing, and closing a crawl
(`tests/scraper/test_documents.py`).
Each test gets fresh mocked state and dummy credentials; configured AWS endpoints and profiles
are ignored. `tests/scraper/test_cdk_scraper.py` synthesizes the construct
locally when `aws-cdk-lib` is installed; it does not build images or deploy resources.

## Configuration

Settings live in `i2cc_scraper.config.Config`, read from `I2CC_*` environment variables (e.g.
`I2CC_TIMEOUT=60`, `I2CC_MAX_PAGES=500`) or passed in code.

* `I2CC_ALLOWED_START_DOMAINS=internet2.edu,...` — only these domains (and subdomains) may be
  crawled. Unset means any; **set it wherever URLs come from users.**
* Requests to private/internal addresses (`10.*`, `127.*`, `169.254.169.254`, ...) are refused,
  including after redirects. `I2CC_BLOCK_PRIVATE_ADDRESSES=0` turns that off (local testing only).

Google Drive uses a service account if one is configured, else public links:
`I2CC_GOOGLE_CREDENTIALS_JSON` (the key JSON itself — e.g. injected from a secrets manager),
`GOOGLE_APPLICATION_CREDENTIALS` (a key file), `--credentials KEY.json`, or `./credentials.json`
(command line only). Share private Drive folders with the service account's email.

## Develop

```sh
.venv/bin/python -m pytest
```

Tests use a local HTTP server and fakes for Drive and yt-dlp — no network, no credentials.
S3 and DynamoDB come from Moto's in-process mocks, so every test runs with the default command. `tests/scraper/test_store.py` is the contract every `Store` passes.
`ingest_utils/scraper/tui.py` is a terminal UI for trying things out (`pip install -e
'src/scraper[tui]'`, `python ingest_utils/scraper/tui.py --out downloads`); it
isn't part of the package. It uses the same store, so a run reports what the cache did: each
document goes `Queued → Checking → Downloading` (only if bytes are really fetched) and ends as
`New`, `Updated` or `Unchanged`, with a line saying whether anything was downloaded. Use the same
`--out` folder to see cache hits across sessions.

**Never commit secrets.** `credentials.json`, `.env`, and the `.kiro/` / `.codex/` MCP configs
are git-ignored.
