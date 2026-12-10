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
Panopto recordings aren't fetched again. YouTube videos are fetched again when the quality
setting changes. The default prefers a ready-made MP4 at up to 360p. The scraper checks for
new captions for 14 days after storing a recording without them. It deduplicates YouTube's
automatic captions.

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
ingest bucket    i2cc-scraper/<key>/<hash>-<uuid>/<title>    published files and indexing metadata
                 i2cc-scraper/.staging/<uuid>               downloads in progress (2-day lifecycle)
metadata bucket  i2cc-scraper/<key>.metadata.json           current Record and pending retirements
                 i2cc-scraper/.retirements/<key>/<uuid>     markers for scheduled cleanup
                 i2cc-scraper/.runs/<run id>/...            run files (30-day lifecycle)
```

The metadata bucket is private, enforces TLS, and is retained when the stack is deleted since
its Records are the change-detection cache.

The file name supplies the citation title. The scraper stages every replacement before it
conditionally publishes the new Record. An interrupted upload preserves the prior Record
and its index entries. The retirement worker runs every five minutes and retries cleanup of
superseded S3 objects, processed-file rows, and indexed passages after ingestion readers
release them. Ingestion picks up the new publication on its next run.

* `src/scraper/Dockerfile` — the Lambda image (this directory is the build context).
* `cdk/scraper.py` — the CDK construct, `ScraperPipeline` (its docstring shows how to wire it to
  `RagIngest`). Output: the state machine's ARN.
* Start an execution of the state machine with `{"url": "https://internet2.edu/...", "depth": 1}`
  (`depth` optional, 0-3), or `{"url": <root>, "retry": [<child URLs>]}` to fetch up to 100 of a
  root's children again without moving them out from under it. Its name is the run ID. The execution's output is the summary, and
  `i2cc-scraper/.runs/<execution name>/report.json` in the metadata bucket has every item's result.
  No HTTP endpoint is included: the admin backend that will submit crawls is separate.

### Rollout

Pause new crawls, ingestion runs, and dashboard deletions before updating the scraper,
ingestion processors, and chatbot together. Let queued and recovering deletion jobs reach a
terminal status. Wait for running crawls, ingestion runs, Lambda invocations and media tasks
to finish. Older writers use the previous locking protocol and can outlive their workflow.
Deploy the stack with `cdk deploy`. Verify the journal, retirement worker and Drive
visibility filter before resuming submissions.

Each deletion reserves the selected dashboard entry. During cleanup the worker holds a
lease keyed by the selected URL. Selecting a branch also covers descendants through their
recorded parent links. Independent siblings can be deleted or indexed concurrently.
The full-ingestion lock still limits the stack to one full ingestion run at a time.

#### Rebuild an index that needs reconciliation

Retirement and deletion retain evidence when a publication predates the journal or a bulk
submission has an unresolved outcome. Rebuild to retire the previous index and establish
coverage for the current publications. Recrawls preserve the source's history flag.

1. Deploy the updated stack with its current index name after draining the workloads above.
   Keep scheduled ingestion, crawls, and dashboard deletions paused through cutover.
2. From `ingest_utils`, run `python os_index_creator.py --prepare-rebuild`. Set
   `opensearch_index_name` in `config.yaml` to the printed name and deploy that configuration.
   The stack routes search and writers to the fresh index with its own processed-file cache
   and write journal. Each name is used for one physical index. Allow a search maintenance
   window, since the chatbot can return partial results until the index is populated.
3. Run `python run_step_function.py` with its default input. Save the execution ARN, wait for
   the run to finish, and validate the rebuilt search results and document outcomes.
4. Run `python os_index_creator.py --complete-rebuild PREVIOUS_INDEX INGESTION_EXECUTION_ARN`
   with the exact former index name. The command checks the routed-file results and the source
   inventory recorded by that run. Every intended dashboard publication must be covered or
   explicitly excluded as restricted Drive content, retired content, or an unsupported format.
   Resolve missing manifests, validation errors, and other routing failures before rerunning
   ingestion. Completion deletes the previous index and records coverage on the new index.
   You can retry completion with the same arguments after an interrupted response.

For a split video whose original is absent, coverage requires every numbered part and an
expected part count recorded on each one. For a legacy or incomplete set, restore the verified
source video at the original object key in its scraper Record. Check the bytes against the
recorded `content_sha256` and use the publication's original S3 object metadata.
Run full ingestion again to process the original and regenerate counted parts where needed.

The retirement schedule resumes eligible cleanup after completion. Retry dashboard deletions
that need repair. Use another fresh index for later rebuilds, including after a cutover that
has already removed the previous index.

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
| Crawl | Read/write/cleanup for content and Records, write/delete retirement markers, write `crawl.json` | `GetItem`, `UpdateItem` | Check ingestion leases, reconcile index writes, clear retired processed-file rows and vectors |
| Plan | Read `crawl.json` and current Drive Records, write `items.json` and `plan.json` | `GetItem`, `UpdateItem`, `DeleteItem` for links that list as folders | Read the configured Google secret |
| Download | Read/write/cleanup for content, staging and Records, write/delete retirement markers, write per-item results | `GetItem`, `UpdateItem` | Read the Google secret, check ingestion leases, reconcile index writes, clear retired processed-file rows and vectors |
| Report | Read run inputs/results; write `report.json` | `GetItem`, `UpdateItem`; `Query` on `sort_children_within_root` | None |
| Failure | None | as Report | None |
| Reconciler | None | as Report, plus `Query` on `query_all_roots` | Describe this state machine's executions |
| Retirement | Read and update Records, list and delete markers and retired content, delete completed tombstones | Read and check ownership | Check ingestion leases, reconcile index writes, clear retired processed-file rows and vectors |

The state machine role starts its Distributed Map child executions. Writers also use
`ConditionCheckItem` on the documents table to verify the ownership path when admitting work.

Content access is confined to the scraper's `pages/`, `files/`, `google_drive/`, `youtube/`,
and `panopto/` paths and their quarantine paths. Bucket listing requires a permitted `s3:prefix`.
Plan and Report can write run files.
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
data policy granting `ReadDocument` and `WriteDocument` on the configured index to Crawl,
Download, Retirement, and the deletion worker. The policy applies to the entire index. The
application scopes cleanup to scraper file identities and IDs from the journal.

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
* Guarded mode connects HTTP(S) requests to validated public addresses and applies the same
  check to redirects. YouTube uses direct HTTP(S) media and captions in this mode, so videos
  requiring segmented downloads or stream merging can be unavailable. For local testing,
  `I2CC_BLOCK_PRIVATE_ADDRESSES=0` enables the full yt-dlp download path.

AWS sets `I2CC_REQUIRE_PUBLIC_DRIVE=true`. With a service account, Drive checks for an
`anyone` permission before importing a file. Without credentials, publication requires a
successful anonymous download. For local runs, configure a service account with
`I2CC_GOOGLE_CREDENTIALS_JSON`, `GOOGLE_APPLICATION_CREDENTIALS`, or `--credentials KEY.json`.
The command-line tools also look for `./credentials.json`.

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
