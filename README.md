# Abe — Internet2 Cloud Community Assistant

Abe (**A**nswers **B**y **E**xperts) is a serverless RAG chatbot built for the research and education community by the research and education community (CalPoly, Internet2, and AWS). It answers questions from a curated knowledge base of webinar recordings, Confluence pages, and supporting documents from years of and hundreds of hours of presentations on cloud topics by research and education professionals. This repository (`i2ccc`) contains the full stack: ingestion pipeline, RAG backend, React frontend, and AWS CDK infrastructure.

[![Watch the conference talk — project background and live demo](https://img.youtube.com/vi/Ct1JDdvBuJs/hqdefault.jpg)](https://youtu.be/Ct1JDdvBuJs)

*Conference talk — project background and a live demo of Abe.*

> **Scope.** Abe's knowledge base is drawn from **NET+ AWS**, **NET+ GCP**, **CICP**, and the **CCCG**. Redeploying against the same content offers no benefit; the code is published so your institutions can adapt parts of the architecture to similar use cases.

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Deployment](#deployment)
- [Document Ingestion](#document-ingestion)
- [Operations](#operations)
- [Optional Features](#optional-features)
- [License & Attribution](#license--attribution)

## Overview

- **Retrieval-augmented answers.** Questions are routed through a query classifier, vector-searched against an OpenSearch Serverless index, optionally filtered to a specific cloud platform (AWS / GCP / Azure), and answered by an LLM with inline citations to source documents.
- **Conversation memory.** Multi-turn history is persisted per session in DynamoDB with configurable turn and character limits.
- **Source attribution.** Every cited claim links back to the source document in the response UI.
- **Feedback capture.** Thumbs up/down ratings and free-text feedback are written to DynamoDB for review.
- **SSO-ready.** Optional Cognito + SAML federation gates the frontend behind an institutional IdP.

## Architecture

All infrastructure is defined with AWS CDK (Python) in [cdk/](cdk/) and deployed as a single stack.

**Frontend** — React + TypeScript SPA built with Vite, hosted in S3 behind CloudFront with an Origin Access Identity. WAF protects the distribution with the AWS managed common ruleset, SQL injection ruleset, and per-IP rate limiting. An optional ACM certificate enables a custom domain.

**Auth** — Cognito User Pool federated to a SAML IdP. The frontend uses the Authorization Code flow against the Cognito hosted UI; tokens are validated in the proxy Lambda.

**API** — Two API Gateway endpoints:
- A **proxy** Lambda fronts the chat API, validates Cognito tokens (when SAML is enabled), and injects the upstream API key from SSM Parameter Store so secrets never reach the browser.
- A **RAG** Lambda performs classification, retrieval, filtering, and generation against Bedrock.

**Retrieval & generation** — Bedrock models (configurable in `config.yaml`):
- Chat: `anthropic.claude-haiku-5-5`
- Classification & document filtering: `anthropic.claude-haiku-5-5`
- Embeddings: `amazon.titan-embed-text-v2:0`

OpenSearch Serverless holds the vector index. Step Functions orchestrate ingestion with configurable concurrency.

**Storage** — S3 for raw documents and the frontend bundle; DynamoDB for processed-file tracking, conversation history, and feedback; SSM Parameter Store for prompts and API keys.

## Prerequisites

- AWS account with credentials configured and `us-east-1` available (required for CloudFront / Lambda@Edge / WAF scope).
- Bootstrapped CDK environment (`cdk bootstrap`).
- Python 3.11+, Node.js 18+, [pnpm](https://pnpm.io/installation), Docker running locally (CDK uses it to bundle Lambda dependencies).
- Bedrock model access in the deploy region for the models listed above (Console → Bedrock → Model access).

## Deployment

### 1. Clone and install

```bash
git clone https://github.com/Internet2/i2ccc.git
cd i2ccc
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp config.yaml.example config.yaml
```

### 2. Adjust config

`config.yaml` ships with sensible defaults, change settings according to your needs.

#### Authentication

**Production (SAML):** `cdk deploy` stops with an error until these are set:

```yaml
cognito_domain_prefix: chatbot-yourorg          # globally unique
saml_idp_name: CorporateSSO
saml_idp_metadata_url: https://idp.example.edu/metadata   # from your IdP admins
saml_attribute_mapping:
  email: http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress
  given_name: http://schemas.xmlsoap.org/ws/2005/05/identity/claims/givenname
  family_name: http://schemas.xmlsoap.org/ws/2005/05/identity/claims/surname
```

After `cdk deploy`, share the `SAMLAcsUrl`, `SAMLEntityId`, and `SPMetadataUrl` outputs with your IdP admins so they can register the app as a SAML Service Provider.

**Dev stacks only (no IdP):** leave out all `saml_*` keys and set a test user instead:

```yaml
dev_user_email: dev@example.com   # must be a real inbox
```

Cognito emails a temporary password to that address; sign in on the Cognito UI and choose a new password. If `saml_idp_metadata_url` is set, `dev_user_email` is ignored. Do not use dev mode for production.

### 3. Deploy infrastructure

```bash
cdk deploy
```

For an existing deployment, leave `SourceScopedDeletion` disabled during the first deployment of the updated scraper and ingestion writers. After earlier crawl and ingestion executions and their media tasks have finished, deploy with `--parameters SourceScopedDeletion=enabled`. Eligible single-document deletes can then run during unrelated ingestion. Parent and bulk deletions continue to use the exclusive lease.

### 4. Deploy the frontend

From the repository root:

```bash
./scripts/deploy-frontend.sh
```

The script reads CDK outputs, builds the Vite bundle, syncs to S3 with cache headers tuned per asset type, and invalidates the CloudFront cache.

## Document Ingestion

The pipeline accepts files dropped into `s3://<bucket>/files-to-process/` and is driven by a Step Functions state machine. Ingestion is idempotent: processed files are tracked in DynamoDB and re-runs skip them unless the cache is reset.

The router writes each run's work list to an S3 manifest. A Distributed Map reads the manifest and sends progress to the parent execution's run record.

### Option A — direct S3 upload

```bash
aws s3 cp ./documents/ s3://<bucket>/files-to-process/ --recursive
```

### Option B — Confluence + Google Drive scraper

Use this when source material lives in a Confluence space with linked Google Drive folders.

1. **Atlassian API token** — create one at <https://id.atlassian.com/manage-profile/security/api-tokens>.
2. **Google service account** — in the Google Cloud Console, enable the Google Drive API, create a service account, download a JSON key. Share the target Drive folders with the service account email (Viewer access).
3. **LibreOffice** — required for converting Office files during ingestion:
   ```bash
   brew install --cask libreoffice          # macOS
   sudo apt-get install libreoffice         # Debian/Ubuntu
   ```
4. **Environment** — in [ingest_utils/confluence_processor/](ingest_utils/confluence_processor/):
   ```bash
   cp names.env.copy names.env
   # Fill in GOOGLE_DRIVE_CREDENTIALS, GOOGLE_API_KEY, CONFLUENCE_API, SERVICE_ACC_SECRET_NAME
   source names.env
   ```
   Add the Confluence URLs to `confluence_urls:` in `config.yaml`.
5. **Run**:
   ```bash
   python confluence_processor.py                       # scrape asset links → CSV
   python google_drive_processor.py                     # pull files from Drive → S3
   python confluence_event_descriptions_to_s3.py        # pull page descriptions → S3
   ```

### Option C — page scraper (staff-submitted URL)

Use this to pull in a web page and everything it links to: the page text, Google Drive/Slides files, website files, and YouTube and Panopto recordings. A Step Functions state machine (`ScraperStateMachineArn` in the CDK outputs, code in [src/scraper/](src/scraper/)) crawls the page and downloads each item with its own Lambda, streaming straight into the bucket under `i2cc-scraper/`. It does not start ingestion; run the next step afterwards.

```bash
aws lambda invoke --region us-east-1 --function-name <ScraperStartFunctionArn> \
    --cli-binary-format raw-in-base64-out \
    --payload '{"url": "https://internet2.edu/...", "depth": 1}' /tmp/scraper-run.json
```

The starter returns `source_id`, `run_id`, `execution_arn`, and `created`. Repeated submissions
of a source while it is active return the same run, including its original depth. The
`ScraperProgressTableName` output identifies the DynamoDB table containing live discovery and
download progress, parent-child relationships, and failures. Detailed runs expire after 30 days;
source records persist. `stored` means the download reached S3; downstream ingestion is separate.

The scraper remains part of the existing `RagChatbotStack` and uses the same bucket,
processed-files table, and Google secret. Deploy through the existing `app.py` / `cdk deploy`
workflow in `us-east-1`. An admin frontend with an IAM role can be granted table reads and
starter invocation with `stack.scraper.grant_frontend_access(admin_role)`. The public chat
frontend/backend receives no scraper grant. No new frontend endpoints are created.

The run's output lists counts and failures; `i2cc-scraper/.runs/<execution name>/report.json` in the bucket has every item's result. Only `internet2.edu` URLs are accepted (`allowed_start_domains` in [cdk/scraper.py](cdk/scraper.py)). Re-running skips what hasn't changed; a file that changed is replaced and its old vectors and processed-files entry are removed, so the next ingestion run re-ingests it.

**Google Drive credentials.** Without them the scraper only reads Drive files that are public. It uses the same service account as the collector, so there is one secret to set and rotate: `content-sync/google-service-credentials`. Load it once from your machine; the key never goes in the repository, an image or an environment variable (the Lambdas receive only the secret's ARN, and only the plan and ingest functions may read it):

```bash
aws secretsmanager put-secret-value --secret-id content-sync/google-service-credentials \
    --secret-string file://credentials.json
```

`credentials.json` and `*.key.json` are git-ignored. Share the Drive folders with the service account's email (Viewer). Lambdas pick up a replaced key when they next start cold.

### Start processing

```bash
cd ingest_utils
python run_step_function.py                  # creates the OpenSearch index if missing, then runs the state machine
python run_step_function.py --reset-cache    # forget previously-processed files and reprocess everything
```

## Operations

### Check ingestion progress

```bash
./scripts/check_processing_status.sh
```

Reports files in DynamoDB, recently processed files, files in S3, and the remaining backlog.

### Test the chatbot

Use the production frontend — the CloudFront or custom-domain URL.

Response quality improves as more documents finish ingestion; partial answers are expected during the initial run.

### Weekly conversation export

Every Monday at 8:00 AM Eastern, an Excel workbook of conversation history is emailed as a download link to whoever is subscribed to the export topic. It is built for product staff who need to read what people asked ABE — and what they rated poorly — without AWS access.

Name the recipients in `config.yaml` — one address or a list — and have each of them confirm the SNS subscription email AWS sends after the first deploy. Leaving this unset means nobody is emailed; it does not fall back to `notification_email`, so conversation data only reaches addresses named for this export:

```yaml
export_notification_email:
  - pm@example.edu
  - programme-lead@example.edu
export_url_expiry_days: 7    # how long the download link stays valid (max 7)
export_retention_days: 90    # optional; unset keeps every export indefinitely
```

Each run exports only messages newer than the previous run, tracked by a watermark in SSM Parameter Store (`/abe/conversation-export/last-exported-timestamp`). With no watermark stored, the whole history is exported — so the first email carries a noticeably larger file than later ones.

The workbook has three sheets:

| Sheet | Contents |
| --- | --- |
| `conversations` | Every message in this export, one per row, with every stored attribute as its own column. Filters are pre-enabled. |
| `all_feedback` | Every rated message ever, repeated in full on every run. Ratings are written onto the original message row without changing its timestamp, so they fall outside the weekly window and would otherwise be missed. |
| `run_info` | What the export covered, for the record. |

The email states that the download link expires in 7 days, and carries two plain S3 console links as the fallback — one to that week's file, one to every export kept in the bucket. Exports are kept indefinitely by default, so those links never go stale, but the reader must be signed in to AWS with read access to the export bucket — grant the recipient console access if they will rely on them.

Note that a presigned URL is signed with the Lambda's temporary credentials, so it can stop working before the stated 7 days if those credentials rotate. The console links are the answer to that; a reliably week-long link would need a dedicated long-lived signing credential or a redirect endpoint in front of the object.

To run one outside the schedule, invoke the function with an empty payload:

```bash
aws lambda invoke --function-name abe-conversation-export \
    --cli-binary-format raw-in-base64-out --payload '{}' /dev/stdout
```

Send `{"full": true, "advance_watermark": false}` instead to re-export the whole history without disturbing the weekly window.

## Optional Features

These are gated by `config.yaml` flags and are inactive by default.

### Custom CloudFront domain

Both fields must be set together; the ACM certificate must be in `us-east-1`:

```yaml
frontend_domain_name: chatbot.example.edu
frontend_certificate_arn: arn:aws:acm:us-east-1:<account>:certificate/<id>
```

## License & Attribution

Released under the [MIT License](LICENSE).

This project began as a fork of an AWS / Cal Poly DxHub [DxHub Innovation Challenge](https://dxhub.calpoly.edu/challenges/) prototype and has since been rewritten and extended by Internet2.
