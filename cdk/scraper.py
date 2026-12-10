"""CDK construct for the i2ccc stack: a state machine that takes a staff-submitted URL, crawls it,
and downloads what it links to into the ingest bucket, ready for DataIngestionStateMachine.

    Crawl -> Plan -> IngestEachItem (Distributed Map, one Lambda per item) -> Report

Start an execution with {"url": "https://internet2.edu/...", "depth": 1} (depth optional, 0-3).
Its first step claims the URL as a root in the admin dashboard's documents table and fails while
another crawl of it is in progress; every step then reports into that table. The workflow's
output is the run's summary (counts, failures, the S3 key of the full report). It doesn't start
ingestion: what it stores is picked up by the next ingestion run.

Lives in i2ccc's cdk/; create it next to RagIngest, e.g.:

    ScraperPipeline(self, "Scraper",
        input_assets_bucket=ingest.input_assets_bucket,
        processed_files_table=ingest.processed_files_table,
        documents_table=admin_api.documents_table,
        opensearch_endpoint=ingest.opensearch_endpoint, opensearch_index_name=index_name,
        opensearch_collection_arn=ingest.collection_arn,
        google_credentials_secret=content_sync_google_secret)
"""
from aws_cdk import ArnFormat, CfnOutput, Duration, RemovalPolicy, Size, Stack
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_ecr_assets as ecr_assets
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as event_targets
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_lambda_event_sources as lambda_events
from aws_cdk import aws_logs as logs
from aws_cdk import aws_opensearchserverless as aoss
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_secretsmanager as secretsmanager
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_stepfunctions_tasks as tasks
from constructs import Construct

from .admin_api import DELETION_QUEUE_INDEX


class _RunItemsReader(sfn.S3JsonItemReader):
    """The dynamic key always resolves to a run's plan, never an arbitrary bucket object."""
    def __init__(self, *, bucket, prefix):
        super().__init__(bucket=bucket, key=sfn.JsonPath.string_at("$.items_key"))
        self._items_arn = bucket.arn_for_objects(f"{prefix}.runs/*/items.json")

    def provide_policy_statements(self):
        return [iam.PolicyStatement(actions=["s3:GetObject"], resources=[self._items_arn])]


class _MapResultsWriter(sfn.ResultWriter):
    def provide_policy_statements(self):
        return [iam.PolicyStatement(
            actions=["s3:GetObject", "s3:PutObject", "s3:ListMultipartUploadParts",
                     "s3:AbortMultipartUpload"],
            resources=[self.bucket.arn_for_objects(f"{self.prefix}/*")],
        )]


class ScraperPipeline(Construct):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        input_assets_bucket: s3.Bucket,
        processed_files_table: dynamodb.ITable,
        documents_table: dynamodb.ITable,
        opensearch_endpoint: str,
        opensearch_index_name: str,
        opensearch_collection_arn: str,
        opensearch_collection_name: str,
        lock_table: dynamodb.ITable | None = None,
        deletions_table: dynamodb.ITable | None = None,
        index_writes_table: dynamodb.ITable | None = None,
        source_scoped_deletion: str = "disabled",
        code_directory: str = "src/scraper",   # the Lambda image's build context
        google_credentials_secret: secretsmanager.ISecret | None = None,
        key_prefix: str = "i2cc-scraper/",
        allowed_start_domains: tuple[str, ...] = ("internet2.edu",),
        max_concurrency: int = 4,
        # Fixed name, so other constructs can reference the state machine before it exists
        state_machine_name: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)
        if not key_prefix or key_prefix.startswith("/") or any(c in key_prefix for c in "*?"):
            raise ValueError("key_prefix must be a nonempty, literal S3 prefix")
        key_prefix = key_prefix.rstrip("/") + "/"
        for name in (opensearch_collection_name, opensearch_index_name):
            if not name or name == "_all" or any(c in name for c in "*?/, "):
                raise ValueError("OpenSearch collection/index must be a single literal name")
        bucket = input_assets_bucket
        # The scraper's own metadata: each item's Record (what was stored and how to tell it
        # changed) and each run's working files. Kept out of the ingest bucket, which then holds
        # only what is ingested. Records are the change-detection cache, so the bucket is kept.
        self.metadata_bucket = s3.Bucket(
            self, "MetadataBucket",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.RETAIN,
        )
        metadata = self.metadata_bucket
        # Downloads in progress, and each run's working files, don't outlive their use.
        bucket.add_lifecycle_rule(
            prefix=f"{key_prefix}.staging/",
            expiration=Duration.days(2),
            abort_incomplete_multipart_upload_after=Duration.days(1),
        )
        metadata.add_lifecycle_rule(prefix=f"{key_prefix}.runs/", expiration=Duration.days(30))

        storage_environment = {
            "SCRAPER_BUCKET": bucket.bucket_name,
            "SCRAPER_METADATA_BUCKET": metadata.bucket_name,
            "SCRAPER_PREFIX": key_prefix,
            "DOCUMENTS_TABLE": documents_table.table_name,
            "I2CC_ALLOWED_START_DOMAINS": ",".join(allowed_start_domains),
            "I2CC_BLOCK_PRIVATE_ADDRESSES": "true",
            "I2CC_REQUIRE_PUBLIC_DRIVE": "true",
        }
        if index_writes_table is not None:
            storage_environment["INDEX_WRITES_TABLE"] = index_writes_table.table_name
        def function(name: str, step: str, memory: int, *, storage=True,
                     **options) -> lambda_.DockerImageFunction:
            environment = (dict(storage_environment) if storage else {
                "DOCUMENTS_TABLE": documents_table.table_name,
                "I2CC_ALLOWED_START_DOMAINS": ",".join(allowed_start_domains),
            })
            if lock_table is not None:
                environment["LOCK_TABLE"] = lock_table.table_name
            if step in ("crawl", "ingest", "delete", "retire"):
                environment.update(PROCESSED_FILES_TABLE=processed_files_table.table_name,
                                   OPENSEARCH_ENDPOINT=opensearch_endpoint,
                                   INDEX_NAME=opensearch_index_name)
            if step in ("plan", "ingest") and google_credentials_secret is not None:
                environment["GOOGLE_CREDENTIALS_SECRET"] = google_credentials_secret.secret_arn
            log_group = logs.LogGroup(
                self, f"{name}Logs", retention=logs.RetentionDays.ONE_MONTH,
                removal_policy=RemovalPolicy.DESTROY,
            )
            fn = lambda_.DockerImageFunction(
                self,
                name,
                code=lambda_.DockerImageCode.from_image_asset(
                    directory=code_directory,
                    file="Dockerfile",
                    platform=ecr_assets.Platform.LINUX_AMD64,
                    cmd=[f"i2cc_scraper.aws.handlers.{step}"],
                ),
                memory_size=memory,
                timeout=Duration.minutes(15),
                environment=environment,
                log_group=log_group,
                **options,
            )
            # CDK creates these roles at their existing paths. Replace the default
            # account-wide logging policy with writes to this function's own log group.
            fn.role.node.default_child.add_property_deletion_override("ManagedPolicyArns")
            log_group.grant_write(fn)
            return fn

        crawl_fn = function("CrawlFunction", "crawl", 1024)
        plan_fn = function("PlanFunction", "plan", 1024)
        ingest_fn = function("IngestFunction", "ingest", 2048,
                             ephemeral_storage_size=Size.gibibytes(10))
        report_fn = function("ReportFunction", "report", 512)
        failure_fn = function("FailureFunction", "execution_status", 512, storage=False)

        def writer_permissions(fn):
            if lock_table is None:
                return
            fn.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:ConditionCheckItem"], resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringLike": {
                    "dynamodb:LeadingKeys": ["ingest-lock", "scraper-run#*", "source-delete#*"],
                },
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))
            fn.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem"], resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": ["scraper-run#*"]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))
            fn.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"],
                resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": ["writer#scraper#*", "scraper-run#*"]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))

        for fn in (crawl_fn, plan_fn, ingest_fn, report_fn, failure_fn):
            writer_permissions(fn)

        # Runtime policy baseline: IAM Policy Autopilot; resources and optional API
        # permissions narrowed per handler (see the README's permissions section).

        # The admin dashboard's documents table (owned by the admin API construct). Rows are
        # changed with conditional UpdateItem only; Plan also drops the row of a link that
        # turned out to be a folder, and the steps that finish a run query its indexes.
        def documents_access(fn, *, delete=False, indexes=()):
            fn.add_environment("TRACK_SOURCE_INGESTION", "true")
            fn.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem", "dynamodb:UpdateItem"]
                + (["dynamodb:DeleteItem"] if delete else []),
                resources=[documents_table.table_arn],
            ))
            if indexes:
                fn.add_to_role_policy(iam.PolicyStatement(
                    actions=["dynamodb:Query"],
                    resources=[f"{documents_table.table_arn}/index/{name}" for name in indexes],
                ))

        documents_access(crawl_fn)
        documents_access(plan_fn, delete=True)
        documents_access(ingest_fn)
        documents_access(report_fn, indexes=["sort_children_within_root"])
        documents_access(failure_fn, indexes=["sort_children_within_root"])

        def objects(fn, actions, patterns, target=bucket):
            fn.add_to_role_policy(iam.PolicyStatement(
                actions=actions, resources=[target.arn_for_objects(p) for p in patterns],
            ))

        def list_prefixes(fn, patterns, target=bucket):
            fn.add_to_role_policy(iam.PolicyStatement(
                actions=["s3:ListBucket"], resources=[target.bucket_arn],
                conditions={"StringLike": {"s3:prefix": patterns}},
            ))

        content = [f"{key_prefix}{kind}/*" for kind in (
            "pages", "files", "google_drive", "youtube", "panopto")]
        quarantined = ["quarantine/" + pattern for pattern in content]
        retirement_markers = [f"{key_prefix}.retirements/*"]
        runs = f"{key_prefix}.runs/*/"
        for fn, staging in ((crawl_fn, []), (ingest_fn, [f"{key_prefix}.staging/*"])):
            # Content (and staging) in the ingest bucket; each item's Record, under the same
            # keys, in the metadata bucket.
            objects(fn, ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                         "s3:AbortMultipartUpload"], content + quarantined + staging)
            list_prefixes(fn, content + quarantined)
            objects(fn, ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], content, metadata)
            objects(fn, ["s3:PutObject", "s3:DeleteObject"], retirement_markers, metadata)
            list_prefixes(fn, content, metadata)
            if bucket.encryption_key is not None:
                bucket.encryption_key.grant(fn, "kms:Decrypt", "kms:GenerateDataKey")
        # Run files are in the metadata bucket only.
        objects(crawl_fn, ["s3:PutObject"], [runs + "crawl.json"], metadata)
        objects(ingest_fn, ["s3:PutObject"], [runs + "results/*.json"], metadata)
        plan_inputs = [runs + "crawl.json", f"{key_prefix}google_drive/*.metadata.json"]
        objects(plan_fn, ["s3:GetObject"], plan_inputs, metadata)
        objects(plan_fn, ["s3:PutObject"], [runs + "items.json", runs + "plan.json"], metadata)
        list_prefixes(plan_fn, [*plan_inputs, f"{key_prefix}google_drive/"], metadata)
        report_inputs = [runs + name for name in (
            "crawl.json", "items.json", "plan.json", "results/*.json")]
        objects(report_fn, ["s3:GetObject"], report_inputs, metadata)
        objects(report_fn, ["s3:PutObject"], [runs + "report.json"], metadata)
        list_prefixes(report_fn, report_inputs, metadata)

        # Pages (crawl) and downloads (ingest) can replace stored files: they clear the
        # replaced file's processed-files entry and its vectors.
        retire_fn = None
        if lock_table is not None:
            retire_fn = function("PublicationRetirementFunction", "retire", 512, reserved_concurrent_executions=1)
            writer_permissions(retire_fn)
            records = [pattern + ".metadata.json" for pattern in content]
            objects(retire_fn, ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], records, metadata)
            objects(retire_fn, ["s3:DeleteObject"], retirement_markers, metadata)
            list_prefixes(retire_fn, records + retirement_markers, metadata)
            objects(retire_fn, ["s3:DeleteObject"], content + quarantined)
            list_prefixes(retire_fn, content + quarantined)
            events.Rule(
                self, "ResumePublicationRetirements", schedule=events.Schedule.rate(Duration.minutes(5)),
                targets=[event_targets.LambdaFunction(retire_fn, max_event_age=Duration.minutes(10), retry_attempts=2)],
            )

        def journal_cleanup_permissions(fn):
            if index_writes_table is not None:
                fn.add_to_role_policy(iam.PolicyStatement(
                    actions=["dynamodb:Query", "dynamodb:GetItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"],
                    resources=[index_writes_table.table_arn],
                ))

        publication_functions = (crawl_fn, ingest_fn) if retire_fn is None else (crawl_fn, ingest_fn, retire_fn)
        for fn in publication_functions:
            journal_cleanup_permissions(fn)
            if lock_table is not None:
                fn.add_to_role_policy(iam.PolicyStatement(actions=["dynamodb:Scan"], resources=[lock_table.table_arn]))
                fn.add_to_role_policy(iam.PolicyStatement(
                    actions=["dynamodb:GetItem"], resources=[lock_table.table_arn],
                    conditions={"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": ["ingest-lock"]},
                                "Null": {"dynamodb:LeadingKeys": "false"}},
                ))
            fn.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:DeleteItem"], resources=[processed_files_table.table_arn],
                conditions={
                    "ForAllValues:StringLike": {"dynamodb:LeadingKeys": [
                        f"s3://{bucket.bucket_name}/{p}" for p in content + quarantined]},
                    "Null": {"dynamodb:LeadingKeys": "false"},
                },
            ))
            fn.add_to_role_policy(
                iam.PolicyStatement(actions=["aoss:APIAccessAll"],
                                    resources=[opensearch_collection_arn])
            )
        if google_credentials_secret is not None:
            for fn in (plan_fn, ingest_fn):   # listing Drive folders, downloading Drive files
                fn.add_to_role_policy(iam.PolicyStatement(
                    actions=["secretsmanager:GetSecretValue"],
                    resources=[google_credentials_secret.secret_arn],
                ))
                if google_credentials_secret.encryption_key is not None:
                    google_credentials_secret.encryption_key.grant_decrypt(fn)

        search_principals = [fn.role.role_arn for fn in publication_functions]
        if deletions_table is not None:
            if lock_table is None:
                raise ValueError("Document deletion requires the shared writer lock table")
            worker = function("DocumentDeletionWorker", "delete", 1024, reserved_concurrent_executions=1)
            worker.add_environment("DELETIONS_TABLE", deletions_table.table_name)
            worker.add_environment("DELETION_QUEUE_INDEX", DELETION_QUEUE_INDEX)
            worker.add_environment("SOURCE_SCOPED_DELETION", source_scoped_deletion)
            journal_cleanup_permissions(worker)
            worker.add_event_source(lambda_events.DynamoEventSource(
                deletions_table, starting_position=lambda_.StartingPosition.TRIM_HORIZON,
                batch_size=1, retry_attempts=2, max_record_age=Duration.hours(1),
                filters=[lambda_.FilterCriteria.filter({"eventName": ["INSERT"]})],
            ))
            events.Rule(
                self, "RecoverInterruptedDeletions", schedule=events.Schedule.rate(Duration.minutes(1)),
                targets=[event_targets.LambdaFunction(
                    worker, event=events.RuleTargetInput.from_object({"resume_abandoned": True}),
                    max_event_age=Duration.minutes(5), retry_attempts=2,
                )],
            )
            worker.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem", "dynamodb:UpdateItem"], resources=[deletions_table.table_arn],
            ))
            worker.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:Query"], resources=[f"{deletions_table.table_arn}/index/{DELETION_QUEUE_INDEX}"],
            ))
            worker.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem", "dynamodb:Scan", "dynamodb:UpdateItem", "dynamodb:DeleteItem"],
                resources=[documents_table.table_arn],
            ))
            worker.add_to_role_policy(iam.PolicyStatement(actions=["dynamodb:Scan"], resources=[lock_table.table_arn]))
            worker.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:DeleteItem", "dynamodb:ConditionCheckItem"],
                resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": ["ingest-lock"]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))
            worker.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:ConditionCheckItem"],
                resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": ["source-delete#*"]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))
            worker.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem"],
                resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": ["delete-target#*"]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))

            removable = content + quarantined
            textract_outputs = [f"textract-output/{bucket.bucket_name}/{pattern}" for pattern in removable]
            objects(worker, ["s3:DeleteObject"], removable + textract_outputs)
            list_prefixes(worker, removable + textract_outputs)
            records = [pattern + ".metadata.json" for pattern in content]
            objects(worker, ["s3:GetObject", "s3:DeleteObject"], records, metadata)
            list_prefixes(worker, records, metadata)
            plans = [f"{key_prefix}.runs/.deletions/*/*.json"]
            objects(worker, ["s3:GetObject", "s3:PutObject"], plans, metadata)
            list_prefixes(worker, plans, metadata)
            worker.add_to_role_policy(iam.PolicyStatement(actions=["dynamodb:Scan"],
                                                           resources=[processed_files_table.table_arn]))
            worker.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem", "dynamodb:DeleteItem"], resources=[processed_files_table.table_arn],
                conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": [
                    f"s3://{bucket.bucket_name}/{pattern}" for pattern in removable]},
                    "Null": {"dynamodb:LeadingKeys": "false"}},
            ))
            worker.add_to_role_policy(iam.PolicyStatement(actions=["aoss:APIAccessAll"],
                                                           resources=[opensearch_collection_arn]))
            search_principals.append(worker.role.role_arn)

        # IAM APIAccessAll is a required collection gate, not an index permission.
        # The separate data policy grants only search + document cleanup on this index.
        aoss.CfnAccessPolicy(
            self, "IndexCleanupAccess", type="data", name=f"scraper-{self.node.addr[-16:]}",
            policy=Stack.of(self).to_json_string([{
                "Rules": [{"ResourceType": "index",
                           "Resource": [f"index/{opensearch_collection_name}/{opensearch_index_name}"],
                           "Permission": ["aoss:DescribeIndex", "aoss:ReadDocument", "aoss:WriteDocument"]}],
                "Principal": search_principals,
            }]),
        )

        crawl = tasks.LambdaInvoke(
            self,
            "Crawl",
            lambda_function=crawl_fn,
            payload=sfn.TaskInput.from_object({
                "input": sfn.JsonPath.object_at("$"),
                "run_id": sfn.JsonPath.string_at("$$.Execution.Name"),
                "execution_arn": sfn.JsonPath.string_at("$$.Execution.Id"),
            }),
            payload_response_only=True,
        )
        plan = tasks.LambdaInvoke(self, "Plan", lambda_function=plan_fn,
                                  payload_response_only=True)
        ingest = tasks.LambdaInvoke(self, "Ingest", lambda_function=ingest_fn,
                                    payload_response_only=True)
        # A temporary failure (rate limit, 5xx, a conflicting writer) is tried again later.
        ingest.add_retry(
            errors=["TransientError"],
            interval=Duration.minutes(1),
            max_attempts=3,
            backoff_rate=3,
            jitter_strategy=sfn.JitterType.FULL,
        )
        each_item = sfn.DistributedMap(
            self,
            "IngestEachItem",
            item_reader=_RunItemsReader(bucket=metadata, prefix=key_prefix),
            item_selector={
                "run_id": sfn.JsonPath.string_at("$.run_id"),
                "url": sfn.JsonPath.string_at("$.url"),       # the crawl's root
                "item": sfn.JsonPath.object_at("$$.Map.Item.Value"),
            },
            max_concurrency=max_concurrency,
            tolerated_failure_percentage=100,   # Report lists what didn't make it
            # Item outputs go to S3, not into the state (limited to 256 KB).
            result_writer=_MapResultsWriter(bucket=metadata, prefix=f"{key_prefix}.runs/map-results"),
            result_path=sfn.JsonPath.DISCARD,
        )
        each_item.item_processor(ingest)
        report = tasks.LambdaInvoke(self, "Report", lambda_function=report_fn,
                                    payload_response_only=True)
        record_failure = tasks.LambdaInvoke(
            self, "RecordFailure", lambda_function=failure_fn, payload_response_only=True,
            payload=sfn.TaskInput.from_object({
                "run_id": sfn.JsonPath.string_at("$$.Execution.Name"),
                # Every step's input carries the root: the execution input, then each output.
                "url": sfn.JsonPath.string_at("$.url"),
                "failure": sfn.JsonPath.object_at("$.failure"),
            }),
        )
        record_failure.next(sfn.Fail(self, "ScraperFailed"))
        for task in (crawl, plan, each_item, report):
            task.add_catch(record_failure, result_path="$.failure")

        self.state_machine = sfn.StateMachine(
            self,
            "ScraperStateMachine",
            state_machine_name=state_machine_name,
            definition_body=sfn.DefinitionBody.from_chainable(
                crawl.next(plan).next(each_item).next(report)
            ),
            timeout=Duration.hours(6),
        )
        # Exact physical name is generated by CloudFormation. Using its Ref here
        # would create a role <-> state machine cycle, so bind trust to this account/region.
        self.state_machine.role.node.default_child.assume_role_policy_document = {
            "Version": "2012-10-17", "Statement": [{
                "Effect": "Allow", "Action": "sts:AssumeRole",
                "Principal": {"Service": "states.amazonaws.com"},
                "Condition": {
                    "StringEquals": {"aws:SourceAccount": Stack.of(self).account},
                    "ArnLike": {"aws:SourceArn": Stack.of(self).format_arn(
                        service="states", resource="stateMachine", resource_name="*",
                        arn_format=ArnFormat.COLON_RESOURCE_NAME)},
                },
            }],
        }

        execution_arn = Stack.of(self).format_arn(
            service="states", resource="execution",
            resource_name=f"{self.state_machine.state_machine_name}:*",
            arn_format=ArnFormat.COLON_RESOURCE_NAME,
        )
        # Closes crawls whose execution ended without Report running (a timeout, an abort, a task
        # killed mid-way), from execution events and a schedule that catches lost events.
        reconcile_fn = function("ReconcileFunction", "execution_status", 512, storage=False)
        writer_permissions(reconcile_fn)
        documents_access(reconcile_fn, indexes=["query_all_roots", "sort_children_within_root"])
        reconcile_fn.add_environment("SCRAPER_STATE_MACHINE_ARN",
                                     self.state_machine.state_machine_arn)
        reconcile_fn.add_to_role_policy(iam.PolicyStatement(
            actions=["states:DescribeExecution"], resources=[execution_arn],
        ))
        events.Rule(
            self, "ExecutionStatusChanges",
            event_pattern=events.EventPattern(
                source=["aws.states"], detail_type=["Step Functions Execution Status Change"],
                detail={"stateMachineArn": [self.state_machine.state_machine_arn],
                        "status": ["SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"]},
            ),
            targets=[event_targets.LambdaFunction(reconcile_fn)],
        )
        events.Rule(self, "ReconcileActiveRuns", schedule=events.Schedule.rate(Duration.minutes(5)),
                    targets=[event_targets.LambdaFunction(reconcile_fn)])
        CfnOutput(self, "ScraperMetadataBucketName", value=metadata.bucket_name)

        CfnOutput(
            self,
            "ScraperStateMachineArn",
            value=self.state_machine.state_machine_arn,
            description='Start with {"url": "<page>", "depth": 1} to scrape a page into the '
                        "ingest bucket",
        )
