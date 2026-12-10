import json
import re

from aws_cdk import (
    CfnOutput,
    Duration,
    Fn,
    RemovalPolicy,
    Size,
    Stack,
    SymlinkFollowMode,
)
from aws_cdk import (
    aws_dynamodb as dynamodb,
)
from aws_cdk import (
    aws_ec2 as ec2,
)
from aws_cdk import (
    aws_ecr_assets as ecr_assets,
)
from aws_cdk import (
    aws_ecs as ecs,
)
from aws_cdk import (
    aws_iam as iam,
)
from aws_cdk import (
    aws_lambda as lambda_,
)
from aws_cdk import (
    aws_logs as logs,
)
from aws_cdk import (
    aws_opensearchserverless as aws_opss,
)
from aws_cdk import (
    aws_s3 as s3,
)
from aws_cdk import (
    aws_stepfunctions as sfn,
)
from aws_cdk import (
    aws_stepfunctions_tasks as tasks,
)
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from constructs import Construct

from .paths import PROJECT_ROOT

LOCK_KEY = "ingest-lock"
REBUILD_SUFFIX = re.compile(r".+-rebuild-([0-9a-f]{32})")

# Every ingest image is built with src/ingest as the Docker context so its
# Dockerfile can COPY the shared helpers from shared_utils/. CDK hashes the whole
# context, so each image excludes the other components to avoid needless rebuilds.
INGEST_DIR = str(PROJECT_ROOT / "src/ingest")
INGEST_COMPONENTS = ["audio", "pdf", "routing", "text", "video", "video_chunker"]
SHARED_UTILS_FILES = ["ingest_helpers.py", "opensearch_utils.py"]
ROUTING_VIDEO_PARTS = "shared_utils/video_parts.py"


def _ingest_exclude(
    component: str, shared: list[str], extra: tuple[str, ...] = ()
) -> list[str]:
    """Docker context excludes for one image: other components, unused shared files."""
    return (
        [c for c in INGEST_COMPONENTS if c != component]
        + [f"shared_utils/{f}" for f in SHARED_UTILS_FILES if f not in shared]
        + [ROUTING_VIDEO_PARTS]
        + list(extra)
    )


class RagIngest(Construct):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        opensearch_index_name: str,
        opensearch_collection_name: str,
        embeddings_model_id: str,
        video_text_model_id: str,
        region: str,
        max_concurrency: int,
        step_function_timeout_hours: int,
        chunk_size: str,
        overlap: str,
        scraper_prefix: str = "i2cc-scraper/",
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        #################################################################################
        # CDK FOR THE OPENSEARCH VECTOR DATABASE
        #################################################################################
        collection_name = opensearch_collection_name

        network_security_policy = json.dumps(
            [
                {
                    "Rules": [
                        {
                            "Resource": [f"collection/{collection_name}"],
                            "ResourceType": "dashboard",
                        },
                        {
                            "Resource": [f"collection/{collection_name}"],
                            "ResourceType": "collection",
                        },
                    ],
                    "AllowFromPublic": True,
                }
            ],
            indent=2,
        )

        cfn_network_security_policy = aws_opss.CfnSecurityPolicy(
            self,
            "NetworkSecurityPolicy",
            policy=network_security_policy,
            name=f"{collection_name}-security-policy",
            type="network",
        )

        encryption_security_policy = json.dumps(
            {
                "Rules": [
                    {
                        "Resource": [f"collection/{collection_name}"],
                        "ResourceType": "collection",
                    }
                ],
                "AWSOwnedKey": True,
            },
            indent=2,
        )

        cfn_encryption_security_policy = aws_opss.CfnSecurityPolicy(
            self,
            "EncryptionSecurityPolicy",
            policy=encryption_security_policy,
            name=f"{collection_name}-security-policy",
            type="encryption",
        )

        cfn_collection = aws_opss.CfnCollection(
            self,
            collection_name,
            name=collection_name,
            description="Collection to be used for vector analysis using OpenSearch Serverless",
            type="VECTORSEARCH",  # [SEARCH, TIMESERIES]
        )
        cfn_collection.add_dependency(cfn_network_security_policy)
        cfn_collection.add_dependency(cfn_encryption_security_policy)

        data_access_policy = json.dumps(
            [
                {
                    "Rules": [
                        {
                            "Resource": [f"collection/{collection_name}"],
                            "Permission": [
                                "aoss:CreateCollectionItems",
                                "aoss:DeleteCollectionItems",
                                "aoss:UpdateCollectionItems",
                                "aoss:DescribeCollectionItems",
                            ],
                            "ResourceType": "collection",
                        },
                        {
                            "Resource": [f"index/{collection_name}/*"],
                            "Permission": [
                                "aoss:CreateIndex",
                                "aoss:DeleteIndex",
                                "aoss:UpdateIndex",
                                "aoss:DescribeIndex",
                                "aoss:ReadDocument",
                                "aoss:WriteDocument",
                            ],
                            "ResourceType": "index",
                        },
                    ],
                    "Principal": [
                        f"arn:aws:iam::{Stack.of(self).account}:root"  # Grant access to the AWS account
                    ],
                    "Description": "data-access-rule",
                }
            ],
            indent=2,
        )

        data_access_policy_name = f"{collection_name}-policy"
        assert len(data_access_policy_name) <= 32

        cfn_access_policy = aws_opss.CfnAccessPolicy(
            self,
            "OpssDataAccessPolicy",
            name=data_access_policy_name,
            description="Policy for data access",
            policy=data_access_policy,
            type="data",
        )

        # Removes https:// from Opensearch endpoint
        opensearch_endpoint = Fn.select(
            1, Fn.split("https://", cfn_collection.attr_collection_endpoint)
        )

        collection_arn = cfn_collection.attr_arn

        # Bedrock invoke scope reused across ingest roles: foundation models +
        # inference profiles (a profile-routed model needs the profile ARN too).
        # Replaces AmazonBedrockFullAccess on every role below.
        bedrock_model_resources = [
            "arn:aws:bedrock:*::foundation-model/*",
            f"arn:aws:bedrock:*:{Stack.of(self).account}:inference-profile/*",
        ]

        # Textract has no resource-level scoping, so "*" is required; the point is
        # to grant only the invoke/read actions instead of AmazonTextractFullAccess.
        textract_actions = [
            "textract:StartDocumentAnalysis",
            "textract:GetDocumentAnalysis",
            "textract:StartDocumentTextDetection",
            "textract:GetDocumentTextDetection",
            "textract:AnalyzeDocument",
            "textract:DetectDocumentText",
        ]

        # Create VPC (required for ECS Fargate)
        vpc = ec2.Vpc(
            self,
            "IngestVPC",
            max_azs=2,
            nat_gateways=0,
        )

        # Create S3 bucket
        input_assets_bucket = s3.Bucket(
            self,
            "InputAssetsBucket",
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )
        run_artifacts = s3.Bucket(
            self, "IngestionRunArtifacts",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            lifecycle_rules=[s3.LifecycleRule(expiration=Duration.days(30),
                                              abort_incomplete_multipart_upload_after=Duration.days(1))],
        )

        rebuild = REBUILD_SUFFIX.fullmatch(opensearch_index_name)
        generation = rebuild[1] if rebuild else ""
        processed_files_table = dynamodb.Table(
            self,
            "ProcessedFilesTable" + generation,
            partition_key=dynamodb.Attribute(
                name="s3_uri", type=dynamodb.AttributeType.STRING
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=RemovalPolicy.RETAIN,
        )
        index_writes_table = dynamodb.Table(
            self, "IndexWrites" + generation,
            partition_key=dynamodb.Attribute(name="source_key", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="write_id", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=RemovalPolicy.RETAIN,
        )

        # Add bucket policy for Transcribe access
        input_assets_bucket.add_to_resource_policy(
            iam.PolicyStatement(
                actions=["s3:*"],
                principals=[iam.ServicePrincipal("transcribe.amazonaws.com")],
                resources=[
                    input_assets_bucket.bucket_arn,
                    f"{input_assets_bucket.bucket_arn}/*",
                ],
            )
        )

        #################################################################################
        # ECS CLUSTER AND CONTAINER SETUP
        #################################################################################

        # Create ECS Cluster
        cluster = ecs.Cluster(
            self,
            "IngestCluster",
            vpc=vpc,
            enable_fargate_capacity_providers=True,
        )

        # Create IAM execution role for ECS tasks
        execution_role = iam.Role(
            self,
            "EcsTaskExecutionRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AmazonECSTaskExecutionRolePolicy"
                )
            ],
        )

        # Create IAM task role with necessary permissions
        task_role = iam.Role(
            self,
            "EcsTaskRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com"),
        )

        # Textract + Bedrock: named actions only (was Textract/Bedrock FullAccess)
        task_role.add_to_policy(
            iam.PolicyStatement(actions=textract_actions, resources=["*"])
        )
        task_role.add_to_policy(
            iam.PolicyStatement(
                actions=["bedrock:InvokeModel"],
                resources=bedrock_model_resources,
            )
        )

        # Grant S3 permissions to task role
        input_assets_bucket.grant_read_write(task_role)

        # Add Transcribe permissions
        transcribe_policy = iam.PolicyStatement(
            actions=[
                "transcribe:StartTranscriptionJob",
                "transcribe:GetTranscriptionJob",
                "transcribe:DeleteTranscriptionJob",
            ],
            resources=["*"],
        )
        task_role.add_to_policy(transcribe_policy)

        # Grant DynamoDB permissions to ECS task roles
        task_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "dynamodb:PutItem",
                    "dynamodb:GetItem",
                    "dynamodb:UpdateItem",
                    "dynamodb:DeleteItem",
                    "dynamodb:Query",
                    "dynamodb:Scan",
                ],
                resources=[processed_files_table.table_arn],
            )
        )

        # Add OpenSearch Permissions (scoped to this collection)
        opensearch_policy = iam.PolicyStatement(
            effect=iam.Effect.ALLOW,
            actions=[
                "aoss:APIAccessAll",
            ],
            resources=[collection_arn],
        )
        task_role.add_to_policy(opensearch_policy)

        video_log_group = logs.LogGroup(
            self,
            "VideoLogGroup",
            log_group_name="/ecs/video-service",
            removal_policy=RemovalPolicy.DESTROY,
        )

        audio_log_group = logs.LogGroup(
            self,
            "AudioLogGroup",
            log_group_name="/ecs/audio-service",
            removal_policy=RemovalPolicy.DESTROY,
        )

        routing_lambda = lambda_.Function(
            self,
            "RoutingLambda",
            runtime=lambda_.Runtime.PYTHON_3_13,
            handler="routing.routing_lambda.lambda_handler",
            code=lambda_.Code.from_asset(INGEST_DIR, follow_symlinks=SymlinkFollowMode.EXTERNAL),
            timeout=Duration.minutes(5),
            memory_size=1024,
            environment={
                "DEFAULT_BUCKET": input_assets_bucket.bucket_name,
                "PROCESSED_FILES_TABLE": processed_files_table.table_name,
                "SCRAPER_PREFIX": scraper_prefix.rstrip("/") + "/",
                "INGEST_MANIFEST_BUCKET": run_artifacts.bucket_name,
            },
        )
        status_table = dynamodb.Table(
            self, "IngestionStatus",
            partition_key=dynamodb.Attribute(name="pk", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="sk", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            time_to_live_attribute="expires_at",
            removal_policy=RemovalPolicy.RETAIN,
        )
        status_fn = lambda_.Function(
            self, "IngestionStatusHandler",
            runtime=lambda_.Runtime.PYTHON_3_13,
            handler="routing.ingestion_status.handler",
            code=lambda_.Code.from_asset(INGEST_DIR, exclude=[ROUTING_VIDEO_PARTS],
                                         follow_symlinks=SymlinkFollowMode.EXTERNAL),
            timeout=Duration.minutes(5),
            environment={"INGESTION_STATUS_TABLE": status_table.table_name,
                         "PROCESSED_FILES_TABLE": processed_files_table.table_name},
        )
        routing_lambda.add_environment("INGESTION_STATUS_TABLE", status_table.table_name)
        for fn in (routing_lambda, status_fn):
            status_table.grant_read_write_data(fn)
        status_fn.add_to_role_policy(iam.PolicyStatement(
            actions=["dynamodb:GetItem"], resources=[processed_files_table.table_arn],
        ))

        text_lambda = lambda_.DockerImageFunction(
            self,
            "TextLambda",
            code=lambda_.DockerImageCode.from_image_asset(
                directory=INGEST_DIR,
                follow_symlinks=SymlinkFollowMode.EXTERNAL,
                file="text/Dockerfile",
                asset_name="text-service",
                platform=ecr_assets.Platform.LINUX_AMD64,
                exclude=_ingest_exclude("text", SHARED_UTILS_FILES),
            ),
            timeout=Duration.minutes(1),
            memory_size=128,
            environment={
                "INDEX_NAME": opensearch_index_name,
                "OPENSEARCH_ENDPOINT": opensearch_endpoint,
                "EMBEDDINGS_MODEL_ID": embeddings_model_id,
                "CHUNK_SIZE": chunk_size,
                "OVERLAP": overlap,
                "PROCESSED_FILES_TABLE": processed_files_table.table_name,
            },
        )

        # Create PDF Lambda function using container built from local source
        pdf_lambda = lambda_.DockerImageFunction(
            self,
            "PDFProcessingLambda",
            code=lambda_.DockerImageCode.from_image_asset(
                directory=INGEST_DIR,
                follow_symlinks=SymlinkFollowMode.EXTERNAL,
                file="pdf/Dockerfile",
                asset_name="pdf-service",
                platform=ecr_assets.Platform.LINUX_AMD64,
                exclude=_ingest_exclude("pdf", SHARED_UTILS_FILES),
            ),
            memory_size=2048,  # 2GB memory
            timeout=Duration.minutes(15),
            environment={
                "INDEX_NAME": opensearch_index_name,
                "OPENSEARCH_ENDPOINT": opensearch_endpoint,
                "EMBEDDINGS_MODEL_ID": embeddings_model_id,
                "PROCESSED_FILES_TABLE": processed_files_table.table_name,
            },
            allow_public_subnet=True,
            log_retention=logs.RetentionDays.ONE_WEEK,
        )

        # Add necessary permissions to the PDF Lambda role
        # (named Textract/Bedrock actions instead of the FullAccess managed policies)
        pdf_lambda.add_to_role_policy(
            iam.PolicyStatement(actions=textract_actions, resources=["*"])
        )
        pdf_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=["bedrock:InvokeModel"],
                resources=bedrock_model_resources,
            )
        )
        input_assets_bucket.grant_read_write(pdf_lambda)
        pdf_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=["aoss:APIAccessAll"], resources=[collection_arn]
            )
        )

        input_assets_bucket.grant_read(text_lambda)
        text_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=["bedrock:InvokeModel"],
                resources=bedrock_model_resources,
            )
        )
        text_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=["aoss:APIAccessAll"], resources=[collection_arn]
            )
        )

        # check_file_size and quarantine share one small image (no ffmpeg); each
        # function sets its own handler with a CMD override.
        _light_exclude = _ingest_exclude(
            "video_chunker",
            ["ingest_helpers.py"],
            extra=["video_chunker/chunk_video.py", "video_chunker/Dockerfile"],
        )
        _chunk_exclude = _ingest_exclude(
            "video_chunker",
            ["ingest_helpers.py"],
            extra=[
                "video_chunker/check_file_size.py",
                "video_chunker/quarantine_failed_file.py",
                "video_chunker/Dockerfile.light",
            ],
        )

        # Create file size checker Lambda
        check_file_size_lambda = lambda_.DockerImageFunction(
            self,
            "CheckFileSizeLambda",
            code=lambda_.DockerImageCode.from_image_asset(
                directory=INGEST_DIR,
                follow_symlinks=SymlinkFollowMode.EXTERNAL,
                file="video_chunker/Dockerfile.light",
                cmd=["check_file_size.lambda_handler"],
                asset_name="ingest-light-service",
                platform=ecr_assets.Platform.LINUX_AMD64,
                exclude=_light_exclude,
            ),
            timeout=Duration.minutes(1),
            memory_size=256,
        )
        # Grant minimal permissions: get object metadata to check size
        check_file_size_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=[
                    "s3:GetObject",  # Read object and metadata
                    "s3:GetBucketLocation",  # Required for S3 operations
                ],
                resources=[
                    input_assets_bucket.bucket_arn,  # Bucket itself
                    f"{input_assets_bucket.bucket_arn}/*",  # Objects in bucket
                ],
            )
        )

        # Create video chunking Lambda (Docker image with FFmpeg)
        chunk_video_lambda = lambda_.DockerImageFunction(
            self,
            "ChunkVideoLambda",
            code=lambda_.DockerImageCode.from_image_asset(
                directory=INGEST_DIR,
                follow_symlinks=SymlinkFollowMode.EXTERNAL,
                file="video_chunker/Dockerfile",
                asset_name="video-chunker-service",
                platform=ecr_assets.Platform.LINUX_AMD64,
                exclude=_chunk_exclude,
            ),
            memory_size=10240,  # 10GB memory for large video processing
            timeout=Duration.minutes(15),
            ephemeral_storage_size=Size.mebibytes(
                10240
            ),  # 10GB ephemeral storage for /tmp
            allow_public_subnet=True,
            log_retention=logs.RetentionDays.ONE_WEEK,
        )
        # Grant minimal permissions: get, put, and delete objects only
        chunk_video_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=[
                    "s3:GetObject",  # Download original video
                    "s3:PutObject",  # Upload chunks
                    "s3:DeleteObject",  # Delete original after chunking
                    "s3:GetBucketLocation",  # Required for S3 operations
                ],
                resources=[
                    input_assets_bucket.bucket_arn,  # Bucket itself
                    f"{input_assets_bucket.bucket_arn}/*",  # Objects in bucket
                ],
            )
        )

        # Create quarantine Lambda for failed files
        quarantine_lambda = lambda_.DockerImageFunction(
            self,
            "QuarantineFailedFileLambda",
            code=lambda_.DockerImageCode.from_image_asset(
                directory=INGEST_DIR,
                follow_symlinks=SymlinkFollowMode.EXTERNAL,
                file="video_chunker/Dockerfile.light",
                cmd=["quarantine_failed_file.lambda_handler"],
                asset_name="ingest-light-service",
                platform=ecr_assets.Platform.LINUX_AMD64,
                exclude=_light_exclude,
            ),
            timeout=Duration.minutes(1),
            memory_size=256,
            environment={
                "PROCESSED_FILES_TABLE": processed_files_table.table_name,
            },
        )
        # Grant permissions to copy and delete objects for quarantine
        quarantine_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=[
                    "s3:GetObject",  # Read original file metadata
                    "s3:PutObject",  # Copy to quarantine location
                    "s3:DeleteObject",  # Delete original after copy
                    "s3:GetBucketLocation",  # Required for S3 operations
                ],
                resources=[
                    input_assets_bucket.bucket_arn,  # Bucket itself
                    f"{input_assets_bucket.bucket_arn}/*",  # Objects in bucket
                ],
            )
        )
        # Grant DynamoDB permissions to mark files as quarantined
        processed_files_table.grant_read_write_data(quarantine_lambda)

        video_task_definition = ecs.FargateTaskDefinition(
            self,
            "VideoTaskDefinition",
            memory_limit_mib=16384,
            cpu=8192,
            execution_role=execution_role,
            task_role=task_role,
        )

        video_container = video_task_definition.add_container(
            "VideoContainer",
            image=ecs.ContainerImage.from_asset(
                directory=INGEST_DIR,
                follow_symlinks=SymlinkFollowMode.EXTERNAL,
                file="video/Dockerfile",
                asset_name="video-service",
                platform=ecr_assets.Platform.LINUX_AMD64,
                exclude=_ingest_exclude("video", SHARED_UTILS_FILES),
            ),
            logging=ecs.LogDriver.aws_logs(
                stream_prefix="video-service",
                log_group=video_log_group,
            ),
            environment={
                "INDEX_NAME": opensearch_index_name,
                "OPENSEARCH_ENDPOINT": opensearch_endpoint,
                "EMBEDDINGS_MODEL_ID": embeddings_model_id,
                "VIDEO_TEXT_MODEL_ID": video_text_model_id,
                "AWS_DEFAULT_REGION": region,
                "PROCESSED_FILES_TABLE": processed_files_table.table_name,
            },
        )

        audio_task_definition = ecs.FargateTaskDefinition(
            self,
            "AudioTaskDefinition",
            memory_limit_mib=2048,
            cpu=1024,
            execution_role=execution_role,
            task_role=task_role,
        )

        audio_container = audio_task_definition.add_container(
            "AudioContainer",
            image=ecs.ContainerImage.from_asset(
                directory=INGEST_DIR,
                follow_symlinks=SymlinkFollowMode.EXTERNAL,
                file="audio/Dockerfile",
                asset_name="audio-service",
                platform=ecr_assets.Platform.LINUX_AMD64,
                exclude=_ingest_exclude("audio", SHARED_UTILS_FILES),
            ),
            logging=ecs.LogDriver.aws_logs(
                stream_prefix="audio-service",
                log_group=audio_log_group,
            ),
            environment={
                "INDEX_NAME": opensearch_index_name,
                "OPENSEARCH_ENDPOINT": opensearch_endpoint,
                "EMBEDDINGS_MODEL_ID": embeddings_model_id,
                "AUDIO_TEXT_MODEL_ID": video_text_model_id,
                "AWS_DEFAULT_REGION": region,
                "PROCESSED_FILES_TABLE": processed_files_table.table_name,
            },
        )

        #################################################################################
        # STEP FUNCTION LOCK DEFINITION
        #################################################################################

        lock_table = dynamodb.Table(
            self,
            "IngestLockTable",
            partition_key=dynamodb.Attribute(
                name="PK", type=dynamodb.AttributeType.STRING
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            time_to_live_attribute="expires_at",
            removal_policy=RemovalPolicy.DESTROY,
        )

        def writer_permissions(principal):
            principal.add_to_policy(iam.PolicyStatement(
                actions=["dynamodb:ConditionCheckItem"], resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": ["item-delete#*", "delete-route#*"]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))
            principal.add_to_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem"], resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": ["delete-route#*"]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))
            principal.add_to_policy(iam.PolicyStatement(
                actions=["dynamodb:PutItem", "dynamodb:DeleteItem"], resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": ["writer#ingest#*"]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))

        for fn in (routing_lambda, text_lambda, pdf_lambda, chunk_video_lambda, quarantine_lambda):
            fn.add_environment("LOCK_TABLE", lock_table.table_name)
            writer_permissions(fn.role)
        for fn in (text_lambda, pdf_lambda, chunk_video_lambda, quarantine_lambda):
            fn.add_environment("SCRAPER_PREFIX", scraper_prefix)
        for container in (audio_container, video_container):
            container.add_environment("LOCK_TABLE", lock_table.table_name)
            container.add_environment("SCRAPER_PREFIX", scraper_prefix)
            container.add_environment("MEDIA_RUNTIME_SECONDS", str(step_function_timeout_hours * 3600))
        writer_permissions(task_role)
        for processor in (text_lambda, pdf_lambda, audio_container, video_container):
            processor.add_environment("INDEX_WRITES_TABLE", index_writes_table.table_name)
        for principal in (text_lambda.role, pdf_lambda.role, task_role):
            principal.add_to_policy(iam.PolicyStatement(
                actions=["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:Query"],
                resources=[index_writes_table.table_arn],
            ))
        status_fn.add_environment("LOCK_TABLE", lock_table.table_name)
        for fn in (routing_lambda, status_fn):
            fn.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:ConditionCheckItem"], resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": [LOCK_KEY]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))
            fn.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem", "dynamodb:ConditionCheckItem"], resources=[lock_table.table_arn],
                conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": ["item-delete#*"]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))

        # One row per execution with its progress counters (total, completed, failed).
        # The unlock function sets expires_at when the execution ends.
        run_table = dynamodb.Table(
            self,
            "IngestRunTable",
            partition_key=dynamodb.Attribute(
                name="execution_arn", type=dynamodb.AttributeType.STRING
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            time_to_live_attribute="expires_at",
            removal_policy=RemovalPolicy.DESTROY,
        )

        def count_state(construct_id: str, attribute: str) -> tasks.DynamoUpdateItem:
            """Atomically adds 1 to a counter on this execution's run row."""
            return tasks.DynamoUpdateItem(
                self,
                construct_id,
                table=run_table,
                key={
                    "execution_arn": tasks.DynamoAttributeValue.from_string(
                        sfn.JsonPath.string_at("$.execution")
                    )
                },
                update_expression=f"ADD {attribute} :one",
                expression_attribute_values={
                    ":one": tasks.DynamoAttributeValue.number_from_string("1")
                },
                result_path=sfn.JsonPath.DISCARD,
            )

        # A document reached the end of its branch / was quarantined or its task failed
        count_completed = count_state("CountCompleted", "completed")
        count_failed = count_state("CountFailed", "failed")
        def record_outcome(construct_id, success, next_state):
            return tasks.LambdaInvoke(
                self, construct_id, lambda_function=status_fn,
                payload=sfn.TaskInput.from_object({
                    "execution": sfn.JsonPath.string_at("$.execution"),
                    "s3_uri": sfn.JsonPath.string_at("$.s3_uri"),
                    "success": success,
                }),
                result_path=sfn.JsonPath.DISCARD,
            ).next(next_state)

        document_complete = record_outcome("RecordDocumentIngested", True, count_completed)
        document_failed = record_outcome("RecordDocumentIngestFailed", False, count_failed)

        def verify_media(construct_id, success, failure):
            verify = tasks.LambdaInvoke(
                self, construct_id, lambda_function=status_fn,
                payload=sfn.TaskInput.from_object({
                    "verify": True, "s3_uri": sfn.JsonPath.string_at("$.s3_uri"),
                    "etag": sfn.JsonPath.string_at("$.etag"),
                }),
                result_path="$.verified_ingestion",
            )
            verify.add_catch(failure, errors=["States.ALL"], result_path=sfn.JsonPath.DISCARD)
            return verify.next(sfn.Choice(self, construct_id + "Result").when(
                sfn.Condition.boolean_equals("$.verified_ingestion.Payload", True), success,
            ).otherwise(failure))
        count_failed.next(
            sfn.Succeed(
                self,
                "DocumentFailed",
                comment="Document quarantined or its task failed; counted as failed, run continues",
            )
        )

        set_total = tasks.DynamoUpdateItem(
            self,
            "SetTotalDocuments",
            table=run_table,
            key={
                "execution_arn": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$$.Execution.Id")
                )
            },
            update_expression="SET #total = :total, search_index = :index, source_coverage = :coverage",
            expression_attribute_names={"#total": "total"},
            expression_attribute_values={
                ":total": tasks.DynamoAttributeValue.number_from_string(
                    sfn.JsonPath.format(
                        "{}",
                        sfn.JsonPath.string_at("$.routing_result.Payload.count"),
                    )
                ),
                ":index": tasks.DynamoAttributeValue.from_string(opensearch_index_name),
                ":coverage": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.json_to_string(sfn.JsonPath.object_at("$.routing_result.Payload.source_coverage")),
                ),
            },
            result_path=sfn.JsonPath.DISCARD,
        )

        acquire_lock = tasks.DynamoPutItem(
            self,
            "acquire-lock",
            table=lock_table,
            item={
                "PK": tasks.DynamoAttributeValue.from_string(LOCK_KEY),
                "execution_arn": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$$.Execution.Id")
                ),
            },
            condition_expression="attribute_not_exists(PK)",
            result_path=sfn.JsonPath.DISCARD,
        )

        # Deletes the lock after a step function invocation
        ingest_unlock_fn = lambda_.Function(
            self,
            "IngestUnlockFn",
            runtime=lambda_.Runtime.PYTHON_3_13,
            handler="handler.handler",
            code=lambda_.Code.from_asset(str(PROJECT_ROOT / "src/cleanup")),
            environment={
                "TABLE_NAME": lock_table.table_name,
                "LOCK_KEY": LOCK_KEY,
                "RUN_TABLE_NAME": run_table.table_name,
            },
        )
        ingest_unlock_fn.add_to_role_policy(iam.PolicyStatement(
            actions=["dynamodb:DeleteItem"], resources=[lock_table.table_arn],
            conditions={"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": [LOCK_KEY]},
                        "Null": {"dynamodb:LeadingKeys": "false"}},
        ))
        run_table.grant_write_data(ingest_unlock_fn)

        #################################################################################
        # STEP FUNCTION DEFINITION
        #################################################################################

        # Create security group for ECS tasks
        security_group = ec2.SecurityGroup(
            self,
            "EcsSecurityGroup",
            vpc=vpc,
            description="Security group for ECS tasks",
            allow_all_outbound=True,
        )

        process_bucket_data = tasks.LambdaInvoke(
            self,
            "routing-task",
            lambda_function=routing_lambda,
            payload=sfn.TaskInput.from_object({"input": sfn.JsonPath.entire_payload,
                                               "execution": sfn.JsonPath.string_at("$$.Execution.Id")}),
            result_path="$.routing_result",
            retry_on_service_exceptions=True,
        )

        input_assets_bucket.grant_read(routing_lambda)
        run_artifacts.grant_put(routing_lambda, "manifests/*")

        # Grant DynamoDB permissions to Lambda functions
        processed_files_table.grant_read_write_data(routing_lambda)
        processed_files_table.grant_read_write_data(text_lambda)
        processed_files_table.grant_read_write_data(pdf_lambda)

        # Define the nested state machine for the Map state
        choice = sfn.Choice(self, "Choice")

        # Audio branch
        start_audio_transcription = tasks.CallAwsService(
            self,
            "StartAudioTranscriptionJob",
            service="transcribe",
            action="startTranscriptionJob",
            parameters={
                "TranscriptionJobName.$": "States.Format('{}-{}', $.lambda_name, States.UUID())",
                "LanguageCode": "en-US",
                "MediaFormat.$": "$.data_type",
                "Media": {"MediaFileUri.$": "$.s3_uri"},
                "Settings": {"ShowSpeakerLabels": True, "MaxSpeakerLabels": 5},
            },
            iam_resources=["*"],
            result_path="$.transcribe",
        )

        wait_audio_transcribe = sfn.Wait(
            self,
            "WaitAudioTranscribe",
            time=sfn.WaitTime.duration(Duration.minutes(1)),
        )

        get_audio_transcription = tasks.CallAwsService(
            self,
            "GetAudioTranscriptionJob",
            service="transcribe",
            action="getTranscriptionJob",
            parameters={
                "TranscriptionJobName.$": "$.transcribe.TranscriptionJob.TranscriptionJobName"
            },
            iam_resources=["*"],
            result_path="$.transcribe",
        )

        audio_job_complete = sfn.Choice(self, "AudioJobComplete")

        process_audio = tasks.EcsRunTask(
            self,
            "audio-task",
            integration_pattern=sfn.IntegrationPattern.RUN_JOB,
            cluster=cluster,
            task_definition=audio_task_definition,
            assign_public_ip=True,
            container_overrides=[
                tasks.ContainerOverride(
                    container_definition=audio_container,
                    environment=[
                        tasks.TaskEnvironmentVariable(
                            name="STEP_FUNCTION_INPUT",
                            value=sfn.JsonPath.string_at("States.JsonToString($)"),
                        ),
                    ],
                )
            ],
            launch_target=tasks.EcsFargateLaunchTarget(
                platform_version=ecs.FargatePlatformVersion.LATEST,
            ),
            security_groups=[security_group],
            result_path="$.audio_result",
        )
        process_audio.add_retry(
            errors=["States.TaskFailed"],
            interval=Duration.seconds(30),
            max_attempts=2,
            backoff_rate=2.0,
        )
        # Infra-level failure (e.g. image pull timeout) after retries are exhausted -
        # unlike the Transcribe-failure quarantine branch above, this isn't a bad
        # input file, so leave it in place for next run rather than quarantining it.
        # Counted as failed.
        process_audio.add_catch(
            document_failed, errors=["States.ALL"], result_path="$.task_error"
        )

        delete_transcription_job = tasks.CallAwsService(
            self,
            "DeleteTranscriptionJob",
            service="transcribe",
            action="deleteTranscriptionJob",
            parameters={
                "TranscriptionJobName.$": "$.transcribe.TranscriptionJob.TranscriptionJobName"
            },
            iam_resources=["*"],
            result_path=sfn.JsonPath.DISCARD,
        )

        # Video branch - Start with file size check
        check_video_file_size = tasks.LambdaInvoke(
            self,
            "CheckVideoFileSize",
            lambda_function=check_file_size_lambda,
            payload=sfn.TaskInput.from_json_path_at("$"),
            result_path="$",
            output_path="$.Payload",
            retry_on_service_exceptions=True,
        )

        # Choice state: does video need chunking?
        video_needs_chunking = sfn.Choice(self, "VideoNeedsChunking")

        # Chunk video if too large
        chunk_large_video = tasks.LambdaInvoke(
            self,
            "ChunkLargeVideo",
            lambda_function=chunk_video_lambda,
            payload=sfn.TaskInput.from_json_path_at("$"),
            result_path="$.chunking_result",
            retry_on_service_exceptions=True,
        )

        # Process chunked videos with a Map state
        process_video_chunks_map = sfn.Map(
            self,
            "ProcessVideoChunks",
            max_concurrency=3,
            items_path="$.chunking_result.Payload.chunks",
            result_path="$.chunk_outcomes",
            result_selector={"failed.$": "States.ArrayContains($[*].success, false)"},
            parameters={
                "s3_uri.$": "$$.Map.Item.Value.s3_uri",
                "bucket.$": "$$.Map.Item.Value.bucket",
                "key.$": "$$.Map.Item.Value.key",
                "lambda_name.$": "$$.Map.Item.Value.lambda_name",
                "data_type.$": "$$.Map.Item.Value.data_type",
                "timestamp.$": "$$.Map.Item.Value.timestamp",
                "chunk_num.$": "$$.Map.Item.Value.chunk_num",
                "start_time.$": "$$.Map.Item.Value.start_time",
                "duration.$": "$$.Map.Item.Value.duration",
                "etag.$": "$$.Map.Item.Value.etag",
                "execution_start.$": "$.execution_start",
            },
        )

        # Video branch (regular, non-chunked)
        start_video_transcription = tasks.CallAwsService(
            self,
            "StartVideoTranscriptionJob",
            service="transcribe",
            action="startTranscriptionJob",
            parameters={
                "TranscriptionJobName.$": "States.Format('{}-{}', $.lambda_name, States.UUID())",
                "LanguageCode": "en-US",
                "MediaFormat.$": "$.data_type",
                "Media": {"MediaFileUri.$": "$.s3_uri"},
                "Settings": {"ShowSpeakerLabels": True, "MaxSpeakerLabels": 5},
            },
            iam_resources=["*"],
            result_path="$.transcribe",
        )

        # Chunk transcription (for chunked videos)
        start_chunk_transcription = tasks.CallAwsService(
            self,
            "StartChunkTranscriptionJob",
            service="transcribe",
            action="startTranscriptionJob",
            parameters={
                "TranscriptionJobName.$": "States.Format('{}-chunk-{}-{}', $.lambda_name, $.chunk_num, States.UUID())",
                "LanguageCode": "en-US",
                "MediaFormat.$": "$.data_type",
                "Media": {"MediaFileUri.$": "$.s3_uri"},
                "Settings": {"ShowSpeakerLabels": True, "MaxSpeakerLabels": 5},
            },
            iam_resources=["*"],
            result_path="$.transcribe",
        )

        wait_video_transcribe = sfn.Wait(
            self,
            "WaitVideoTranscribe",
            time=sfn.WaitTime.duration(Duration.minutes(1)),
        )

        get_video_transcription = tasks.CallAwsService(
            self,
            "GetVideoTranscriptionJob",
            service="transcribe",
            action="getTranscriptionJob",
            parameters={
                "TranscriptionJobName.$": "$.transcribe.TranscriptionJob.TranscriptionJobName"
            },
            iam_resources=["*"],
            result_path="$.transcribe",
        )

        video_job_complete = sfn.Choice(self, "VideoJobComplete")

        # Chunk transcription wait and check states
        wait_chunk_transcribe = sfn.Wait(
            self,
            "WaitChunkTranscribe",
            time=sfn.WaitTime.duration(Duration.minutes(1)),
        )

        get_chunk_transcription = tasks.CallAwsService(
            self,
            "GetChunkTranscriptionJob",
            service="transcribe",
            action="getTranscriptionJob",
            parameters={
                "TranscriptionJobName.$": "$.transcribe.TranscriptionJob.TranscriptionJobName"
            },
            iam_resources=["*"],
            result_path="$.transcribe",
        )

        chunk_job_complete = sfn.Choice(self, "ChunkJobComplete")

        # Delete chunk transcription job
        delete_chunk_transcription_job = tasks.CallAwsService(
            self,
            "DeleteChunkTranscriptionJob",
            service="transcribe",
            action="deleteTranscriptionJob",
            parameters={
                "TranscriptionJobName.$": "$.transcribe.TranscriptionJob.TranscriptionJobName"
            },
            iam_resources=["*"],
            result_path=sfn.JsonPath.DISCARD,
        )

        process_video = tasks.EcsRunTask(
            self,
            "video-task",
            integration_pattern=sfn.IntegrationPattern.RUN_JOB,
            cluster=cluster,
            task_definition=video_task_definition,
            assign_public_ip=True,
            container_overrides=[
                tasks.ContainerOverride(
                    container_definition=video_container,
                    environment=[
                        tasks.TaskEnvironmentVariable(
                            name="STEP_FUNCTION_INPUT",
                            value=sfn.JsonPath.string_at("States.JsonToString($)"),
                        ),
                    ],
                )
            ],
            launch_target=tasks.EcsFargateLaunchTarget(
                platform_version=ecs.FargatePlatformVersion.LATEST,
            ),
            security_groups=[security_group],
            result_path="$.video_result",
        )
        process_video.add_retry(
            errors=["States.TaskFailed"],
            interval=Duration.seconds(30),
            max_attempts=2,
            backoff_rate=2.0,
        )
        # Video container failed after retries; file left for next run. Counted as failed.
        process_video.add_catch(
            document_failed, errors=["States.ALL"], result_path="$.task_error"
        )

        # Separate task for processing video chunks (same task definition, different state)
        process_video_chunk = tasks.EcsRunTask(
            self,
            "video-chunk-task",
            integration_pattern=sfn.IntegrationPattern.RUN_JOB,
            cluster=cluster,
            task_definition=video_task_definition,
            assign_public_ip=True,
            container_overrides=[
                tasks.ContainerOverride(
                    container_definition=video_container,
                    environment=[
                        tasks.TaskEnvironmentVariable(
                            name="STEP_FUNCTION_INPUT",
                            value=sfn.JsonPath.string_at("States.JsonToString($)"),
                        ),
                    ],
                )
            ],
            launch_target=tasks.EcsFargateLaunchTarget(
                platform_version=ecs.FargatePlatformVersion.LATEST,
            ),
            security_groups=[security_group],
            result_path="$.video_result",
        )
        process_video_chunk.add_retry(
            errors=["States.TaskFailed"],
            interval=Duration.seconds(30),
            max_attempts=2,
            backoff_rate=2.0,
        )
        video_chunk_task_failed = sfn.Pass(
            self, "VideoChunkFailed", result=sfn.Result.from_object({"success": False}),
        )
        video_chunk_task_complete = sfn.Pass(
            self, "VideoChunkComplete", result=sfn.Result.from_object({"success": True}),
        )
        process_video_chunk.add_catch(
            video_chunk_task_failed, errors=["States.ALL"], result_path="$.task_error"
        )

        # PDF branch
        process_pdf = tasks.LambdaInvoke(
            self,
            "pdf-task",
            lambda_function=pdf_lambda,
            payload=sfn.TaskInput.from_json_path_at("$"),
            result_path="$.pdf_result",
            retry_on_service_exceptions=True,
        )

        # Text branch
        process_text = tasks.LambdaInvoke(
            self,
            "text-task",
            lambda_function=text_lambda,
            payload=sfn.TaskInput.from_json_path_at("$"),
            result_path="$.text_result",
            retry_on_service_exceptions=True,
        )

        # Connect audio branch
        start_audio_transcription.next(wait_audio_transcribe)
        wait_audio_transcribe.next(get_audio_transcription)
        get_audio_transcription.next(audio_job_complete)

        # Quarantine failed audio
        quarantine_failed_audio = tasks.LambdaInvoke(
            self,
            "QuarantineFailedAudio",
            lambda_function=quarantine_lambda,
            payload=sfn.TaskInput.from_object(
                {
                    "s3_uri": sfn.JsonPath.string_at(
                        "$.s3_uri"
                    ),
                    "error": sfn.JsonPath.string_at("$.transcribe.TranscriptionJob.FailureReason"),
                    "cause": "Audio transcription job failed",
                    "original_data": sfn.JsonPath.entire_payload,
                }
            ),
            result_path="$.quarantine_result",
            retry_on_service_exceptions=True,
        )

        # Succeed state after quarantine (don't fail the entire workflow)
        quarantine_failed_audio.next(document_failed)

        audio_job_complete.when(
            sfn.Condition.string_equals(
                "$.transcribe.TranscriptionJob.TranscriptionJobStatus", "COMPLETED"
            ),
            process_audio,
        )
        audio_job_complete.when(
            sfn.Condition.string_equals(
                "$.transcribe.TranscriptionJob.TranscriptionJobStatus", "FAILED"
            ),
            quarantine_failed_audio,
        )
        audio_job_complete.otherwise(wait_audio_transcribe)

        process_audio.next(delete_transcription_job)
        # End of the audio and non-chunked video branches
        media_result = verify_media("VerifyIndexedMedia", document_complete, document_failed)
        delete_transcription_job.next(media_result)
        delete_transcription_job.add_catch(media_result, errors=["States.ALL"], result_path=sfn.JsonPath.DISCARD)
        # End of the text and PDF branches
        for processor, result, state in ((process_text, "text", "Text"), (process_pdf, "pdf", "Pdf")):
            processor.next(sfn.Choice(self, f"Check{state}Indexed").when(
                sfn.Condition.number_equals(f"$.{result}_result.Payload.statusCode", 200),
                document_complete,
            ).otherwise(document_failed))

        # Connect video branch - NEW WORKFLOW
        # Step 1: Check file size
        check_video_file_size.next(video_needs_chunking)

        # Step 2a: If needs chunking, chunk the video then process chunks
        video_needs_chunking.when(
            sfn.Condition.boolean_equals("$.needs_chunking", True),
            chunk_large_video,
        )

        # Step 2b: If doesn't need chunking, proceed with normal flow
        video_needs_chunking.otherwise(start_video_transcription)

        # Connect chunk workflow
        start_chunk_transcription.next(wait_chunk_transcribe)
        wait_chunk_transcribe.next(get_chunk_transcription)
        get_chunk_transcription.next(chunk_job_complete)

        # Quarantine failed chunk
        quarantine_failed_chunk = tasks.LambdaInvoke(
            self,
            "QuarantineFailedChunk",
            lambda_function=quarantine_lambda,
            payload=sfn.TaskInput.from_object(
                {
                    "s3_uri": sfn.JsonPath.string_at(
                        "$.s3_uri"
                    ),
                    "error": sfn.JsonPath.string_at("$.transcribe.TranscriptionJob.FailureReason"),
                    "cause": "Chunk transcription job failed",
                    "original_data": sfn.JsonPath.entire_payload,
                }
            ),
            result_path="$.quarantine_result",
            retry_on_service_exceptions=True,
        )

        quarantine_failed_chunk.next(video_chunk_task_failed)

        chunk_job_complete.when(
            sfn.Condition.string_equals(
                "$.transcribe.TranscriptionJob.TranscriptionJobStatus", "COMPLETED"
            ),
            process_video_chunk,
        )
        chunk_job_complete.when(
            sfn.Condition.string_equals(
                "$.transcribe.TranscriptionJob.TranscriptionJobStatus", "FAILED"
            ),
            quarantine_failed_chunk,
        )
        chunk_job_complete.otherwise(wait_chunk_transcribe)

        # Process each chunk with video processor
        process_video_chunk.next(delete_chunk_transcription_job)
        chunk_result = verify_media("VerifyIndexedChunk", video_chunk_task_complete, video_chunk_task_failed)
        delete_chunk_transcription_job.next(chunk_result)
        delete_chunk_transcription_job.add_catch(
            chunk_result, errors=["States.ALL"], result_path=sfn.JsonPath.DISCARD,
        )
        for task in (start_chunk_transcription, get_chunk_transcription, quarantine_failed_chunk):
            task.add_catch(video_chunk_task_failed, errors=["States.ALL"], result_path=sfn.JsonPath.DISCARD)

        # Connect chunk map state
        process_video_chunks_map.item_processor(start_chunk_transcription)
        chunk_large_video.next(process_video_chunks_map)
        # Once per document, after all its chunks
        process_video_chunks_map.next(sfn.Choice(self, "CheckAllVideoChunksIndexed").when(
            sfn.Condition.boolean_equals("$.chunk_outcomes.failed", False), document_complete,
        ).otherwise(document_failed))

        # Connect regular (non-chunked) video workflow
        start_video_transcription.next(wait_video_transcribe)
        wait_video_transcribe.next(get_video_transcription)
        get_video_transcription.next(video_job_complete)

        # Quarantine failed video
        quarantine_failed_video = tasks.LambdaInvoke(
            self,
            "QuarantineFailedVideo",
            lambda_function=quarantine_lambda,
            payload=sfn.TaskInput.from_object(
                {
                    "s3_uri": sfn.JsonPath.string_at(
                        "$.s3_uri"
                    ),
                    "error": sfn.JsonPath.string_at("$.transcribe.TranscriptionJob.FailureReason"),
                    "cause": "Video transcription job failed",
                    "original_data": sfn.JsonPath.entire_payload,
                }
            ),
            result_path="$.quarantine_result",
            retry_on_service_exceptions=True,
        )

        # Counted as failed, then the run continues (don't fail the entire workflow)
        quarantine_failed_video.next(document_failed)

        video_job_complete.when(
            sfn.Condition.string_equals(
                "$.transcribe.TranscriptionJob.TranscriptionJobStatus", "COMPLETED"
            ),
            process_video,
        )
        video_job_complete.when(
            sfn.Condition.string_equals(
                "$.transcribe.TranscriptionJob.TranscriptionJobStatus", "FAILED"
            ),
            quarantine_failed_video,
        )
        video_job_complete.otherwise(wait_video_transcribe)

        process_video.next(delete_transcription_job)
        for task in (start_audio_transcription, get_audio_transcription, quarantine_failed_audio,
                     check_video_file_size, chunk_large_video, process_video_chunks_map,
                     start_video_transcription, get_video_transcription, quarantine_failed_video,
                     process_text, process_pdf):
            task.add_catch(document_failed, errors=["States.ALL"], result_path=sfn.JsonPath.DISCARD)

        # Connect the branches to the choice state
        choice.when(
            sfn.Condition.string_matches("$.lambda_name", "process-video"),
            check_video_file_size,  # Changed to start with file size check
        )
        choice.when(
            sfn.Condition.string_matches("$.lambda_name", "process-audio"),
            start_audio_transcription,
        )
        choice.when(
            sfn.Condition.string_matches("$.lambda_name", "process-pdf"),
            process_pdf,
        )
        choice.otherwise(process_text)

        map_state = sfn.DistributedMap(
            self,
            "Map",
            max_concurrency=max_concurrency,
            item_reader=sfn.S3JsonItemReader(
                bucket=run_artifacts, key=sfn.JsonPath.string_at("$.routing_result.Payload.manifest_key"),
            ),
            item_selector={
                **{field: sfn.JsonPath.string_at(f"$$.Map.Item.Value.{field}") for field in
                   ("bucket", "key", "lambda_name", "s3_uri", "data_type", "timestamp", "etag")},
                "execution": sfn.JsonPath.string_at("$$.Execution.Id"),
                "execution_start": sfn.JsonPath.string_at("$$.Execution.StartTime"),
            },
            result_writer=sfn.ResultWriter(bucket=run_artifacts, prefix="results"),
            result_path=sfn.JsonPath.DISCARD,
        ).item_processor(choice)

        # Rejected when another execution holds the lock. This must be attached
        # before StateMachine(...) is created, which renders the definition.
        already_running = sfn.Fail(
            self,
            "IngestAlreadyRunning",
            error="IngestAlreadyRunning",
            cause="Another ingest execution is already running and holds the ingest lock. "
            "This prevents duplicate chunks via concurrent ingestion.",
        )
        acquire_lock.add_catch(
            already_running,
            errors=["DynamoDB.ConditionalCheckFailedException"],
            result_path=sfn.JsonPath.DISCARD,
        )

        # Connect Acquire-Lock to Process-Bucket-Data
        acquire_lock.next(process_bucket_data)

        # Connect Process-Bucket-Data to Map state
        process_bucket_data.next(set_total)
        set_total.next(map_state)

        # Create the state machine
        state_machine = sfn.StateMachine(
            self,
            "DataIngestionStateMachine",
            definition=acquire_lock,
            timeout=Duration.hours(step_function_timeout_hours),
        )

        state_machine.add_to_role_policy(
            iam.PolicyStatement(
                actions=[
                    "s3:GetObject",
                    "s3:ListBucket",
                    "s3:PutObject",
                    "s3:DeleteObject",
                ],
                resources=[
                    input_assets_bucket.bucket_arn,
                    f"{input_assets_bucket.bucket_arn}/*",
                ],
            )
        )

        # Event bridge rule to release lock
        rule = events.Rule(
            self,
            "IngestEndedRule",
            event_pattern=events.EventPattern(
                source=["aws.states"],
                detail_type=["Step Functions Execution Status Change"],
                detail={
                    "status": ["SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"],
                    "stateMachineArn": [state_machine.state_machine_arn],
                },
            ),
        )

        rule.add_target(
            targets.LambdaFunction(
                ingest_unlock_fn,
                max_event_age=Duration.hours(2),
                retry_attempts=2,
            )
        )
        rule.add_target(targets.LambdaFunction(status_fn, max_event_age=Duration.hours(2), retry_attempts=2))
        events.Rule(
            self, "ReconcileIngestionStatus", schedule=events.Schedule.rate(Duration.minutes(1)),
            targets=[targets.LambdaFunction(
                status_fn, event=events.RuleTargetInput.from_object({"reconcile": True}),
                max_event_age=Duration.minutes(5), retry_attempts=2,
            )],
        )

        state_machine.add_to_role_policy(transcribe_policy)

        self.bucket_arn = input_assets_bucket.bucket_arn
        self.opensearch_endpoint = opensearch_endpoint
        self.collection_arn = collection_arn
        self.step_function_arn = state_machine.state_machine_arn
        self.processed_files_table_name = processed_files_table.table_name

        # Exposed for the ContentSync construct, which reuses this
        # infrastructure for the collector job and reads ingestion status
        # for the notify lambda's per-file report
        self.cluster = cluster
        self.vpc = vpc
        self.input_assets_bucket = input_assets_bucket
        self.processed_files_table = processed_files_table
        self.index_writes_table = index_writes_table
        self.state_machine = state_machine
        self.lock_table = lock_table
        self.run_table = run_table
        self.status_table = status_table
        self.status_handler = status_fn
        self.routing_handler = routing_lambda
        self.ingest_writers = (text_lambda, pdf_lambda, chunk_video_lambda, quarantine_lambda, audio_container, video_container)
        self.ingest_writer_roles = (text_lambda.role, pdf_lambda.role, chunk_video_lambda.role, quarantine_lambda.role, task_role)

        CfnOutput(
            self,
            "InputBucketName",
            value=input_assets_bucket.bucket_name,
        )

        CfnOutput(
            self,
            "StepFunctionArn",
            value=state_machine.state_machine_arn,
            description="ARN of the Step Function for data ingestion",
        )

        CfnOutput(
            self,
            "ProcessedFilesTableName",
            value=processed_files_table.table_name,
            description="DynamoDB table for tracking processed files",
        )
        CfnOutput(self, "SearchIndexName", value=opensearch_index_name)
        CfnOutput(self, "IngestRunTableName", value=run_table.table_name)

    def configure_source_status(self, documents_table, metadata_bucket, scraper_prefix):
        self.routing_handler.add_environment("SCRAPER_METADATA_BUCKET", metadata_bucket.bucket_name)
        manifest_pattern = scraper_prefix.rstrip("/") + "/*.metadata.json"
        for writer in self.ingest_writers:
            writer.add_environment("SCRAPER_METADATA_BUCKET", metadata_bucket.bucket_name)
            writer.add_environment("SCRAPER_CONTENT_BUCKET", self.input_assets_bucket.bucket_name)
            writer.add_environment("DOCUMENTS_TABLE", documents_table.table_name)
        for principal in self.ingest_writer_roles:
            principal.add_to_policy(iam.PolicyStatement(actions=["dynamodb:GetItem", "dynamodb:ConditionCheckItem"],
                                                        resources=[documents_table.table_arn]))
            principal.add_to_policy(iam.PolicyStatement(actions=["s3:GetObject"],
                                                        resources=[metadata_bucket.arn_for_objects(manifest_pattern)]))
        self.routing_handler.add_to_role_policy(iam.PolicyStatement(
            actions=["s3:GetObject"], resources=[metadata_bucket.arn_for_objects(manifest_pattern)],
        ))
        self.routing_handler.add_to_role_policy(iam.PolicyStatement(
            actions=["s3:ListBucket"], resources=[metadata_bucket.bucket_arn],
            conditions={"StringLike": {"s3:prefix": manifest_pattern}},
        ))
        for fn, actions in (
            (self.routing_handler, ["dynamodb:Scan", "dynamodb:GetItem", "dynamodb:UpdateItem",
                                    "dynamodb:ConditionCheckItem"]),
            (self.status_handler, ["dynamodb:GetItem", "dynamodb:UpdateItem", "dynamodb:ConditionCheckItem"]),
        ):
            fn.add_environment("DOCUMENTS_TABLE", documents_table.table_name)
            fn.add_to_role_policy(iam.PolicyStatement(actions=actions, resources=[documents_table.table_arn]))
