"""Admin API: its own REST API (RagChatbotAdminAPI) for sources added through the admin UI."""

import shutil

from aws_cdk import AssetStaging, BundlingOptions, Duration, RemovalPolicy, SymlinkFollowMode
from aws_cdk import aws_apigateway as apigw
from aws_cdk import aws_cognito as cognito
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_stepfunctions as sfn
from constructs import Construct

from .paths import PROJECT_ROOT

URL_FILE_NAME = "source_urls.yaml"
DELETION_QUEUE_INDEX = "queued_deletions"
SHARED_DIRECTORY = PROJECT_ROOT / "shared"
ADMIN_API_PATH = PROJECT_ROOT / "src" / "admin_api"

class AdminApi(Construct):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        user_pool: cognito.IUserPool,
        allowed_origins: list[str],
        lock_table: dynamodb.ITable,
        run_table: dynamodb.ITable,
        ingestion_state_machine: sfn.IStateMachine,
        scraper_state_machine: sfn.IStateMachine,
        ingestion_status_table: dynamodb.ITable | None = None,
        # Fixed name, to avoid circular references with other constructs
        function_name: str = None,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # Root URL is the URL of the page the crawl is started from
        documents_table = dynamodb.Table(
            self,
            "DocumentsTable",
            partition_key=dynamodb.Attribute(name="item_url", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=RemovalPolicy.RETAIN,
        )
        # Used to query all root items
        # root is defined as the url which a crawl was started from
        # set list_key to "ROOT" if it is a root and leave it unset otherwise
        root_query_gsi_name = "query_all_roots"
        documents_table.add_global_secondary_index(
            index_name=root_query_gsi_name,
            partition_key=dynamodb.Attribute(name="list_key", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="crawl_ts", type=dynamodb.AttributeType.STRING),
            projection_type=dynamodb.ProjectionType.INCLUDE,
            non_key_attributes=["title", "item_status", "item_type", "level"],
        )
        deletions_table = dynamodb.Table(
            self, "DeletionOperations",
            partition_key=dynamodb.Attribute(name="operation_id", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            stream=dynamodb.StreamViewType.KEYS_ONLY,
            time_to_live_attribute="expires_at",
            removal_policy=RemovalPolicy.RETAIN,
        )
        deletions_table.add_global_secondary_index(
            index_name=DELETION_QUEUE_INDEX,
            partition_key=dynamodb.Attribute(name="status", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="deadline", type=dynamodb.AttributeType.NUMBER),
            projection_type=dynamodb.ProjectionType.KEYS_ONLY,
        )
        # Used to query all children items within a root
        children_gsi_name = "sort_children_within_root"
        documents_table.add_global_secondary_index(
            index_name=children_gsi_name,
            partition_key=dynamodb.Attribute(name="root_url", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="crawl_ts", type=dynamodb.AttributeType.STRING),
            projection_type=dynamodb.ProjectionType.INCLUDE,
            non_key_attributes=["title", "item_status", "item_type", "level"],
        )

        # Copy the shared urls file into the deployment package
        shutil.copy(SHARED_DIRECTORY / URL_FILE_NAME, ADMIN_API_PATH / URL_FILE_NAME)
        admin_source = AssetStaging(
            self, "AdminApiSource", source_path=str(ADMIN_API_PATH),
            follow=SymlinkFollowMode.EXTERNAL, exclude=["__pycache__", "*.pyc"],
        )
        code = _lambda.Code.from_asset(
            admin_source.absolute_staged_path,
            bundling=BundlingOptions(
                image=_lambda.Runtime.PYTHON_3_13.bundling_image,
                command=[
                    "bash",
                    "-c",
                    "pip install --platform manylinux2014_x86_64 --implementation cp --python-version 3.13 --only-binary=:all: --target /asset-output -r requirements.txt && cp -au . /asset-output",
                ],
            ),
        )
        common_env = {
            "DOCUMENTS_TABLE": documents_table.table_name,
            "LOCK_TABLE": lock_table.table_name,
            "RUN_TABLE": run_table.table_name,
            "DELETIONS_TABLE": deletions_table.table_name,
            "STATE_MACHINE_ARN": ingestion_state_machine.state_machine_arn,
            "SCRAPER_MACHINE_ARN": scraper_state_machine.state_machine_arn
        }

        function = _lambda.Function(
            self,
            "AdminApiHandler",
            function_name=function_name,
            runtime=_lambda.Runtime.PYTHON_3_13,
            code=code,
            handler="handler.lambda_handler",
            timeout=Duration.seconds(30),
            memory_size=512,
            environment={
                **common_env,
                "ROOT_QUERY_GSI_NAME": root_query_gsi_name,
                "CHILDREN_GSI_NAME": children_gsi_name,
                "ALLOWED_ORIGINS": ",".join(allowed_origins),
            },
        )

        function.add_to_role_policy(
            iam.PolicyStatement(actions=["dynamodb:GetItem", "dynamodb:BatchGetItem", "dynamodb:Query",
                                         "dynamodb:ConditionCheckItem", "dynamodb:UpdateItem"],
                                resources=[documents_table.table_arn, documents_table.table_arn + "/index/*"])
        )
        function.add_to_role_policy(iam.PolicyStatement(actions=["dynamodb:GetItem", "dynamodb:PutItem"],
                                                        resources=[deletions_table.table_arn]))
        function.add_to_role_policy(
            iam.PolicyStatement(
                actions=["states:StartExecution", "states:ListExecutions"],
                resources=[ingestion_state_machine.state_machine_arn],
            )
        )
        function.add_to_role_policy(
            iam.PolicyStatement(
                actions=["states:StartExecution", "states:ListExecutions"],
                resources=[scraper_state_machine.state_machine_arn],
            )
        )
        function.add_to_role_policy(iam.PolicyStatement(
            actions=["dynamodb:GetItem"], resources=[lock_table.table_arn],
            conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": ["ingest-lock", "delete-route#*"]},
                        "Null": {"dynamodb:LeadingKeys": "false"}},
        ))
        function.add_to_role_policy(iam.PolicyStatement(
            actions=["dynamodb:ConditionCheckItem"], resources=[lock_table.table_arn],
            conditions={"ForAllValues:StringLike": {"dynamodb:LeadingKeys": ["item-delete#*", "delete-route#*"]},
                        "Null": {"dynamodb:LeadingKeys": "false"}},
        ))
        run_table.grant_read_data(function)
        if ingestion_status_table is not None:
            function.add_environment("INGESTION_STATUS_TABLE", ingestion_status_table.table_name)
            function.add_to_role_policy(iam.PolicyStatement(
                actions=["dynamodb:GetItem", "dynamodb:Query"], resources=[ingestion_status_table.table_arn],
                conditions={"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": ["completions"]},
                            "Null": {"dynamodb:LeadingKeys": "false"}},
            ))

        api = apigw.RestApi(
            self,
            "RestApi",
            rest_api_name="RagChatbotAdminAPI",
            description="Admin API for managing sources and ingestion",
            deploy_options=apigw.StageOptions(
                throttling_rate_limit=10,
                throttling_burst_limit=5,
            ),
            default_cors_preflight_options=apigw.CorsOptions(
                allow_origins=allowed_origins,
                allow_methods=apigw.Cors.ALL_METHODS,
                allow_headers=["Content-Type", "Authorization"],
            ),
        )

        authorizer = apigw.CognitoUserPoolsAuthorizer(
            self, "AdminAuthorizer", cognito_user_pools=[user_pool]
        )

        integration = apigw.LambdaIntegration(function, proxy=True)
        auth = {"authorizer": authorizer, "authorization_type": apigw.AuthorizationType.COGNITO}

        ingest = api.root.add_resource("ingest")
        ingest.add_method("POST", integration, **auth)
        ingest.add_resource("status").add_method("GET", integration, **auth)
        ingest.add_resource("progress").add_method("GET", integration, **auth)
        ingest.add_resource("completions").add_method("GET", integration, **auth)
        sources = api.root.add_resource("sources")
        sources.add_method("GET", integration, **auth)
        sources.add_resource("retry").add_method("POST", integration, **auth)
        sources.add_resource("crawl-status").add_method("POST", integration, **auth)
        sources.add_resource("children").add_method("GET", integration, **auth)
        deletion = sources.add_resource("delete")
        deletion.add_method("POST", integration, **auth)
        deletion.add_resource("status").add_method("GET", integration, **auth)
        api.root.add_resource("crawl").add_method("POST", integration, **auth)

        self.api = api
        self.api_url = api.url
        self.documents_table = documents_table
        self.function = function
        self.deletions_table = deletions_table
