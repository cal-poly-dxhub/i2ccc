# stacks/main_stack.py


from aws_cdk import CfnParameter, Stack
from aws_cdk import aws_iam as iam
from aws_cdk import aws_stepfunctions as sfn
from constructs import Construct

from .admin_api import AdminApi
from .auth import CognitoSamlAuth
from .backend import RagBackend
from .content_sync import ContentSync
from .conversation_export import ConversationExport
from .frontend import RagFrontend
from .ingest import RagIngest
from .model_lifecycle import ModelLifecycleMonitor
from .scraper import ScraperPipeline
from .waf import Waf


class RagChatbotStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        embeddings_model_id: str,
        video_text_model_id: str,
        opensearch_collection_name: str,
        opensearch_index_name: str,
        chat_model: str,
        embedding_model: str,
        chat_prompt: str,
        classifier_model: str,
        document_filter_model: str,
        platform_classifier_prompt: str,
        document_filter_prompt: str,
        config_path: str,
        max_concurrency: int,
        step_function_timeout_hours: int,
        chunk_size: str,
        overlap: str,
        docs_retrieved: int,
        docs_after_falloff: int,
        # Cognito / SAML auth (required)
        cognito_domain_prefix: str,
        saml_idp_name: str = None,
        saml_idp_metadata_url: str = None,
        saml_attribute_mapping: dict = None,
        dev_user_email: str = None,
        conversation_history_turns: int = 4,
        max_history_characters: int = 100000,
        max_tokens: int = 4096,
        # Custom domain for CloudFront (optional)
        frontend_domain_name: str = None,
        frontend_certificate_arn: str = None,
        # Email(s) for content-sync run notifications - one address or a list
        notification_email: str | list[str] = None,
        # Email(s) for the weekly conversation export - one address or a list
        export_notification_email: str | list[str] = None,
        export_url_expiry_days: int = 7,
        # None keeps every export indefinitely
        export_retention_days: int = None,
        # Email(s) for Bedrock model lifecycle alerts - one address or a list
        model_lifecycle_notification_email: str | list[str] = None,
        scraper_prefix: str = "i2cc-scraper/",
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        ingest_stack = RagIngest(
            self,
            "RagIngest",
            opensearch_index_name=opensearch_index_name,
            opensearch_collection_name=opensearch_collection_name,
            embeddings_model_id=embeddings_model_id,
            video_text_model_id=video_text_model_id,
            region=self.region,
            max_concurrency=max_concurrency,
            step_function_timeout_hours=step_function_timeout_hours,
            chunk_size=chunk_size,
            overlap=overlap,
            scraper_prefix=scraper_prefix,
        )

        # Create WAF WebACL before CloudFront (must be in us-east-1 for CloudFront scope)
        waf = Waf(self, "Waf")

        # Create frontend first to get CloudFront distribution domain
        frontend_stack = RagFrontend(
            self,
            "RagFrontend",
            web_acl_id=waf.web_acl_arn,
            domain_name=frontend_domain_name,
            certificate_arn=frontend_certificate_arn,
        )

        # Admin UI (source ingest status). Separate bucket and distribution, same
        # WAF and same Cognito app client. Output IDs avoid the chat site's names.
        admin_stack = RagFrontend(
            self,
            "RagAdmin",
            web_acl_id=waf.web_acl_arn,
            comment="CAI Content Admin Distribution",
            output_ids={
                "url": "AdminURL",
                "bucket": "AdminBucket",
                "distribution": "AdminDistribution",
            },
        )

        auth = CognitoSamlAuth(
            self,
            "CognitoSamlAuth",
            cognito_domain_prefix=cognito_domain_prefix,
            saml_idp_name=saml_idp_name,
            saml_idp_metadata_url=saml_idp_metadata_url,
            saml_attribute_mapping=saml_attribute_mapping,
            dev_user_email=dev_user_email,
            cloudfront_url=frontend_stack.public_url,
            admin_url=admin_stack.public_url,
        )

        # Create backend stack with frontend domain for CORS configuration
        rag_api_stack = RagBackend(
            self,
            "RagBackend",
            opensearch_endpoint=ingest_stack.opensearch_endpoint,
            opensearch_index_name=opensearch_index_name,
            opensearch_collection_arn=ingest_stack.collection_arn,
            chat_model=chat_model,
            embedding_model=embedding_model,
            chat_prompt=chat_prompt,
            classifier_model=classifier_model,
            document_filter_model=document_filter_model,
            platform_classifier_prompt=platform_classifier_prompt,
            document_filter_prompt=document_filter_prompt,
            bucket_arn=ingest_stack.bucket_arn,
            docs_retrieved=docs_retrieved,
            docs_after_falloff=docs_after_falloff,
            conversation_history_turns=conversation_history_turns,
            max_history_characters=max_history_characters,
            max_tokens=max_tokens,
            frontend_distribution_domain=frontend_stack.public_domain_name,
            admin_distribution_domain=admin_stack.public_domain_name,
            user_pool=auth.user_pool,
        )

        # Create fixed names to avoid circular dependency at deployment
        admin_function_name = f"{self.stack_name}-admin-api"
        # The scraper needs the admin API's documents table, so the admin API gets the
        # scraper's state machine by name before the scraper is created
        scraper_state_machine_name = f"{self.stack_name}-scraper"
        scraper_state_machine = sfn.StateMachine.from_state_machine_name(
            self, "ScraperStateMachineRef", scraper_state_machine_name
        )
        source_scoped_deletion = CfnParameter(
            self, "SourceScopedDeletion", type="String", default="disabled",
            allowed_values=["disabled", "enabled"],
            description="Enable source leases after the updated writers are deployed and prior workflows have ended.",
        ).value_as_string

        # Admin UI backend: sources, crawl/ingest status, rerun and delete
        admin_api = AdminApi(
            self,
            "AdminApi",
            user_pool=auth.user_pool,
            allowed_origins=[f"https://{admin_stack.public_domain_name}"],
            lock_table=ingest_stack.lock_table,
            run_table=ingest_stack.run_table,
            ingestion_state_machine=ingest_stack.state_machine,
            scraper_state_machine=scraper_state_machine,
            ingestion_status_table=ingest_stack.status_table,
            source_scoped_deletion=source_scoped_deletion,
            function_name=admin_function_name,
        )
        admin_api.function.add_environment("TRACK_INDEX_WRITES", "true")

        # One-command content collection: collector Fargate task -> data
        # ingestion state machine -> email notification
        content_sync = ContentSync(
            self,
            "ContentSync",
            cluster=ingest_stack.cluster,
            vpc=ingest_stack.vpc,
            input_assets_bucket=ingest_stack.input_assets_bucket,
            ingestion_state_machine=ingest_stack.state_machine,
            processed_files_table=ingest_stack.processed_files_table,
            notification_email=notification_email,
        )

        # Staff-submitted URL -> crawl it and download what it links to into the
        # ingest bucket (the next ingestion run picks the files up). The Google
        # service account key is the content-sync secret, read from Secrets Manager.
        self.scraper = ScraperPipeline(
            self,
            "Scraper",
            input_assets_bucket=ingest_stack.input_assets_bucket,
            processed_files_table=ingest_stack.processed_files_table,
            opensearch_endpoint=ingest_stack.opensearch_endpoint,
            opensearch_index_name=opensearch_index_name,
            opensearch_collection_arn=ingest_stack.collection_arn,
            google_credentials_secret=content_sync.google_secret,
            opensearch_collection_name=opensearch_collection_name,
            # The scraper reports each crawl into the admin dashboard's documents table
            documents_table=admin_api.documents_table,
            deletions_table=admin_api.deletions_table,
            source_scoped_deletion=source_scoped_deletion,
            lock_table=ingest_stack.lock_table,
            index_writes_table=ingest_stack.index_writes_table,
            state_machine_name=scraper_state_machine_name,
            key_prefix=scraper_prefix,
        )
        ingest_stack.configure_source_status(admin_api.documents_table, self.scraper.metadata_bucket, scraper_prefix)
        rag_api_stack.chat_lambda.add_environment("SCRAPER_METADATA_BUCKET", self.scraper.metadata_bucket.bucket_name)
        rag_api_stack.chat_lambda.add_environment("SCRAPER_PREFIX", scraper_prefix)
        rag_api_stack.chat_lambda.add_to_role_policy(iam.PolicyStatement(
            actions=["s3:GetObject"],
            resources=[self.scraper.metadata_bucket.arn_for_objects(
                f"{scraper_prefix.rstrip('/')}/google_drive/*.metadata.json")],
        ))

        # Weekly Excel export of conversations, emailed as a download link so
        # non-engineers can review questions and feedback without AWS access
        ConversationExport(
            self,
            "ConversationExport",
            conversation_table=rag_api_stack.conversation_table,
            export_email=export_notification_email,
            url_expiry_days=export_url_expiry_days,
            retain_exports_days=export_retention_days,
        )

        # Weekly check that every Bedrock model in config.yaml is still ACTIVE,
        # since AWS Health's deprecation notices need a support plan we don't have
        ModelLifecycleMonitor(
            self,
            "ModelLifecycleMonitor",
            chat_model=chat_model,
            embedding_model=embedding_model,
            video_text_model_id=video_text_model_id,
            classifier_model=classifier_model,
            document_filter_model=document_filter_model,
            notification_email=model_lifecycle_notification_email,
        )
