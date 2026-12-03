"""Synthesize locally: no credentials, Docker builds, AWS lookups, or deployment."""
import json
from importlib import import_module

import pytest

cdk = pytest.importorskip('aws_cdk', reason='CDK validation requires aws-cdk-lib')
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_iam as iam
from aws_cdk import aws_s3 as s3
from aws_cdk.assertions import Template

from cdk.scraper import ScraperPipeline


def test_the_workflow_reports_into_the_given_documents_table_and_owns_no_table(tmp_path):
    app = cdk.App(outdir=str(tmp_path / 'cdk.out'))
    stack = cdk.Stack(app, 'ScraperTest', env=cdk.Environment(
        account='000000000000', region='us-east-1'))
    bucket = s3.Bucket(stack, 'Input')
    processed = dynamodb.Table(stack, 'Processed', partition_key=dynamodb.Attribute(
        name='s3_uri', type=dynamodb.AttributeType.STRING))
    documents = dynamodb.Table(stack, 'Documents', partition_key=dynamodb.Attribute(
        name='item_url', type=dynamodb.AttributeType.STRING))
    scraper = ScraperPipeline(
        stack, 'Scraper', input_assets_bucket=bucket, processed_files_table=processed, documents_table=documents,
        opensearch_endpoint='https://test.us-east-1.aoss.amazonaws.com',
        opensearch_index_name='test',
        opensearch_collection_arn='arn:aws:aoss:us-east-1:000000000000:collection/test',
        opensearch_collection_name='test-collection',
    )
    template = Template.from_stack(stack)
    resources = template.to_json()['Resources']
    # The old progress table is gone: the only tables are the ones passed in.
    tables = {name for name, r in resources.items() if r['Type'] == 'AWS::DynamoDB::Table'}
    assert {t.rstrip('0123456789ABCDEF') for t in tables} == {'Processed', 'Documents'}
    documents_id = next(t for t in tables if t.startswith('Documents'))
    functions = {r['Properties']['ImageConfig']['Command'][0].rsplit('.', 1)[-1]: r
                 for r in resources.values() if r['Type'] == 'AWS::Lambda::Function'}
    assert set(functions) == {'crawl', 'plan', 'ingest', 'report', 'execution_status'}
    for function in functions.values():
        command = function['Properties']['ImageConfig']['Command'][0]
        module, entrypoint = command.rsplit('.', 1)
        assert callable(getattr(import_module(module), entrypoint))
        variables = function['Properties']['Environment']['Variables']
        assert variables['DOCUMENTS_TABLE'] == {'Ref': documents_id}
        assert 'SCRAPER_PROGRESS_TABLE' not in variables
    assert not any(r['Type'] in ('AWS::ApiGateway::RestApi', 'AWS::Lambda::Url')
                   for r in resources.values())
    template.resource_count_is('AWS::Events::Rule', 2)
    machine = next(r for r in resources.values() if r['Type'] == 'AWS::StepFunctions::StateMachine')
    definition = json.loads(''.join(part if isinstance(part, str) else 'REF'
                                    for part in machine['Properties']['DefinitionString']['Fn::Join'][1]))
    states = definition['States']
    assert definition['StartAt'] == 'Crawl'
    # The crawl's root reaches every item, and the failure catch, so both can close the crawl.
    selector = states['IngestEachItem']['ItemSelector']
    assert selector['url.$'] == '$.url' and selector['run_id.$'] == '$.run_id'
    assert states['RecordFailure']['Parameters']['url.$'] == '$.url'
    assert states['RecordFailure']['Parameters']['run_id.$'] == '$$.Execution.Name'
    assert scraper.metadata_bucket is not None
    app.synth()  # also checks dependencies and produces an assembly only in the temp directory


def _full_stack(tmp_path, monkeypatch):
    """The whole RagChatbotStack, synthesizable without Docker or AWS."""
    from aws_cdk import aws_lambda as lambda_
    from cdk.main import RagChatbotStack

    # Skip dependency installation inside Docker for template assertions only.
    # Deployment still uses the original bundling and image definitions.
    from_asset = lambda_.Code.from_asset
    def unbundled(path, **options):
        options.pop('bundling', None)
        return from_asset(path, **options)
    monkeypatch.setattr(lambda_.Code, 'from_asset', unbundled)
    app = cdk.App(outdir=str(tmp_path / 'cdk.out'))
    stack = RagChatbotStack(
        app, 'RagChatbotStack',
        embeddings_model_id='amazon.titan-embed-text-v2:0',
        video_text_model_id='test-model',
        opensearch_collection_name='test-collection', opensearch_index_name='test-index',
        chat_model='test-model', embedding_model='amazon.titan-embed-text-v2:0',
        chat_prompt='Test prompt', classifier_model='test-model', document_filter_model='test-model',
        platform_classifier_prompt='Test prompt', document_filter_prompt='Test prompt',
        config_path='config.yaml.example', max_concurrency=3, step_function_timeout_hours=24,
        chunk_size='20000', overlap='0.1', docs_retrieved=20, docs_after_falloff=20,
        cognito_domain_prefix='i2ccc-synth-test', dev_user_email='synth@example.invalid',
        env=cdk.Environment(account='000000000000', region='us-east-1'),
    )
    return app, stack


def test_scraper_is_integrated_into_the_existing_stack(tmp_path, monkeypatch):
    app, stack = _full_stack(tmp_path, monkeypatch)
    assert stack.scraper is stack.node.find_child('Scraper')
    # The scraper writes the admin dashboard's own documents table (no second table).
    admin = stack.node.find_child('AdminApi')
    documents_ref = stack.resolve(admin.documents_table.table_name)
    ingest = stack.node.find_child('RagIngest')
    content_sync = stack.node.find_child('ContentSync')
    template = Template.from_stack(stack)
    template.has_resource_properties('AWS::Lambda::Function', {
        'ImageConfig': {'Command': ['i2cc_scraper.aws.handlers.crawl']},
        'Environment': {'Variables': {
            'SCRAPER_BUCKET': stack.resolve(ingest.input_assets_bucket.bucket_name),
            'PROCESSED_FILES_TABLE': stack.resolve(ingest.processed_files_table.table_name),
            'SCRAPER_METADATA_BUCKET': stack.resolve(stack.scraper.metadata_bucket.bucket_name),
            'DOCUMENTS_TABLE': documents_ref,
        }},
    })
    template.has_resource_properties('AWS::Lambda::Function', {
        'ImageConfig': {'Command': ['i2cc_scraper.aws.handlers.plan']},
        'Environment': {'Variables': {
            'GOOGLE_CREDENTIALS_SECRET': stack.resolve(content_sync.google_secret.secret_arn),
        }},
    })
    # The admin API starts crawls on the scraper's state machine, found by its fixed name
    template.has_resource_properties('AWS::StepFunctions::StateMachine', {
        'StateMachineName': 'RagChatbotStack-scraper',
    })
    template.has_resource_properties('AWS::Lambda::Function', {
        'Handler': 'handler.lambda_handler',
        'Environment': {'Variables': {
            'SCRAPER_MACHINE_ARN': stack.resolve(
                stack.node.find_child('ScraperStateMachineRef').state_machine_arn),
        }},
    })
    resources = template.to_json()['Resources']
    for name, resource in resources.items():
        if resource['Type'] == 'AWS::IAM::Policy' and not name.startswith('Scraper'):
            assert 'ScraperMetadataBucket' not in json.dumps(resource['Properties'])
    assert len(app.synth().stacks) == 1


def test_the_admin_api_role_has_only_what_the_handler_calls(tmp_path, monkeypatch):
    app, stack = _full_stack(tmp_path, monkeypatch)
    admin = stack.node.find_child('AdminApi')
    template = Template.from_stack(stack).to_json()
    resources = template['Resources']

    # No cleanup worker until its code exists
    functions = [r for r in resources.values() if r['Type'] == 'AWS::Lambda::Function']
    assert not any(f['Properties'].get('Handler') == 'worker.lambda_handler' for f in functions)

    role = stack.resolve(admin.function.role.role_name)
    policies = [r['Properties'] for r in resources.values()
                if r['Type'] == 'AWS::IAM::Policy' and role in r['Properties'].get('Roles', [])]
    statements = [st for p in policies for st in p['PolicyDocument']['Statement']]
    actions = set()
    for st in statements:
        assert st['Effect'] == 'Allow'
        actions.update([st['Action']] if isinstance(st['Action'], str) else st['Action'])
    assert actions == {'dynamodb:GetItem', 'dynamodb:BatchGetItem', 'dynamodb:UpdateItem',
                       'dynamodb:Query', 'states:StartExecution'}

    documents = stack.resolve(admin.documents_table.table_arn)
    query = next(st for st in statements if st['Action'] == 'dynamodb:Query')
    assert json.dumps(documents) in json.dumps(query['Resource'])
    assert 'query_all_roots' in json.dumps(query['Resource'])
    assert 'sort_children_within_root' in json.dumps(query['Resource'])
