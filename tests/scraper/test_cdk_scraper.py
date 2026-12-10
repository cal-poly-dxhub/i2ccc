"""Synthesize locally: no credentials, Docker builds, AWS lookups, or deployment."""
import json
from importlib import import_module
from pathlib import Path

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
    ScraperPipeline(
        stack, 'Scraper', input_assets_bucket=bucket, processed_files_table=processed, documents_table=documents,
        opensearch_endpoint='https://test.us-east-1.aoss.amazonaws.com',
        opensearch_index_name='test',
        opensearch_collection_arn='arn:aws:aoss:us-east-1:000000000000:collection/test',
        opensearch_collection_name='test-collection',
    )
    template = Template.from_stack(stack)
    resources = template.to_json()['Resources']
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


@pytest.mark.parametrize('generation', ['', 'a' * 32], ids=['original', 'rebuild'])
def test_scraper_is_integrated_into_the_existing_stack(tmp_path, monkeypatch, generation):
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
    index_name = f'test-index-rebuild-{generation}' if generation else 'test-index'
    stack = RagChatbotStack(
        app, 'RagChatbotStack',
        embeddings_model_id='amazon.titan-embed-text-v2:0',
        video_text_model_id='test-model',
        opensearch_collection_name='test-collection', opensearch_index_name=index_name,
        chat_model='test-model', embedding_model='amazon.titan-embed-text-v2:0',
        chat_prompt='Test prompt', classifier_model='test-model', document_filter_model='test-model',
        platform_classifier_prompt='Test prompt', document_filter_prompt='Test prompt',
        config_path='config.yaml.example', max_concurrency=3, step_function_timeout_hours=24,
        chunk_size='20000', overlap='0.1', docs_retrieved=20, docs_after_falloff=20,
        scraper_prefix='custom/scraper/',
        cognito_domain_prefix='i2ccc-synth-test', dev_user_email='synth@example.invalid',
        env=cdk.Environment(account='000000000000', region='us-east-1'),
    )
    assert stack.scraper is stack.node.find_child('Scraper')
    # The scraper writes the admin dashboard's own documents table (no second table).
    admin = stack.node.find_child('AdminApi')
    documents_ref = stack.resolve(admin.documents_table.table_name)
    ingest = stack.node.find_child('RagIngest')
    assert ingest.processed_files_table.node.id == 'ProcessedFilesTable' + generation
    assert ingest.index_writes_table.node.id == 'IndexWrites' + generation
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
    status_retry = next(resource['Properties'] for name, resource in resources.items()
                        if name.startswith('RagIngestReconcileIngestionStatus')
                        and resource['Type'] == 'AWS::Events::Rule')
    target, = status_retry['Targets']
    assert status_retry['ScheduleExpression'] == 'rate(1 minute)'
    assert target['Arn'] == stack.resolve(ingest.status_handler.function_arn)
    assert json.loads(target['Input']) == {'reconcile': True}
    assert 'SourceScopedDeletion' not in template.to_json().get('Parameters', {})
    template.has_resource_properties('AWS::Lambda::Function', {
        'ImageConfig': {'Command': ['i2cc_scraper.aws.handlers.delete']},
        'ReservedConcurrentExecutions': 12,
        'Environment': {'Variables': {
            'SCRAPER_PREFIX': 'custom/scraper/',
            'LOCK_TABLE': stack.resolve(ingest.lock_table.table_name),
            'DELETIONS_TABLE': stack.resolve(admin.deletions_table.table_name),
            'DELETION_QUEUE_INDEX': 'queued_deletions',
            'INDEX_NAME': index_name,
            'INDEX_WRITES_TABLE': stack.resolve(ingest.index_writes_table.table_name),
        }},
    })
    template.has_resource_properties('AWS::Lambda::EventSourceMapping', {
        'ParallelizationFactor': 4, 'StartingPosition': 'TRIM_HORIZON',
        'FilterCriteria': {'Filters': [{'Pattern': '{"eventName":["INSERT"]}'}]},
    })
    template.has_resource_properties('AWS::DynamoDB::Table', {
        'KeySchema': [{'AttributeName': 'operation_id', 'KeyType': 'HASH'}],
        'StreamSpecification': {'StreamViewType': 'KEYS_ONLY'},
        'GlobalSecondaryIndexes': [{
            'IndexName': 'queued_deletions',
            'KeySchema': [{'AttributeName': 'status', 'KeyType': 'HASH'},
                          {'AttributeName': 'deadline', 'KeyType': 'RANGE'}],
            'Projection': {'ProjectionType': 'KEYS_ONLY'},
        }],
    })
    lock_table_name = stack.resolve(ingest.lock_table.table_name)
    text_lambda = next(resource['Properties'] for name, resource in resources.items()
                       if name.startswith('RagIngestTextLambda') and resource['Type'] == 'AWS::Lambda::Function')
    assert text_lambda['PackageType'] == 'Image'
    assert text_lambda['Environment']['Variables']['SCRAPER_PREFIX'] == 'custom/scraper/'
    assert text_lambda['Environment']['Variables']['DOCUMENTS_TABLE'] == documents_ref
    assert text_lambda['Environment']['Variables']['LOCK_TABLE'] == lock_table_name
    assert text_lambda['Environment']['Variables']['INDEX_WRITES_TABLE'] == stack.resolve(ingest.index_writes_table.table_name)
    template.has_resource_properties('AWS::Lambda::Function', {
        'Handler': 'chatbot_backend.lambda_handler',
        'Environment': {'Variables': {
            'SCRAPER_PREFIX': 'custom/scraper/',
            'SCRAPER_METADATA_BUCKET': stack.resolve(stack.scraper.metadata_bucket.bucket_name),
            'OPENSEARCH_INDEX': index_name,
        }},
    })
    template.has_resource_properties('AWS::Lambda::Function', {
        'PackageType': 'Image',
        'ImageConfig': {'Command': ['quarantine_failed_file.lambda_handler']},
        'Environment': {'Variables': {'LOCK_TABLE': lock_table_name}},
    })
    routes = {key: resource['Properties']['PathPart'] for key, resource in resources.items()
              if resource['Type'] == 'AWS::ApiGateway::Resource'}
    for name, method in (('delete', 'POST'), ('status', 'GET'), ('children', 'GET'), ('completions', 'GET')):
        assert any(resource['Properties'].get('AuthorizationType') == 'COGNITO_USER_POOLS'
                   and resource['Properties'].get('HttpMethod') == method
                   and routes.get(resource['Properties'].get('ResourceId', {}).get('Ref')) == name
                   for resource in resources.values() if resource['Type'] == 'AWS::ApiGateway::Method')
    worker_statements = [statement for key, policy in resources.items()
                         if 'DocumentDeletionWorker' in key
                         and policy['Type'] in ('AWS::IAM::Policy', 'AWS::IAM::ManagedPolicy')
                         for statement in policy['Properties']['PolicyDocument']['Statement']]
    worker_policies = json.dumps(worker_statements)
    assert 'quarantine/custom/scraper/' in worker_policies and '/data/' not in worker_policies
    assert 'custom/scraper/pages/*.metadata.json' in worker_policies
    assert '/index/queued_deletions' in worker_policies and 'dynamodb:Query' in worker_policies
    assert 'item-delete#*' in worker_policies and 'delete-route#*' in worker_policies
    assert 'ingest-lock' not in worker_policies
    input_bucket = ingest.input_assets_bucket
    deletable_objects = next(statement['Resource'] for statement in worker_statements
                             if statement['Action'] == 's3:DeleteObject')
    list_prefixes = next(statement['Condition']['StringLike']['s3:prefix'] for statement in worker_statements
                         if statement['Action'] == 's3:ListBucket'
                         and statement['Resource'] == stack.resolve(input_bucket.bucket_arn))
    for scope in ('custom/scraper/files/*', 'quarantine/custom/scraper/files/*'):
        prefix = f'textract-output/{input_bucket.bucket_name}/{scope}'
        assert stack.resolve(input_bucket.arn_for_objects(prefix)) in deletable_objects
        assert stack.resolve(prefix) in list_prefixes
    assert 'chunked_jsons/' not in worker_policies
    processed_policy = [statement for statement in worker_statements
                        if statement['Resource'] == stack.resolve(ingest.processed_files_table.table_arn)
                        and 'dynamodb:GetItem' in statement['Action']]
    assert len(processed_policy) == 1
    assert 'dynamodb:UpdateItem' in processed_policy[0]['Action']
    assert 'quarantine/custom/scraper/' in json.dumps(processed_policy[0]['Condition'])
    routing_document_actions = {
        action for name, resource in resources.items()
        if name.startswith('RagIngestRoutingLambda') and resource['Type'] == 'AWS::IAM::Policy'
        for statement in resource['Properties']['PolicyDocument']['Statement']
        if statement['Resource'] == stack.resolve(admin.documents_table.table_arn)
        for action in statement['Action']
    }
    assert 'dynamodb:ConditionCheckItem' in routing_document_actions
    for name, resource in resources.items():
        if resource['Type'] != 'AWS::IAM::Policy' or name.startswith('Scraper'):
            continue
        for statement in resource['Properties']['PolicyDocument']['Statement']:
            if 'ScraperMetadataBucket' in json.dumps(statement):
                pattern = 'custom/scraper/*.metadata.json'
                if statement['Action'] == 's3:ListBucket':
                    assert name.startswith('RagIngestRoutingLambda')
                    assert statement['Resource'] == stack.resolve(stack.scraper.metadata_bucket.bucket_arn)
                    assert statement['Condition'] == {'StringLike': {'s3:prefix': pattern}}
                else:
                    if 'ChatbotConversationHandler' in name:
                        pattern = 'custom/scraper/google_drive/*.metadata.json'
                    else:
                        assert name.startswith('RagIngest')
                    assert statement['Action'] == 's3:GetObject'
                    assert statement['Resource'] == stack.resolve(stack.scraper.metadata_bucket.arn_for_objects(pattern))
    assert len(app.synth().stacks) == 1
    validator, = (tmp_path / 'cdk.out').glob('asset.*/shared_utils/video_parts.py')
    assert validator.is_file() and not validator.is_symlink()
    assert validator.read_bytes() == Path(import_module('i2cc_scraper.aws.video_parts').__file__).read_bytes()

    outdir = tmp_path / 'cdk.out'
    gate = Path(import_module('i2cc_scraper.aws.deletion_gate').__file__).read_bytes()
    admin_assets = [path.parent for path in outdir.glob('asset.*/handler.py')
                    if (path.parent / 'url_classifier.py').exists()]
    writer_assets = [path.parent for path in outdir.glob('asset.*/writer_gate.py')]
    assert admin_assets and writer_assets
    for source in admin_assets + writer_assets:
        staged = source / 'deletion_gate.py'
        assert not staged.is_symlink() and staged.read_bytes() == gate
    canonical = Path(import_module('i2cc_scraper.url_classifier').__file__).read_bytes()
    for source in admin_assets:
        classifier = source / 'url_classifier.py'
        assert not classifier.is_symlink() and classifier.read_bytes() == canonical
