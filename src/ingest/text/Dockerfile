# Build context is src/ingest (see cdk/ingest.py), so shared_utils can be copied in.
FROM public.ecr.aws/lambda/python:3.13

WORKDIR ${LAMBDA_TASK_ROOT}

COPY text/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY text/ .
COPY shared_utils/ingest_helpers.py shared_utils/opensearch_utils.py ./
COPY writer_gate.py deletion_gate.py .

CMD ["text_lambda.lambda_handler"]
