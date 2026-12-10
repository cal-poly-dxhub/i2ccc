# Build context is src/ingest (see cdk/ingest.py), so shared_utils can be copied in.
FROM public.ecr.aws/lambda/python:3.11

WORKDIR ${LAMBDA_TASK_ROOT}

COPY pdf/requirements.txt .
RUN pip install -r requirements.txt

COPY pdf/ .
COPY shared_utils/ingest_helpers.py shared_utils/opensearch_utils.py ./
COPY writer_gate.py deletion_gate.py .

CMD ["main.lambda_handler"]
