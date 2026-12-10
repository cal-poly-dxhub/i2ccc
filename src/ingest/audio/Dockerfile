# Build context is src/ingest (see cdk/ingest.py), so shared_utils can be copied in.
FROM python:3.11-slim

WORKDIR /app

COPY audio/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY audio/ .
COPY shared_utils/ingest_helpers.py shared_utils/opensearch_utils.py ./
COPY writer_gate.py deletion_gate.py .

CMD ["python", "main.py"]
