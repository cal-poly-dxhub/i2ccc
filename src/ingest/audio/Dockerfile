FROM python:3.11-slim

WORKDIR /app

COPY audio/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY audio/ .
COPY writer_gate.py .

CMD ["python", "main.py"]
