FROM public.ecr.aws/lambda/python:3.11

WORKDIR ${LAMBDA_TASK_ROOT}

COPY pdf/requirements.txt .
RUN pip install -r requirements.txt

COPY pdf/ .
COPY writer_gate.py .

CMD ["main.lambda_handler"]
