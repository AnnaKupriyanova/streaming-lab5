FROM python:3.11-slim

RUN pip install --no-cache-dir \
    kafka-python==2.0.2 \
    redis==5.0.1 \
    numpy==1.26.4 \
    prometheus_client==0.19.0

WORKDIR /app
COPY generator.py checker.py ./
