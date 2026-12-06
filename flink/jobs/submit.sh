#!/bin/bash
# Ждём JobManager и ONNX-модель, затем сабмитим PyFlink-джобу.
set -e

echo "[submit] waiting for jobmanager REST..."
until curl -sf http://jobmanager:8081/overview > /dev/null; do sleep 2; done

echo "[submit] waiting for taskmanager to register..."
until [ "$(curl -sf http://jobmanager:8081/overview | grep -o '"taskmanagers":[0-9]*' | cut -d: -f2)" -ge 1 ]; do sleep 2; done

echo "[submit] waiting for model file..."
until [ -f /opt/flink/models/fraud.onnx ]; do sleep 2; done

echo "[submit] submitting job..."
$FLINK_HOME/bin/flink run -d -m jobmanager:8081 \
    -py /opt/flink/jobs/fraud_detection.py \
    -pyfs /opt/flink/jobs/features.py

echo "[submit] job submitted"
