FROM flink:1.17.2-scala_2.12-java11

USER root

# Python для PyFlink (образ на Ubuntu jammy -> python 3.10, поддерживается apache-flink 1.17)
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip curl bash \
 && ln -sf /usr/bin/python3 /usr/bin/python \
 && rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir \
      apache-flink==1.17.2 \
      numpy==1.24.4 \
      onnxruntime==1.16.3 \
      onnx==1.14.1 \
      scikit-learn==1.3.2 \
      skl2onnx==1.15.0 \
      redis==5.0.1 \
      kafka-python==2.0.2 \
      prometheus_client==0.19.0

# Python-воркер
RUN cp $FLINK_HOME/opt/flink-python*.jar $FLINK_HOME/lib/

# Kafka connector (DataStream API) + kafka-clients + Prometheus-репортер метрик
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/1.17.2/flink-connector-kafka-1.17.2.jar $FLINK_HOME/lib/
ADD https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.2.3/kafka-clients-3.2.3.jar $FLINK_HOME/lib/
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-metrics-prometheus/1.17.2/flink-metrics-prometheus-1.17.2.jar $FLINK_HOME/lib/

RUN chown -R flink:flink $FLINK_HOME/lib

USER flink
