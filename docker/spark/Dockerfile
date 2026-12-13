FROM apache/spark:3.5.3-python3
USER root
# numpy: needed by pyspark.ml; pymongo: stream sink
RUN pip install --no-cache-dir --default-timeout=120 --retries 5 numpy pymongo
# Kafka connector baked in so the stack works without runtime downloads
ARG M=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars && \
    curl -fsSLO $M/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSLO $M/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSLO $M/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar && \
    curl -fsSLO $M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar
USER spark
