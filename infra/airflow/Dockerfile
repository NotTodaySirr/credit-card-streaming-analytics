# Standalone build defaults. Compose supplies the exact images used by the stack.
ARG SPARK_IMAGE=apache/spark:3.5.4-python3
ARG AIRFLOW_IMAGE=apache/airflow:2.10.4-python3.11
FROM ${SPARK_IMAGE} AS spark

FROM ${AIRFLOW_IMAGE}
# Spark's load-spark-env.sh inspects the current process with ps.
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*
USER airflow

# Reuse the cluster's Spark distribution and JVM without installing a second PySpark.
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${JAVA_HOME}/bin:${PATH}"
RUN SPARK_LOCAL_IP=127.0.0.1 spark-submit --version
