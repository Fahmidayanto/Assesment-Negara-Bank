# ==============================================================================
# NegaraBank PySpark Compute Runtime (Spark 3.5.3 / Hadoop 3.3.4 / Python 3.11)
# Portable default uses official `apache/spark:3.5.3-python3` + S3A JARs.
# For offline/cached local builds, override BASE_IMAGE and DOWNLOAD_AWS_JARS=false.
# ==============================================================================
ARG BASE_IMAGE=apache/spark:3.5.3-python3
FROM ${BASE_IMAGE}

ARG DOWNLOAD_AWS_JARS=true
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262
ARG POSTGRES_JDBC_VERSION=42.7.4

USER root

# Always bake lightweight PostgreSQL JDBC driver (~1 MB)
RUN set -eux; \
    curl -fsSL "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
      -o "/opt/spark/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar"; \
    if [ "${DOWNLOAD_AWS_JARS}" = "true" ]; then \
      curl -fsSL "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
        -o "/opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
      curl -fsSL "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
        -o "/opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"; \
    fi; \
    chmod 644 /opt/spark/jars/*.jar

# Install minimal pinned Python runtime & test dependencies (~12 MB)
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt

# Prepare non-root directories
RUN mkdir -p /opt/workspace /opt/data/source /opt/spark-extra-jars \
    && chown -R spark:spark /opt/workspace

WORKDIR /opt/workspace
USER spark

CMD ["sleep", "infinity"]
