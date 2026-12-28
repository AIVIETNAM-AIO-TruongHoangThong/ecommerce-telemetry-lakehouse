FROM apache/spark:3.5.1-python3

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Pre-bake Apache Iceberg 1.6.1 (REST Catalog + AWS S3 FileIO) and Hadoop S3A JARs
# Eliminates runtime Maven downloads for faster, offline-safe, deterministic startup.
WORKDIR /opt/spark/jars
RUN curl -fsSL -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar && \
    curl -fsSL -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.6.1/iceberg-aws-bundle-1.6.1.jar && \
    curl -fsSL -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSL -O https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# Provision Python 3.11 via uv at /app/.venv so Spark workers match the
# dagster-webserver driver's exact Python 3.11 minor version and executable path.
COPY --from=ghcr.io/astral-sh/uv:0.6.6 /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python
RUN uv venv /app/.venv --python 3.11 && \
    uv pip install --python /app/.venv/bin/python \
        "numpy>=1.26.0,<2.0.0" \
        "pandas>=2.1.0" \
        pyyaml \
        python-dotenv \
        click \
        pyarrow && \
    chmod -R a+rX /opt/python /app/.venv

ENV PYSPARK_PYTHON=/app/.venv/bin/python
ENV PATH="/app/.venv/bin:${PATH}"

USER 185
WORKDIR /opt/spark
