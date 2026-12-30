FROM python:3.11-slim-bookworm

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        default-jre-headless \
        curl \
        git \
        ca-certificates \
        nginx-light \
        apache2-utils \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

COPY --from=ghcr.io/astral-sh/uv:0.6.6 /uv /uvx /usr/local/bin/

WORKDIR /app

# Copy dependency manifests first for layer caching
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# Pre-bake Apache Iceberg 1.6.1 & Hadoop S3A JARs directly into the PySpark driver venv
# so client-mode Spark jobs never download 346 MB from Maven Central at runtime.
RUN PYSPARK_JARS="$(/app/.venv/bin/python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" && \
    cd "${PYSPARK_JARS}" && \
    curl -fsSL -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar && \
    curl -fsSL -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.6.1/iceberg-aws-bundle-1.6.1.jar && \
    curl -fsSL -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSL -O https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

ENV PATH="/app/.venv/bin:${PATH}"
ENV PYTHONPATH="/app"
ENV DBT_PROFILES_DIR="/app/dbt_ecommerce"

# Copy application, dbt project, configs, and orchestration code (self-contained production image)
COPY src/ ./src/
COPY scripts/ ./scripts/
COPY configs/ ./configs/
COPY dbt_ecommerce/ ./dbt_ecommerce/
COPY orchestration/ ./orchestration/
COPY docker/app/entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh && \
    mkdir -p /app/dagster_home && \
    cp /app/orchestration/dagster.yaml /app/dagster_home/dagster.yaml

# Prepare Trino dbt profile and install dbt packages at image build time
RUN cp /app/dbt_ecommerce/profiles.yml.template /app/dbt_ecommerce/profiles.yml && \
    dbt deps --project-dir /app/dbt_ecommerce --profiles-dir /app/dbt_ecommerce

ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-m", "orchestration.dagster_project.definitions"]
