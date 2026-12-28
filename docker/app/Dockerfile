FROM python:3.11-slim-bookworm

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        default-jre-headless \
        curl \
        git \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

COPY --from=ghcr.io/astral-sh/uv:0.6.6 /uv /uvx /usr/local/bin/

WORKDIR /app

# Copy dependency manifests first for layer caching
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

ENV PATH="/app/.venv/bin:${PATH}"
ENV PYTHONPATH="/app"
ENV DBT_PROFILES_DIR="/app/dbt_ecommerce"

# Copy application, dbt project, configs, and orchestration code (self-contained production image)
COPY src/ ./src/
COPY scripts/ ./scripts/
COPY configs/ ./configs/
COPY dbt_ecommerce/ ./dbt_ecommerce/
COPY orchestration/ ./orchestration/
RUN mkdir -p /app/dagster_home && cp /app/orchestration/dagster.yaml /app/dagster_home/dagster.yaml

# Prepare Trino dbt profile and install dbt packages at image build time
RUN cp /app/dbt_ecommerce/profiles.yml.template /app/dbt_ecommerce/profiles.yml && \
    dbt deps --project-dir /app/dbt_ecommerce --profiles-dir /app/dbt_ecommerce

CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-m", "orchestration.dagster_project.definitions"]
