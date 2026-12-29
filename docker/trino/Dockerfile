FROM trinodb/trino:451

USER root
RUN mkdir -p /tmp/trino-spill && chown trino:trino /tmp/trino-spill

COPY docker/trino/jvm.config /etc/trino/jvm.config
COPY docker/trino/config.properties /etc/trino/config.properties
COPY docker/trino/catalog/iceberg.properties /etc/trino/catalog/iceberg.properties

USER trino
