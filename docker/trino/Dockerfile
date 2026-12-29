FROM trinodb/trino:451

USER root
RUN mkdir -p /tmp/trino-spill && chown trino:trino /tmp/trino-spill && \
    sed -i '/^-Xmx/d; /^-Xms/d; /^-XX:InitialRAMPercentage/d; /^-XX:MaxRAMPercentage/d' /etc/trino/jvm.config && \
    printf '\n-Xms1G\n-Xmx4G\n' >> /etc/trino/jvm.config

COPY docker/trino/config.properties /etc/trino/config.properties
COPY docker/trino/catalog/iceberg.properties /etc/trino/catalog/iceberg.properties

USER trino
