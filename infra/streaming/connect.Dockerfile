# Kafka Connect with Debezium's connector for PostgreSQL. `failure-lab streaming up` builds it.
#
# It is made here, because the registry of quay.io/debezium/connect deletes an image when it builds
# the tag again, which is almost every night. Docker Hub and Maven Central keep what they have.
# docs/streaming.md#the-image-of-kafka-connect says how this was checked, and how to change it.
#
# - The base is the image that the broker uses. It contains Kafka Connect.
# - The connector is the archive that Debezium publishes, and has to have this hash.
# - Nothing comes from this directory or this machine, and there is no secret in here.

FROM apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f AS connector
USER root
ADD --checksum=sha256:2c06bbc7e25dda9c7abcd260fff326896a8b6f54b7e7a77beb1867cd27649346 \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/3.8.0.Final/debezium-connector-postgres-3.8.0.Final-plugin.tar.gz \
    /connector.tar.gz
RUN mkdir /plugins && tar -xzf /connector.tar.gz -C /plugins

FROM apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
LABEL org.opencontainers.image.title="Kafka Connect with Debezium for PostgreSQL, for a local lab" \
      org.opencontainers.image.source="https://github.com/FernandoGT3/data-engineering-failure-lab" \
      org.opencontainers.image.version="3.8.0.Final"
COPY --from=connector --chown=root:root /plugins /opt/connect-plugins
COPY <<'EOF' /opt/kafka/config/failure-lab-connect.properties
bootstrap.servers=kafka:9092
group.id=failure-lab
listeners=http://:8083
plugin.path=/opt/connect-plugins
# Without it, every start searches all classes for plugins. That took 26 to 84 seconds instead of 4
# on a busy machine, and several experiments kill and start Kafka Connect.
plugin.discovery=service_load
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
config.storage.topic=connect-configs
config.storage.replication.factor=1
offset.storage.topic=connect-offsets
offset.storage.replication.factor=1
offset.storage.partitions=1
status.storage.topic=connect-status
status.storage.replication.factor=1
status.storage.partitions=1
# The default is one minute. An experiment is over long before an hour, so here the position in the
# source is saved when the lab stops a connector, and what a crash of Connect repeats does not depend
# on the clock (F08). This is a choice for this lab, and not how Connect behaves.
offset.flush.interval.ms=3600000
task.shutdown.graceful.timeout.ms=10000
# Connectors refer to the password by name, so the REST API and the evidence never show it.
config.providers=env
config.providers.env.class=org.apache.kafka.common.config.provider.EnvVarConfigProvider
EOF
EXPOSE 8083
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/kafka/config/failure-lab-connect.properties"]
