# Kafka 4.3.1's own Connect worker, the Debezium Postgres plugin and the Iceberg sink.
# The sink's zip is not published, so it is built from the signed-off source release.
# Any JDK 17 or 21 can build it; this image is the official Spark one, which ships Temurin 21.
FROM apache/spark:4.0.5-scala2.13-java21-python3-ubuntu@sha256:58da1db2dc8e687cbff080ec83f8f548f0d3dde7f2ce46ab184abe246fdb2674 AS sink
USER root
WORKDIR /build
ADD --checksum=sha256:6f74b601422d6d6fc4e1f9a1ab6522f642c2fdcbc15ae33ebd30ba3d7198e854 https://services.gradle.org/distributions/gradle-8.14.5-bin.zip gradle.zip
ADD https://archive.apache.org/dist/iceberg/apache-iceberg-1.12.0/apache-iceberg-1.12.0.tar.gz iceberg.tar.gz
RUN echo "505b4d92baf9a2b55c3893bfa1b50289a0bf0051109d81f0a92825f406c28be9096be31d5c22ed68a2d7abd39fcfb0888729bb1917216b06ac200ac0fbf11a28  iceberg.tar.gz" | sha512sum -c \
 && jar xf gradle.zip && chmod +x gradle-8.14.5/bin/gradle && mkdir iceberg && tar xzf iceberg.tar.gz -C iceberg --strip-components 1
RUN cd iceberg && ../gradle-8.14.5/bin/gradle --no-daemon -x test -x integrationTest \
    :iceberg-kafka-connect:iceberg-kafka-connect-runtime:installDist
# From Maven Central: Debezium replaces its Docker images under the same tag, and the old digest is then gone
ADD --checksum=sha256:2c06bbc7e25dda9c7abcd260fff326896a8b6f54b7e7a77beb1867cd27649346 https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/3.8.0.Final/debezium-connector-postgres-3.8.0.Final-plugin.tar.gz debezium.tar.gz
RUN tar xzf debezium.tar.gz

# 4.3.1, not 4.4.0: the sink calls AppInfoParser, a class that Kafka 4.4.0 moved, and fails to start there.
FROM apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837
COPY --from=sink /build/debezium-connector-postgres /opt/plugins/debezium-postgres
COPY --from=sink /build/iceberg/kafka-connect/kafka-connect-runtime/build/install/iceberg-kafka-connect-runtime /opt/plugins/iceberg-sink
