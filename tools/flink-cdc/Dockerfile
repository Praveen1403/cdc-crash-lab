# Flink CDC 3.7.0 has Iceberg 1.10.1 built into its Iceberg connector, so the AWS bundle must match that.
FROM flink:1.20.6-java17@sha256:f2d7d9cdf625dfa94b068f2357c2473c02ca0d240611d673ca2ec6b587b111ba
ADD https://archive.apache.org/dist/flink/flink-cdc-3.7.0/flink-cdc-3.7.0-1.20-bin.tar.gz /tmp/cdc.tar.gz
RUN echo "6f6b3db009cff5a0d308ae8b0f0d53c73c57a51996713186f0ea621b63c941b4d81b2cc40847d1787c3260635b3b62d566c6a5d8d4b01653c86b433597b2e610  /tmp/cdc.tar.gz" | sha512sum -c \
 && mkdir /opt/flink-cdc /opt/extra && tar xzf /tmp/cdc.tar.gz -C /opt/flink-cdc --strip-components 1 && rm /tmp/cdc.tar.gz && chown -R flink:flink /opt/flink-cdc
ADD --chmod=644 --checksum=sha256:3915eb32b177effa2d483ef3e2c04b5cc37495629bd3e3673eca9dd96382b2ce https://repo1.maven.org/maven2/org/apache/flink/flink-cdc-pipeline-connector-iceberg/3.7.0-1.20/flink-cdc-pipeline-connector-iceberg-3.7.0-1.20.jar /opt/flink-cdc/lib/
ADD --chmod=644 --checksum=sha256:66f8360ed55055b55237e276166b30ae6656635af58b70d1af3f23582cf00029 https://repo1.maven.org/maven2/org/apache/flink/flink-cdc-pipeline-connector-postgres/3.7.0-1.20/flink-cdc-pipeline-connector-postgres-3.7.0-1.20.jar /opt/flink-cdc/lib/
ADD --chmod=644 --checksum=sha256:86bf20892ea5b4c17688f19b075399885f6aa5303f6b2dc9f491e76ceef9633b https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.10.1/iceberg-aws-bundle-1.10.1.jar /opt/extra/
ADD --chmod=644 --checksum=sha256:492b2a559f2a1dad3808b51d9a26a575dbb1202004c9f85f5059c520e0632127 https://repo1.maven.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar /opt/extra/
