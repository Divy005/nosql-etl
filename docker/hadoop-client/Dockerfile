# Client container for the Pig and MapReduce pipelines (compose profile "hadoop").
#
# Hadoop 2.7.4 (same version as the HDFS namenode/datanode and the Hive images) plus
# Apache Pig 0.17.0 and Python 3 for Hadoop Streaming. Jobs run with the MapReduce
# LocalJobRunner inside this container (like Hive does inside hive-server) and read and
# write HDFS on the namenode. Base image is multi-arch, so it runs natively on arm64 too.
FROM eclipse-temurin:8-jdk-jammy

ARG HADOOP_VERSION=2.7.4
ARG PIG_VERSION=0.17.0
ARG APACHE_ARCHIVE=https://archive.apache.org/dist

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 curl procps \
 && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL "${APACHE_ARCHIVE}/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
      | tar -xz -C /opt \
 && ln -s "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop \
 && rm -rf /opt/hadoop/share/doc

RUN curl -fsSL "${APACHE_ARCHIVE}/pig/pig-${PIG_VERSION}/pig-${PIG_VERSION}.tar.gz" \
      | tar -xz -C /opt \
 && ln -s "/opt/pig-${PIG_VERSION}" /opt/pig \
 && rm -rf /opt/pig/docs /opt/pig/test /opt/pig/tutorial /opt/pig/src

# HADOOP_CLIENT_OPTS: hadoop-env.sh puts -Xmx512m in front of it and the last -Xmx wins.
# The client JVM also runs the local map/reduce tasks (and Pig), so it needs more than that.
ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PIG_HOME=/opt/pig \
    HADOOP_USER_NAME=root \
    HADOOP_CLIENT_OPTS=-Xmx2048m \
    PATH=/opt/pig/bin:/opt/hadoop/bin:$PATH

COPY core-site.xml mapred-site.xml /opt/hadoop/etc/hadoop/
COPY log4j.properties /opt/hadoop/etc/hadoop/log4j.properties

WORKDIR /work
CMD ["sleep", "infinity"]
