# syntax=docker/dockerfile:1

FROM alpine:3.22

ENV JAVA_HOME="/usr/lib/jvm/java-21-openjdk"
ENV HADOOP_HOME="/opt/hadoop"
ENV HIVE_HOME="/opt/hive"

ENV HADOOP_HEAPSIZE=2048
ENV LD_LIBRARY_PATH="${HADOOP_HOME}/lib/native/:${LD_LIBRARY_PATH}"
ENV HADOOP_OPTS="-Djava.library.path=${HADOOP_HOME}/lib"
ENV HADOOP_OPTS="${HADOOP_OPTS} -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/var/log/hive"

ENV HADOOP_CONF_DIR="/etc/hive"
ENV HIVE_CONF_DIR="/etc/hive"
ENV HIVESERVER2_PID_DIR="/tmp/hive"

ENV PATH="${PATH}:${JAVA_HOME}/bin"
ENV PATH="${PATH}:${HIVE_HOME}/bin"
ENV PATH="${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin"

RUN apk add --no-cache \
        bash \
        gcompat \
        netcat-openbsd \
        openjdk21 \
        procps-ng \
        util-linux-misc

RUN --mount=type=bind,from=dist,source=hadoop-3.5.0.tar.gz,target=/tmp/hadoop-3.5.0.tar.gz \
    tar -xf /tmp/hadoop-3.5.0.tar.gz \
    && mv hadoop-3.5.0 ${HADOOP_HOME}

RUN --mount=type=bind,from=dist,source=apache-hive-4.2.1-bin.tar.gz,target=/tmp/apache-hive-4.2.1-bin.tar.gz \
    --mount=type=bind,from=dist,source=postgresql-42.7.8.jar,target=/tmp/postgresql.jar \
    tar -xf /tmp/apache-hive-4.2.1-bin.tar.gz \
    && mv apache-hive-4.2.1-bin ${HIVE_HOME} \
    && cp /tmp/postgresql.jar ${HIVE_HOME}/lib/postgresql.jar

WORKDIR ${HIVE_HOME}/bin

COPY ./scripts ./scripts
COPY ./start-metastore.sh .
COPY ./start-hiveserver2.sh .
COPY ./start-tables.sh .
COPY ./healthcheck.sh .

RUN chmod +x ./*.sh

ENTRYPOINT [ "bash" ]
