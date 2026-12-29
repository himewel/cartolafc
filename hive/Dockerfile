FROM alpine:3.22

ENV JAVA_HOME "/usr/lib/jvm/java-21-openjdk"
ENV HADOOP_HOME "/opt/hadoop"
ENV HIVE_HOME "/opt/hive"

ENV HADOOP_HEAPSIZE 2048
ENV LD_LIBRARY_PATH "${HADOOP_HOME}/lib/native/:${LD_LIBRARY_PATH}"
ENV HADOOP_OPTS "-Djava.library.path=${HADOOP_HOME}/lib"
ENV HADOOP_OPTS "${HADOOP_OPTS} -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/var/log/hive"

ENV HADOOP_CONF_DIR "/etc/hive"
ENV HIVE_CONF_DIR "/etc/hive"

ENV PATH "${PATH}:${JAVA_HOME}/bin"
ENV PATH "${PATH}:${HIVE_HOME}/bin"
ENV PATH "${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin"

RUN apk add --no-cache \
        aria2 \
        bash \
        gcompat \
        netcat-openbsd \
        openjdk21 \
        procps

RUN aria2c --max-connection-per-server=16 --split=16 --min-split-size=1M \
        --file-allocation=none --max-tries=5 --retry-wait=2 \
        --dir=/tmp --out=hadoop-3.5.0.tar.gz \
        https://dlcdn.apache.org/hadoop/common/hadoop-3.5.0/hadoop-3.5.0.tar.gz \
    && tar -xf /tmp/hadoop-3.5.0.tar.gz \
    && rm -rf /tmp/hadoop-3.5.0.tar.gz \
    && mv hadoop-3.5.0 ${HADOOP_HOME}

RUN aria2c --max-connection-per-server=16 --split=16 --min-split-size=1M \
        --file-allocation=none --max-tries=5 --retry-wait=2 \
        --dir=/tmp --out=apache-hive-4.2.1-bin.tar.gz \
        https://dlcdn.apache.org/hive/hive-4.2.1/apache-hive-4.2.1-bin.tar.gz \
    && tar -xf /tmp/apache-hive-4.2.1-bin.tar.gz \
    && rm -rf /tmp/apache-hive-4.2.1-bin.tar.gz \
    && mv apache-hive-4.2.1-bin ${HIVE_HOME} \
    && aria2c --max-connection-per-server=8 --split=8 --min-split-size=1M \
        --file-allocation=none --max-tries=5 --retry-wait=2 \
        --dir=${HIVE_HOME}/lib --out=postgresql.jar \
        https://jdbc.postgresql.org/download/postgresql-42.7.8.jar

WORKDIR ${HIVE_HOME}/bin

COPY ./scripts ./scripts
COPY ./start-metastore.sh .
COPY ./start-tables.sh .

RUN chmod +x ./*.sh

ENTRYPOINT [ "bash" ]
