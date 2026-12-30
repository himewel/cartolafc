# syntax=docker/dockerfile:1

FROM alpine:3.22

ENV JAVA_HOME="/usr/lib/jvm/java-17-openjdk"
ENV HADOOP_HOME="/opt/hadoop"
ENV HADOOP_CONF_DIR="/etc/hadoop"
ENV LD_LIBRARY_PATH="${HADOOP_HOME}/lib/native/:${LD_LIBRARY_PATH}"
ENV HADOOP_OPTS="-Djava.library.path=${HADOOP_HOME}/lib"

ENV PATH="${PATH}:${JAVA_HOME}/bin"
ENV PATH="${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin"

RUN apk add --no-cache \
        bash \
        gcompat \
        openjdk17

RUN --mount=type=bind,from=dist,source=hadoop-3.5.0.tar.gz,target=/tmp/hadoop-3.5.0.tar.gz \
    tar -xf /tmp/hadoop-3.5.0.tar.gz \
    && mv hadoop-3.5.0 ${HADOOP_HOME} \
    && mkdir --parents ${HADOOP_HOME}/logs \
    && adduser hadoop --disabled-password \
    && adduser airflow --disabled-password \
    && adduser superset --disabled-password \
    && mkdir --parents /hadoop/dfs/data \
    && mkdir --parents /hadoop/dfs/name \
    && chown --recursive hadoop /hadoop ${HADOOP_HOME}/logs

WORKDIR ${HADOOP_HOME}

USER hadoop

COPY start-namenode.sh .
COPY start-folders.sh .

ENTRYPOINT [ "bash" ]
CMD ["./start-namenode.sh"]
