# syntax=docker/dockerfile:1

FROM apache/airflow:3.4.1-python3.12

ARG USER_ID=1000
ARG GROUP_ID=1000

ENV JAVA_HOME="/usr/lib/jvm/java-21-openjdk-amd64"
ENV HADOOP_HOME="/opt/hadoop"
ENV HIVE_HOME="/opt/hive"

ENV HADOOP_CONF_DIR="/etc/hadoop"
ENV HIVE_CONF_DIR="/etc/hadoop"

ENV PATH="${PATH}:${JAVA_HOME}/bin"
ENV PATH="${PATH}:${HIVE_HOME}/bin"
ENV PATH="${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin"
ENV PYTHONPATH="${PYTHONPATH}:${AIRFLOW_HOME}/include"

USER root

RUN apt-get update \
    && apt-get install --no-install-recommends --yes \
        gzip \
        libkrb5-dev \
        openjdk-21-jdk-headless \
        libsasl2-dev \
        gcc \
        g++ \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN --mount=type=bind,from=dist,source=hadoop-3.5.0.tar.gz,target=/tmp/hadoop-3.5.0.tar.gz \
    tar -xf /tmp/hadoop-3.5.0.tar.gz -C /opt \
    && mv /opt/hadoop-3.5.0 ${HADOOP_HOME} \
    && mkdir --parents /etc/hadoop \
    && ${HADOOP_HOME}/bin/hadoop classpath --glob > /opt/hadoop.classpath \
    && chmod 644 /opt/hadoop.classpath

RUN --mount=type=bind,from=dist,source=apache-hive-4.2.1-bin.tar.gz,target=/tmp/apache-hive-4.2.1-bin.tar.gz \
    tar -xf /tmp/apache-hive-4.2.1-bin.tar.gz -C /opt \
    && mv /opt/apache-hive-4.2.1-bin ${HIVE_HOME}

COPY scripts ./scripts

RUN groupadd --gid ${GROUP_ID} airflow \
    && usermod --uid ${USER_ID} --gid ${GROUP_ID} airflow \
    && chown --recursive airflow ${AIRFLOW_HOME} \
    && chmod +x ./scripts/*.sh

USER airflow

COPY ./airflow.cfg ./airflow.cfg
COPY ./requirements.txt ./requirements.txt
RUN pip install --no-cache-dir --requirement ./requirements.txt

# pyarrow/fsspec need Hadoop jars on CLASSPATH to open hdfs:// URIs.
ENV CLASSPATH="/etc/hadoop:/opt/hadoop/share/hadoop/common/lib/*:/opt/hadoop/share/hadoop/common/*:/opt/hadoop/share/hadoop/hdfs:/opt/hadoop/share/hadoop/hdfs/lib/*:/opt/hadoop/share/hadoop/hdfs/*:/opt/hadoop/share/hadoop/mapreduce/lib/*:/opt/hadoop/share/hadoop/mapreduce/*:/opt/hadoop/share/hadoop/yarn:/opt/hadoop/share/hadoop/yarn/lib/*:/opt/hadoop/share/hadoop/yarn/*"

ENTRYPOINT [ "./scripts/docker-entrypoint.sh" ]
