FROM apache/airflow:3.4.1-python3.12

ARG USER_ID=1000
ARG GROUP_ID=1000

ENV JAVA_HOME "/usr/lib/jvm/java-21-openjdk-amd64"
ENV HADOOP_HOME "/opt/hadoop"
ENV HIVE_HOME "/opt/hive"

ENV HADOOP_CONF_DIR "/etc/hadoop"
ENV HIVE_CONF_DIR "/etc/hadoop"

ENV PATH "${PATH}:${JAVA_HOME}/bin"
ENV PATH "${PATH}:${HIVE_HOME}/bin"
ENV PATH "${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin"
ENV PYTHONPATH "${PYTHONPATH}:${AIRFLOW_HOME}/include"

USER root

RUN apt-get update \
    && apt-get install --no-install-recommends --yes \
        aria2 \
        gzip \
        libkrb5-dev \
        openjdk-21-jdk-headless \
        libsasl2-dev \
        gcc \
        g++ \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN aria2c --max-connection-per-server=16 --split=16 --min-split-size=1M \
        --file-allocation=none --max-tries=5 --retry-wait=2 \
        --dir=/tmp --out=hadoop-3.5.0.tar.gz \
        https://dlcdn.apache.org/hadoop/common/hadoop-3.5.0/hadoop-3.5.0.tar.gz \
    && tar -xf /tmp/hadoop-3.5.0.tar.gz -C /opt \
    && rm -rf /tmp/hadoop-3.5.0.tar.gz \
    && mv /opt/hadoop-3.5.0 ${HADOOP_HOME}

RUN aria2c --max-connection-per-server=16 --split=16 --min-split-size=1M \
        --file-allocation=none --max-tries=5 --retry-wait=2 \
        --dir=/tmp --out=apache-hive-4.2.1-bin.tar.gz \
        https://dlcdn.apache.org/hive/hive-4.2.1/apache-hive-4.2.1-bin.tar.gz \
    && tar -xf /tmp/apache-hive-4.2.1-bin.tar.gz -C /opt \
    && rm -rf /tmp/apache-hive-4.2.1-bin.tar.gz \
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

ENTRYPOINT [ "/bin/bash" ]
