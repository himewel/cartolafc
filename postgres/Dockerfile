FROM postgres:18-alpine

ARG PG_PARTMAN_VERSION=5.5.1
ARG PG_PARTMAN_SHA256=03671eb27a0dc0056a3eacf1435c0e2651dfb4d32d235fb3075e066106f68a9b

RUN apk add --no-cache --virtual .build-deps build-base wget \
    && wget --output-document /tmp/pg_partman.tar.gz \
        "https://github.com/pgpartman/pg_partman/archive/refs/tags/v${PG_PARTMAN_VERSION}.tar.gz" \
    && echo "${PG_PARTMAN_SHA256}  /tmp/pg_partman.tar.gz" | sha256sum -cs \
    && tar -xzf /tmp/pg_partman.tar.gz -C /tmp \
    && make -C "/tmp/pg_partman-${PG_PARTMAN_VERSION}" NO_BGW=1 \
    && make -C "/tmp/pg_partman-${PG_PARTMAN_VERSION}" NO_BGW=1 install \
    && rm -rf /tmp/pg_partman.tar.gz "/tmp/pg_partman-${PG_PARTMAN_VERSION}" \
    && apk del .build-deps
