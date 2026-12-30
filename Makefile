# Cartola FC stack
#
#   make            download archives, build images, start every service
#   make postgres   start the shared PostgreSQL instance
#   make airflow    start Airflow, Hadoop, Hive, and DataHub
#   make superset   start Superset, Hadoop, Hive, and DataHub
#   make stop       stop every service
#   make download   fetch Hadoop, Hive, and JDBC artifacts into .dist/
#   make build      download archives and build images

DIST_DIR := .dist

HADOOP_VERSION := 3.5.0
HIVE_VERSION := 4.2.1
POSTGRES_JDBC_VERSION := 42.7.8

HADOOP_TGZ := $(DIST_DIR)/hadoop-$(HADOOP_VERSION).tar.gz
HIVE_TGZ := $(DIST_DIR)/apache-hive-$(HIVE_VERSION)-bin.tar.gz
POSTGRES_JAR := $(DIST_DIR)/postgresql-$(POSTGRES_JDBC_VERSION).jar

HADOOP_URL := https://archive.apache.org/dist/hadoop/common/hadoop-$(HADOOP_VERSION)/hadoop-$(HADOOP_VERSION).tar.gz
HIVE_URL := https://archive.apache.org/dist/hive/hive-$(HIVE_VERSION)/apache-hive-$(HIVE_VERSION)-bin.tar.gz
POSTGRES_JAR_URL := https://jdbc.postgresql.org/download/postgresql-$(POSTGRES_JDBC_VERSION).jar

HADOOP_SHA512 := 04ab94496cc00c8b7a28d03f6308eff8d2a4e7f37a9da5e8e086e4d6fc990e7a94d661908f6a6136039536efb362614b8aecdef185b5fb8ed588f0b152c7aa16
HIVE_SHA256 := 525c2d8b8ba28b808df361a8277d2af655a257d063ea2c9799790009b843a245
POSTGRES_JAR_SHA1 := 81b840fbfe0a6c0b7aa14c6bd4856108d36ed780

COMPOSE_POSTGRES := docker compose \
	--file docker-compose.postgres.yaml

COMPOSE_ALL := docker compose \
	--file docker-compose.postgres.yaml \
	--file docker-compose.airflow.yaml \
	--file docker-compose.hive.yaml \
	--file docker-compose.datahub.yaml \
	--file docker-compose.superset.yaml

COMPOSE_AIRFLOW := docker compose \
	--file docker-compose.postgres.yaml \
	--file docker-compose.airflow.yaml \
	--file docker-compose.hive.yaml \
	--file docker-compose.datahub.yaml

COMPOSE_SUPERSET := docker compose \
	--file docker-compose.postgres.yaml \
	--file docker-compose.superset.yaml \
	--file docker-compose.hive.yaml \
	--file docker-compose.datahub.yaml

.DEFAULT_GOAL := up

.PHONY: help download build up postgres airflow superset stop

help:
	@echo "Targets:"
	@echo "  make            Download archives, build images, and start every service"
	@echo "  make postgres   Start the shared PostgreSQL instance"
	@echo "  make airflow    Start Airflow, Hadoop, Hive, and DataHub"
	@echo "  make superset   Start Superset, Hadoop, Hive, and DataHub"
	@echo "  make stop       Stop every service"
	@echo "  make download   Fetch Hadoop, Hive, and JDBC artifacts into $(DIST_DIR)/"
	@echo "  make build      Download archives and build images"
	@echo "  make help       Show this help"

download: $(HADOOP_TGZ) $(HIVE_TGZ) $(POSTGRES_JAR)

$(DIST_DIR):
	mkdir -p $@

$(HADOOP_TGZ): | $(DIST_DIR)
	@if [ -f "$@" ] && echo "$(HADOOP_SHA512)  $@" | sha512sum --check --status; then \
		echo "Using cached $@"; \
	else \
		echo "Downloading $@"; \
		curl --fail --location --retry 5 --output "$@.partial" "$(HADOOP_URL)"; \
		mv "$@.partial" "$@"; \
		echo "$(HADOOP_SHA512)  $@" | sha512sum --check; \
	fi

$(HIVE_TGZ): | $(DIST_DIR)
	@if [ -f "$@" ] && echo "$(HIVE_SHA256)  $@" | sha256sum --check --status; then \
		echo "Using cached $@"; \
	else \
		echo "Downloading $@"; \
		curl --fail --location --retry 5 --output "$@.partial" "$(HIVE_URL)"; \
		mv "$@.partial" "$@"; \
		echo "$(HIVE_SHA256)  $@" | sha256sum --check; \
	fi

$(POSTGRES_JAR): | $(DIST_DIR)
	@if [ -f "$@" ] && echo "$(POSTGRES_JAR_SHA1)  $@" | sha1sum --check --status; then \
		echo "Using cached $@"; \
	else \
		echo "Downloading $@"; \
		curl --fail --location --retry 5 --output "$@.partial" "$(POSTGRES_JAR_URL)"; \
		mv "$@.partial" "$@"; \
		echo "$(POSTGRES_JAR_SHA1)  $@" | sha1sum --check; \
	fi

build: download
	$(COMPOSE_ALL) build

postgres:
	@echo "Starting shared PostgreSQL..."
	$(COMPOSE_POSTGRES) up --detach --build

up: download postgres
	@echo "Starting all services..."
	$(COMPOSE_ALL) up --detach --build --remove-orphans

airflow: download postgres
	@echo "Starting Apache Airflow services..."
	$(COMPOSE_AIRFLOW) up --detach --build --remove-orphans

superset: download postgres
	@echo "Starting Apache Superset services..."
	$(COMPOSE_SUPERSET) up --detach --build --remove-orphans

stop:
	@echo "Stopping services..."
	$(COMPOSE_ALL) stop
