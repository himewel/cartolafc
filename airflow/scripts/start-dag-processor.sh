#!/usr/bin/env bash

echo "Waiting airflow api-server to launch on airflow_apiserver:8080..."
while ! nc -z airflow_apiserver 8080; do
    sleep 1
done

echo "Starting service..."
airflow dag-processor
