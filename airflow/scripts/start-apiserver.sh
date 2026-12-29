#!/usr/bin/env bash

echo "Waiting postgres to launch on airflow_postgres:5432..."
while ! nc -z airflow_postgres 5432; do
    sleep 1
done

echo "Setting up meta database..."
airflow db migrate

echo "Creating default user..."
airflow users create \
    --role Admin \
    --username admin \
    --password admin \
    --firstname First \
    --lastname Name \
    --email name@domain.com

echo "Starting service..."
airflow api-server
