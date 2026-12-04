#!/usr/bin/env bash
set -euo pipefail
# Prerequisites: kind, Docker, kubectl, Maven; a metrics-server installation for HPA.
kind get clusters | grep -qx task-tracker || kind create cluster --name task-tracker
mvn -q -DskipTests package
docker build -t task-tracker-sis4:local .
kind load docker-image task-tracker-sis4:local --name task-tracker
kubectl apply -f k8s/00-config.yaml
kubectl create configmap task-schema --namespace task-tracker --from-file=01_schema.sql=sql/01_schema.sql --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/01-infra-dev.yaml
kubectl rollout status deployment/postgres -n task-tracker --timeout=180s
kubectl rollout status deployment/redis -n task-tracker --timeout=180s
kubectl rollout status deployment/kafka -n task-tracker --timeout=180s
kubectl apply -f k8s/02-app.yaml
kubectl apply -f k8s/03-hpa.yaml
kubectl rollout status deployment/task-api -n task-tracker --timeout=180s
kubectl port-forward -n task-tracker svc/task-api 8080:8080
