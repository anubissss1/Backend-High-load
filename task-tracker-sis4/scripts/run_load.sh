#!/usr/bin/env bash
set -euo pipefail
mkdir -p results
BASE_URL="${BASE_URL:-http://localhost:8080}" MODE="${MODE:-mixed}" k6 run load/k6.js
