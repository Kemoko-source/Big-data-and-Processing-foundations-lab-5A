#!/usr/bin/env bash
# setup_env.sh <cohort>: create .env from .env.example with the cohort name and a
# random JUPYTER_TOKEN. Does nothing if .env already exists. The token is never printed.
set -euo pipefail
cd "$(dirname "$0")/.."

cohort="${1:-}"
if [ -z "$cohort" ]; then
    echo "usage: ./scripts/setup_env.sh <cohort name exactly as given>" >&2
    exit 1
fi
if [ -f .env ]; then
    echo ".env already exists; left unchanged."
    exit 0
fi

token=$(python -c "import secrets; print(secrets.token_hex(24))")
sed -e "s/^COHORT=.*/COHORT=${cohort}/" \
    -e "s/^JUPYTER_TOKEN=.*/JUPYTER_TOKEN=${token}/" \
    .env.example > .env
echo ".env created for cohort '${cohort}' with a random JUPYTER_TOKEN."
