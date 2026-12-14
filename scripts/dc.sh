#!/usr/bin/env bash
# dc.sh <compose args...>: run docker compose on the provided (unmodified) compose
# file plus our override, with the repo-root .env. Example: ./scripts/dc.sh up -d
#
# -p kk05a fixes the project name, so container and volume names do not depend on
# the folder name. Refuses to run with an empty COHORT: the compose file passes
# ${COHORT:-}, and an empty cohort would silently seed someone else's history.
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash: keep container paths like /home/jovyan as they are

# pwd -W gives C:/... on Git Bash (needed because path conversion is off above);
# plain pwd elsewhere.
root="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
bundle="$root/resources"   # the provided bundle, unmodified

if [ ! -f "$root/.env" ]; then
    echo ".env not found; run ./scripts/setup_env.sh <cohort> first." >&2
    exit 1
fi
if ! grep -Eq '^COHORT=[^[:space:]]+' "$root/.env"; then
    echo "COHORT is empty in .env; set it to your cohort name exactly." >&2
    exit 1
fi

# The override swaps in the pinned Spark 4.1.3 image; see docker/compose.override.yml.
exec docker compose -p kk05a --env-file "$root/.env" \
    -f "$bundle/docker-compose.yml" -f "$root/docker/compose.override.yml" "$@"
