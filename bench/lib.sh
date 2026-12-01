# Shared helpers for the benchmark scripts.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p bench/results

dc()    { docker compose "$@"; }
tools() { docker compose run --rm -T tools "$@" 2> >(grep -v -E 'Container|Creating|Created' >&2); }
ch()    { docker compose exec -T clickhouse clickhouse-client --user lab --password lab -q "$1"; }

require_stack() {
  if ! curl -fsS localhost:8080/healthz >/dev/null 2>&1; then
    echo "The stack is not running. Start it with: docker compose up -d" >&2
    exit 1
  fi
}
