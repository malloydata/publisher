#!/bin/bash
# SPIKE: the four proofs against a real standalone Publisher (this tree's dist).
# Needs a built dist (bun run build) and the two throwaway containers:
#   docker run -d --name spike-extracts-origin  -e POSTGRES_PASSWORD=spike -e POSTGRES_DB=origin  -p 127.0.0.1:57491:5432 postgres:16-alpine
#   docker run -d --name spike-extracts-catalog -e POSTGRES_PASSWORD=spike -e POSTGRES_DB=catalog -p 127.0.0.1:57492:5432 postgres:16-alpine
#   psql -h 127.0.0.1 -p 57491 -U postgres -d origin -f seed_origin.sql
#   SPIKE_LAKE_DATA=<bucketUrl in publisher.config.json> bun spike/extracts/lake.ts init
# Captured output of a run: prove.out.txt.
#   prove.sh <out-dir>
set -uo pipefail
OUT="$1"; mkdir -p "$OUT"
HERE="$(cd "$(dirname "$0")" && pwd)"
SERVER_DIR="$HERE/../.."
export SPIKE_LAKE_DATA="${SPIKE_LAKE_DATA:?set SPIKE_LAKE_DATA to the lake data path in publisher.config.json}"
lake() { (cd "$SERVER_DIR" && bun spike/extracts/lake.ts "$@"); }
q() { "$HERE/q.sh" "$@"; }
PID=""
start() { # start <name> <config> [env...]
  local name="$1" cfg="$2"; shift 2
  SPIKE_CONFIG="$cfg" "$HERE/server.sh" "$OUT/$name" "$@" > "$OUT/$name.server.log" 2>&1 &
  PID=$!
  for _ in $(seq 1 90); do
    [ "$(curl -s http://127.0.0.1:47100/api/v0/status | jq -r .operationalState 2>/dev/null)" = serving ] && break
    perl -e 'select(undef,undef,undef,0.5)'
  done
  echo "== server '$name' serving (load order: $(jq -r '[.environments[0].packages[].name]|join(" then ")' "$cfg"); $*)"
  curl -s http://127.0.0.1:47100/api/v0/status | jq -c '{loaded: [.environments[]?.packages[]?.name], loadErrors: [.loadErrors[]? | {package, message: (.message|split("\n")[0:3]|join(" | "))}]}'
}
stop() { kill "$PID" 2>/dev/null; wait "$PID" 2>/dev/null; PID=""; echo "== stopped"; }
events() { echo "-- extract events ($1)"; jq -c 'del(.at)' "$OUT/$1/extract-events.jsonl" 2>/dev/null || echo "(none)"; }

ORDER_SO="$HERE/publisher.config.json"
ORDER_OS="$OUT/config.other-first.json"
jq '.environments[0].packages |= reverse' "$ORDER_SO" > "$ORDER_OS"

{
echo "######## A: load before build; build; drop; decoy main.orders (sales then other)"
lake clean
start A "$ORDER_SO"
events A
q refused refused.malloy 'run: customers -> { aggregate: customer_count }'
q sales sales.malloy 'run: orders -> { aggregate: order_count, revenue }'
q sales sales.malloy 'run: orders_c -> { group_by: customers.customer_name; aggregate: order_count }'
echo "== build (version 1.0.0)"; lake build 1.0.0 | jq -c '{built, columns, describe}'
q sales sales.malloy 'run: orders -> { aggregate: order_count, revenue }'
q sales sales.malloy 'run: orders -> { select: id, name, amount; order_by: id desc }'
q sales sales.malloy 'run: orders_c -> { group_by: customers.customer_name; aggregate: order_count; order_by: customer_name }'
q sales sales.malloy 'run: orders_c -> { select: id, customers.customer_name; where: id > 9007199254740992 }'
q sales sales.malloy 'run: orders -> { group_by: name; aggregate: order_count; order_by: name }'
echo "== drop the extract table"; lake drop
q sales sales.malloy 'run: orders -> { aggregate: order_count, revenue }'
echo "== someone creates a real main.orders"; lake main-orders
q sales sales.malloy 'run: orders -> { aggregate: order_count, revenue }'
q sales sales.malloy 'run: orders_c -> { group_by: customers.customer_name; aggregate: order_count }'
events A
stop

echo; echo "######## B: fresh load WITH the decoy main.orders present, other then sales"
start B "$ORDER_OS"
q other other.malloy 'run: orders -> { aggregate: order_count }'
q sales sales.malloy 'run: orders -> { aggregate: order_count, revenue }'
q sales sales.malloy 'run: orders_c -> { group_by: customers.customer_name; aggregate: order_count }'
events B
stop

echo; echo "######## C: LEAK MODE (overlay keyed like the shared connection), sales then other, no decoy"
lake clean
start C "$ORDER_SO" SPIKE_EXTRACT_LEAK=1
q other other.malloy 'run: orders -> { aggregate: order_count }'
stop

echo; echo "######## D: LEAK MODE, decoy main.orders present, other then sales"
lake main-orders
start D "$ORDER_OS" SPIKE_EXTRACT_LEAK=1
q other other.malloy 'run: orders -> { aggregate: order_count }'
q sales sales.malloy 'run: orders -> { aggregate: order_count, revenue }'
q sales sales.malloy 'run: orders -> { select: name, amount }'
stop
lake clean
} 2>&1 | tee "$OUT/prove.out"
