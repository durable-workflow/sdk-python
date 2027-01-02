#!/usr/bin/env bash
# Run the examples from start to end, as their texts say, against a Server.
#
#   scripts/ci/examples.sh ghcr.io/durable-workflow/server@sha256:...
#
# A new example has to be added here.
set -euo pipefail
cd "$(dirname "$0")/../.."
image="${1:?the image of the Server}"

for example in examples/*; do
  case "$example" in
    *.md | examples/__pycache__) ;;
    examples/checkpointed_batch.py | examples/order.py | examples/order_processing | examples/parallel_saga.py) ;;
    examples/separate_workers.py | examples/sticky_execution.py | examples/worker_health_probe.py) ;;
    examples/greeter.py) ;;               # scripts/ci/quickstart.py runs it
    examples/threaded_heartbeats.py) ;;   # a helper; tests/test_threaded_heartbeat_example.py
    *) echo "$example isn't run by $0" >&2; exit 1 ;;
  esac
done

work="$(mktemp -d)" server="" running=()
finish() {
  status=$?
  [ "${#running[@]}" -eq 0 ] || kill "${running[@]}" 2> /dev/null || true
  if [ "$status" -ne 0 ]; then
    tail -n 30 "$work"/*.log >&2 || true
    [ -z "$server" ] || docker logs --tail 30 "$server" >&2 || true
  fi
  [ -z "$server" ] || docker rm --force --volumes "$server" > /dev/null
  rm -rf "$work"
}
trap finish EXIT

# until_logged FILE TEXT: wait up to 90 seconds for this text of a program.
until_logged() {
  for _ in $(seq 180); do
    if grep -qF "$2" "$work/$1.log"; then return; fi
    sleep 0.5
  done
  echo "$1 never printed: $2" >&2; exit 1
}
# start NAME COMMAND...: run a program in the background, with its output in NAME.log.
start() {
  local name="$1"; shift
  "$@" > "$work/$name.log" 2>&1 &
  running+=($!)
}
# ends_with TEXT COMMAND...: the command succeeds, and its last line contains this text.
ends_with() {
  local text="$1" output; shift
  output="$("$@" | tail -n 1)"
  echo "$output"
  [[ "$output" == *"$text"* ]] || { echo "expected: $text" >&2; exit 1; }
}

python3 -m venv "$work/venv"
"$work/venv/bin/pip" install --quiet .
export PATH="$work/venv/bin:$PATH" PYTHONUNBUFFERED=1
export SERVER_URL=http://localhost:8080 WORKFLOW_TOKEN=dev-token
server="$(docker run --detach --publish 127.0.0.1:8080:8080 --env DW_AUTH_TOKEN=dev-token "$image")"
curl --fail --silent --retry 60 --retry-delay 1 --retry-all-errors "$SERVER_URL/api/ready" > /dev/null

echo "== order.py: the worker crashes during the wait"
start first python examples/order.py
until_logged first "waits for tasks"
python examples/order.py 1001
until_logged first "Charging for order 1001"
sleep 5 # until the wait has begun: a crash before it costs the lease of a task, which is 60 seconds
kill -KILL "${running[0]}"
start second python examples/order.py
until_logged second "Shipping order 1001"
if grep -F "Charging" "$work/second.log"; then echo "the order was charged twice" >&2; exit 1; fi

echo "== sticky_execution.py"
ends_with '"hit": 2' python examples/sticky_execution.py

echo "== checkpointed_batch.py"
for failure in before-commit after-commit after-checkpoint; do
  ends_with '"completed": 3' python -m examples.checkpointed_batch "$work/receipts-$failure" "$failure"
done

echo "== separate_workers.py"
start workflows python examples/separate_workers.py workflow --worker-id python-workflows-1 --slots 4
start activities python examples/separate_workers.py activity --worker-id python-activities-1 --slots 2
until_logged workflows "waits for tasks"
until_logged activities "waits for tasks"
ends_with "hello, retry" python examples/separate_workers.py start --name retry --retry-once

echo "== parallel_saga.py"
python scripts/ci/run_parallel_saga.py

echo "== worker_health_probe.py"
DURABLE_WORKFLOW_SERVER_URL=$SERVER_URL DURABLE_WORKFLOW_AUTH_TOKEN=dev-token start probe python examples/worker_health_probe.py
for path in readyz livez; do
  curl --fail --silent --show-error --retry 30 --retry-delay 1 --retry-all-errors "http://127.0.0.1:8081/$path" > /dev/null
done

echo "== order_processing"
cd examples/order_processing
export SERVER_IMAGE="$image" SERVER_PORT=18080 COMPOSE_PROJECT_NAME=example-order-processing
code=0
docker compose up --build --exit-code-from python-worker python-worker > "$work/compose.log" 2>&1 || code=$?
docker compose down --volumes --rmi local > /dev/null 2>&1
test "$code" = 0
grep -F '"status": "confirmed"' "$work/compose.log"
echo "Every example ran."
