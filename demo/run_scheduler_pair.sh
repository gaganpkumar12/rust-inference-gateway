#!/usr/bin/env bash
# Set GATEWAY_BIN to a local binary with gateway-load alongside it.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${GATEWAY_BIN:?set GATEWAY_BIN to the version under test}"
[[ -x "$GATEWAY_BIN" && -x "$(dirname "$GATEWAY_BIN")/gateway-load" ]]
db=$(docker run -d --rm --memory=512m -e JAVA_TOOL_OPTIONS="-Xmx256m -XX:ActiveProcessorCount=2" \
  -p 127.0.0.1::8000 amazon/dynamodb-local:3.1.0 -jar DynamoDBLocal.jar -inMemory -sharedDb)
trap 'docker stop -t 2 "$db" >/dev/null' EXIT
export DYNAMODB_ENDPOINT="http://$(docker port "$db" 8000/tcp)"
curl -s --retry 20 --retry-all-errors --retry-delay 1 --max-time 2 "$DYNAMODB_ENDPOINT" >/dev/null
python3 demo/scheduler_compare.py "$@"
