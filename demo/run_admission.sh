#!/usr/bin/env bash
# All trials use separate tables in one disposable DynamoDB Local process.
set -euo pipefail
cd "$(dirname "$0")/.."
export GATEWAY_BIN="$PWD/target/debug/rust-inference-gateway"
[[ -x "$GATEWAY_BIN" && -x "$PWD/target/debug/gateway-load" ]]
out=${1:?supply a fresh output directory}
if [[ -e "$out" ]]; then
  echo "Output directory already exists. Choose a new path." >&2
  exit 1
fi
if [[ -z "${DYNAMODB_ENDPOINT:-}" ]]; then
  db=$(docker run -d --rm --memory=512m -e JAVA_TOOL_OPTIONS="-Xmx256m -XX:ActiveProcessorCount=2" \
    -p 127.0.0.1::8000 amazon/dynamodb-local:3.1.0 -jar DynamoDBLocal.jar -inMemory -sharedDb)
  trap 'docker stop -t 2 "$db" >/dev/null' EXIT
  export DYNAMODB_ENDPOINT="http://$(docker port "$db" 8000/tcp)"
fi
[[ "$DYNAMODB_ENDPOINT" =~ ^http://127\.0\.0\.1:[0-9]+$ ]]
curl -s --retry 20 --retry-all-errors --retry-delay 1 --max-time 2 "$DYNAMODB_ENDPOINT" >/dev/null
for pair in 1 2 3 4 5; do
  order=(off on)
  if (( pair % 2 == 0 )); then order=(on off); fi
  for attempt in 1 2 3; do
    for mode in "${order[@]}"; do
      date
      python3 demo/admission_compare.py "$out" "$pair" "$mode"
    done
    if python3 - "$out/pair-$pair" <<'PY'
import json, sys
from pathlib import Path
sys.exit(0 if all(json.loads((Path(sys.argv[1])/mode/"result.json").read_text())["generator_calibrated"]
                  for mode in ("off","on")) else 1)
PY
    then break; fi
    echo "Driver timing outside tolerance. Keeping excluded pair $pair, attempt $attempt."
    mkdir -p "$out/excluded/attempt-$attempt"
    mv "$out/pair-$pair" "$out/excluded/attempt-$attempt/"
    if (( attempt == 3 )); then exit 1; fi
  done
done
python3 demo/replay_admission.py "$out" >"$out/summary.json"
