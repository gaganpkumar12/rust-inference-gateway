#!/usr/bin/env bash
# A single local DynamoDB process, separate test table per trial.
set -euo pipefail
cd "$(dirname "$0")/.."
out=${1:?supply a new output directory}
[[ ! -e "$out" ]] || { echo 'Choose a new output path.' >&2; exit 1; }
[[ -x target/debug/rust-inference-gateway && -x target/debug/gateway-load ]] ||
  { echo 'Build the debug binaries with cargo build --locked --bins.' >&2; exit 1; }
if [[ -z "${DYNAMODB_ENDPOINT:-}" ]]; then
  db=$(docker run -d --rm --memory=512m -e JAVA_TOOL_OPTIONS="-Xmx256m -XX:ActiveProcessorCount=2" \
    -p 127.0.0.1::8000 amazon/dynamodb-local:3.1.0 -jar DynamoDBLocal.jar -inMemory -sharedDb)
  trap 'docker stop -t 2 "$db" >/dev/null' EXIT
  export DYNAMODB_ENDPOINT="http://$(docker port "$db" 8000/tcp)"
fi
[[ "$DYNAMODB_ENDPOINT" =~ ^http://127\.0\.0\.1:[0-9]+$ ]]
curl -s --retry 20 --retry-all-errors --retry-delay 1 --max-time 2 "$DYNAMODB_ENDPOINT" >/dev/null
case "${2:-}" in
  "") suite=skew ;;
  --elastic) suite=elastic ;;
  --tiers) suite=tiers ;;
  *) echo "Unknown option $2" >&2; exit 1 ;;
esac
if [[ "$suite" == tiers ]]; then
  python3 demo/tiers.py "$out"
else
  python3 demo/skew.py "$@"
fi
status=0
python3 "demo/replay_$suite.py" "$out" >"$out/summary.json" || status=$?
python3 "demo/${suite}_report.py" "$out" >"$out/comparison.html"
echo "See $out/comparison.html and $out/summary.json"
exit "$status"
