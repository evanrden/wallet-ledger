#!/usr/bin/env bash
# Runs the real server against a real PostgreSQL and a fake notification
# service, makes a few payments over HTTP, then stops the server with SIGTERM
# (what Docker and Kubernetes send) and checks it shut down cleanly. Used by CI.
#
# Not SIGINT: background jobs in a script start with SIGINT ignored, and a Go
# program keeps ignoring a signal it inherited as ignored, so the server would
# never see it.
set -euo pipefail

work=$(mktemp -d)
finish() {
  code=$?
  if [ $code -ne 0 ]; then
    echo "---- smoke test failed (exit $code); logs:"
    for f in localdb.log server.log received.log; do
      echo "---- $f"; tail -n 40 "$work/$f" 2>/dev/null || true
    done
  fi
  kill $(jobs -p) 2>/dev/null || true
  rm -rf "$work"
}
trap finish EXIT

# wait_for: retry a command once a second for up to N seconds.
wait_for() {
  local seconds=$1; shift
  for _ in $(seq 1 "$seconds"); do "$@" > /dev/null 2>&1 && return 0; sleep 1; done
  echo "gave up after $seconds s waiting for: $*"; return 1
}

go build -o "$work/server" ./cmd/server
go build -o "$work/localdb" ./cmd/localdb

# A fake notification service that prints what it receives.
cat > "$work/receiver.py" <<'EOF'
import http.server, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        print(self.headers["X-Notification-Id"], body.decode(), flush=True)
        self.send_response(204)
        self.end_headers()
    def log_message(self, *args):
        pass
http.server.HTTPServer(("127.0.0.1", 3099), H).serve_forever()
EOF
python3 "$work/receiver.py" > "$work/received.log" &

(cd "$work" && ./localdb > localdb.log 2>&1) &
db_pid=$!
wait_for 120 grep -q 'PostgreSQL is running' "$work/localdb.log"

DATABASE_URL="postgres://postgres:postgres@localhost:5433/wallet?sslmode=disable" \
  PORT=8080 NOTIFY_URL="http://127.0.0.1:3099/hook" "$work/server" > "$work/server.log" 2>&1 &
server_pid=$!
wait_for 30 curl -sf http://127.0.0.1:8080/health

api=http://127.0.0.1:8080
json='Content-Type: application/json'
ani=$(curl -sf -X POST $api/wallets -H "$json" -d '{"name":"Ani"}' | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
budi=$(curl -sf -X POST $api/wallets -H "$json" -d '{"name":"Budi"}' | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
curl -sf -X POST "$api/wallets/$ani/topups" -H "$json" -d '{"amount":100000}' > /dev/null
pay='{"from_wallet_id":'$ani',"to_wallet_id":'$budi',"amount":30000,"note":"makan siang 🍜"}'
curl -sf -X POST $api/transfers -H "$json" -H 'Idempotency-Key: smoke-payment-1' -d "$pay" > /dev/null
replayed=$(curl -s -D - -o /dev/null -X POST $api/transfers -H "$json" -H 'Idempotency-Key: smoke-payment-1' -d "$pay" | tr -d '\r' | grep -ci '^idempotent-replayed: true' || true)

balance() { curl -sf "$api/wallets/$1" | python3 -c 'import json,sys; print(json.load(sys.stdin)["balance"])'; }
test "$(balance "$ani")" = 70000
test "$(balance "$budi")" = 30000
test "$replayed" = 1
curl -sf $api/audit | grep -q '"ok":true'

# All three notifications (top-up, sent, received) reach the receiver.
for _ in $(seq 1 30); do [ "$(wc -l < "$work/received.log")" -ge 3 ] && break; sleep 1; done
test "$(wc -l < "$work/received.log")" -eq 3

# stop_within: send SIGTERM and wait up to N seconds for the process to exit.
stop_within() {
  kill -TERM "$1"
  for _ in $(seq 1 "$2"); do kill -0 "$1" 2>/dev/null || return 0; sleep 1; done
  echo "process $1 did not stop within $2 s"; return 1
}

# The server must stop by itself, cleanly, with exit code 0.
stop_within $server_pid 20
wait $server_pid
grep -q 'stopped cleanly' "$work/server.log"
if grep -E 'level=(WARN|ERROR)' "$work/server.log" | grep -v NOTIFY_URL; then
  echo "unexpected warnings in the server log"; exit 1
fi

stop_within $db_pid 30
wait $db_pid || true
echo "smoke test passed"
cat "$work/received.log"
