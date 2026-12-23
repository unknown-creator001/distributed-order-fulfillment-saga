#!/usr/bin/env bash
set -euo pipefail
mkdir -p target/smoke
jar=target/distributed-order-fulfillment-saga-0.0.1-SNAPSHOT.jar
test -f "$jar" || mvn -q -DskipTests package
pids=()
cleanup(){ for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done; wait || true; }
trap cleanup EXIT
start(){
  local role=$1 topic=$2 port=$3
  APP_ROLE="$role" COMMAND_TOPIC="$topic" SERVER_PORT="$port" DB_URL="jdbc:postgresql://localhost:5432/$role" java -jar "$jar" > "target/smoke/$role.log" 2>&1 &
  pids+=("$!")
}
start orders saga-events 8080
start inventory saga-inventory 8081
start payments saga-payment 8082
start shipping saga-shipping 8083
for port in 8080 8081 8082 8083; do
  ready=false
  for i in $(seq 1 90); do if curl -fsS "http://localhost:$port/actuator/health" >/dev/null 2>&1; then ready=true; break; fi; sleep 1; done
  if [[ "$ready" != true ]]; then tail -n 80 target/smoke/*.log; exit 1; fi
done
create(){
  curl -fsS -H 'Content-Type: application/json' -d "$1" http://localhost:8080/orders | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])'
}
await_status(){
  local id=$1 expected=$2
  for i in $(seq 1 60); do
    status=$(curl -fsS "http://localhost:8080/orders/$id" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')
    if [[ "$status" == "$expected" ]]; then return 0; fi
    sleep 1
  done
  tail -n 80 target/smoke/*.log; echo "Expected $expected, got $status"; return 1
}
stock(){ docker compose exec -T postgres psql -U learner -d inventory -tA -c "select available from stock where sku='BOOK'"; }
before=$(stock)
id=$(create '{"sku":"BOOK","quantity":1,"decline":false}')
await_status "$id" COMPLETED
after=$(stock)
test "$after" -eq "$((before-1))"
id=$(create '{"sku":"BOOK","quantity":1,"decline":true}')
await_status "$id" CANCELLED
test "$(stock)" -eq "$after"
id=$(create '{"sku":"NOT-FOUND","quantity":1,"decline":false}')
await_status "$id" CANCELLED
echo "Fulfillment, decline compensation and unavailable inventory verified."
