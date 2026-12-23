# Order API
POST /orders accepts JSON with sku, quantity (1–20), decline (simulated payment rejection). Returns 202 with id and status WAIT_INVENTORY. GET /orders/{id} returns the current status. Other roles expose only health.

    curl -H 'Content-Type: application/json' -d '{"sku":"BOOK","quantity":1,"decline":true}' http://localhost:8080/orders
    curl http://localhost:8080/orders/REPLACE_WITH_ID

Run scripts/smoke.sh for a complete automatic walk-through. To run manually, start the four commands from that script in separate terminals. Use docker compose exec postgres psql -U learner -d inventory to inspect stock, reservation, inbox & outbox; use -d orders to inspect order state. Never share a service's database in a real system.
