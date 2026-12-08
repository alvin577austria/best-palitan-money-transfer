#!/usr/bin/env bash
# Exercises the full transfer -> payment -> notification flow against the
# services started by `docker compose up`.
set -euo pipefail

TRANSFER_URL="${TRANSFER_URL:-http://localhost:8001}"
NOTIFICATION_URL="${NOTIFICATION_URL:-http://localhost:8003}"

echo "==> Health checks"
curl -sf "$TRANSFER_URL/health" | python3 -m json.tool
curl -sf "${PAYMENT_URL:-http://localhost:8002}/health" | python3 -m json.tool
curl -sf "$NOTIFICATION_URL/health" | python3 -m json.tool

echo
echo "==> Creating a transfer"
RESPONSE=$(curl -sf -X POST "$TRANSFER_URL/api/v1/transfers" \
  -H "Content-Type: application/json" \
  -d '{
        "sender_account": "acct-alvin-001",
        "receiver_account": "acct-maria-002",
        "amount": 125.50,
        "currency": "USD",
        "note": "smoke test transfer"
      }')
echo "$RESPONSE" | python3 -m json.tool

TRANSFER_ID=$(echo "$RESPONSE" | python3 -c "import sys, json; print(json.load(sys.stdin)['id'])")
echo "Transfer id: $TRANSFER_ID"

echo
echo "==> Polling transfer status until it leaves PENDING/PROCESSING (max ~15s)"
for i in $(seq 1 15); do
  STATUS_RESPONSE=$(curl -sf "$TRANSFER_URL/api/v1/transfers/$TRANSFER_ID")
  STATUS=$(echo "$STATUS_RESPONSE" | python3 -c "import sys, json; print(json.load(sys.stdin)['status'])")
  echo "  [$i] status=$STATUS"
  if [[ "$STATUS" != "PENDING" && "$STATUS" != "PROCESSING" ]]; then
    break
  fi
  sleep 1
done

echo
echo "Final transfer state:"
echo "$STATUS_RESPONSE" | python3 -m json.tool

echo
echo "==> Notification recorded for this transfer"
curl -sf "$NOTIFICATION_URL/api/v1/notifications?transfer_id=$TRANSFER_ID" | python3 -m json.tool
