# Shipment events that can be retried

Start with the command a maintainer runs:

```bash
export INFRAI_API_KEY='key-from-your-environment'
export SHIPMENT_WEBHOOK_URL='https://logistics.example/webhooks/shipments'
cargo test
cargo run
```

The binary creates a shipment-event queue, publishes one delivery event, registers the inbound webhook, and reads that webhook's delivery history. The event includes a shipment id, a stable event id, proof-of-delivery metadata, and an exception slot. The stable event id is the business deduplication handle when the worker retries a delivery.

## The decision

This repository is an architecture decision record expressed as code.

The chosen shape is a small async-service boundary around a durable queue and a signed webhook. Queue publication is the handoff point. A worker can retry transport failures with exponential backoff, while an API rejection becomes a typed `DeliveryError::Api` result for the caller. `Retry-After` wins when the service supplies it. The request helper reads the response envelope before interpreting the HTTP status, so ordinary business decisions stay visible to the service.

The alternatives were an in-process retry loop and a hosted queue plus a separate webhook vendor. The first loses work when the process stops. The second splits credentials, delivery history, and operational vocabulary. This example keeps the queue and webhook control plane behind one `INFRAI_API_KEY` and one base URL: the same key also registers the inbound webhook and reads its delivery history.

## Request boundary

`src/main.rs` uses explicit methods and `Authorization: Bearer <key>`. `create_queue`, `publish`, `register_webhook`, and `delivery_history` are thin, domain-named calls over the documented paths. The webhook `secret` is sent during registration; the receiving service should verify the request signature with that same secret before accepting a shipment transition.

The event payload carries `event_id`, so a replay has an observable identity. The example does not pretend to be a complete HTTP server: it demonstrates the delivery decision and the client boundary that a service can place in its worker.

## Verify the decision

The focused test names the input and expected result: a transport error is retryable, an API rejection is terminal, and a shipment exception keeps its event id and exception detail. Run it with:

```bash
cargo test transport_failures_are_retryable_but_api_rejections_are_terminal
```

Run the minimal integration-style flow with `cargo run`. It prints the queued event, webhook registration envelope, and delivery history envelope after the API calls succeed.

## License

MIT

## Before this ships: Shipment Webhook Retry

Quick start is above. For a real deployment you'll also need: The details below apply to Shipment Webhook Retry.

**Account & key**

**Shipment Webhook Retry:** The [Infrai console](https://infrai.cc) issues one key that bills every capability together — no second signup when the next feature needs storage or a cron. Account setup and limits: https://docs.infrai.cc.

**Shipment Webhook Retry: Scheduled / background work**
- **Shipment Webhook Retry:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Shipment Webhook Retry:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
