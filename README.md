# cntryl-fitz

Current release candidate: **0.4.0**, requiring Fitz **0.4.0 / Wire 3**. See [Wire 3 migration](WIRE3_MIGRATION.md) for Queue TTL, NACK, negotiation, and coordinated upgrade guidance.

The Rust SDK for [Fitz](https://github.com/cntryl/fitz). The crate uses the
`cntryl_fitz` import name, treats tokens and routes as opaque values, and
supports TCP and binary WebSocket transports.

```toml
[dependencies]
cntryl-fitz = "0.4"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust,no_run
use cntryl_fitz::{Client, Result};

#[tokio::main]
async fn main() -> Result<()> {
    let client = Client::builder("tcp://127.0.0.1:4091", || async {
        // Fetch a fresh token here. The provider is called again on reconnect.
        Ok(std::env::var("FITZ_TOKEN").unwrap_or_default())
    })
    .service_name("orders-worker")
    .build()?;

    client.connect().await?;
    println!("state: {:?}", client.state());
    client.close().await?;
    Ok(())
}
```

`service_name` is optional and is sent in the Wire 3 `CONNECT` payload with the
client build identity. Legacy capability bits remain zero; numeric capability IDs are negotiated separately.

`connect()` waits for Wire 3 `HELLO` on both transports within the configured
connection timeout, so the negotiated message-size and in-flight-request limits
are available before registration.

For a broker that permits anonymous sessions, use
`Client::anonymous("ws://127.0.0.1:4190/ws")`.

The canonical protocol, acceptance criteria, and cross-language scenarios live
in the Fitz server repository under `docs/clients`. Production code in this
crate never creates or inspects JWTs.

## Subscription registrations

All domain operations are async. Domain accessors such as `client.kv()` and
`client.notice()` return typed clients, while subscription and RPC worker
handles implement `futures_core::Stream`. Wire registration IDs remain private
and are replaced transparently after reconnect. Dropping a one-shot future is
cancellation-safe; slow bounded streams terminate with a typed backpressure
error instead of stalling the receive loop.

KV, Queue, Stream, Notice, RPC worker, and Schedule registrations accept exact
routes and whole-segment `*` or `**` patterns, including wildcard realms. KV,
Queue, and Stream patterns must be capable of matching three segments;
Schedule patterns must match four; Notice and RPC have flexible depth. The
broker permits 128 wildcard registrations per domain and session, while exact
registrations do not consume the quota. Lease subscriptions accept only an
exact `lease://realm/area/resource` route.

Notifications expose the exact concrete route. Queue availability
notifications additionally report ready, delayed, and inflight message counts.
Queue reserves accept general whole-segment patterns capable of matching three
segments. Stream READ and SUBSCRIBE accept the complete documented selector
matrix; Stream LAST is concrete-route only. Each returned
`QueueItem` and `StreamReadItem` exposes the
concrete matched route, including `StreamRecord::route` for event records.
Route-less reserve/read/last responses are not supported. If any item contains an
invalid concrete route, the entire response fails closed; the client never
returns a partial reservation or read batch.

Schedule LIST (702) uses cursor pagination. Use `list_v2(None, limit)` to start
a page sequence and pass each returned continuation to the next call. The
compatibility `list(offset, limit)` accepts only an absent or zero offset and
returns the first page. Pages carry `has_more` and an opaque continuation, not a
total count. Message 707 is retired. Global stream continuations reuse the
returned fingerprint and captured-watermark pair.

`NoticeClient::unsubscribe_all()` sends message 503 and completes existing
Notice handles after broker acknowledgment. Schedule `create_batch()` uses
message 706; `list_v2()` is a compatibility API name for cursor LIST on 702.
Terminal RPC error responses surface as `FitzError::Domain`.

Workers can link a downstream call to an inbound request with
`rpc.call_from_request(&request, route, body).await?`. This carries the current
remaining budget and ends the downstream stream when the parent request is
cancelled. Dropping a response stream also sends best-effort cancellation using
the Wire 3 RPC cancellation messages.

RPC timeouts are remaining end-to-end budgets (up to one day). Worker budgets
start at transport receipt, include local buffering time, and cancel
`request.cancellation` locally when they expire. Disconnect also cancels active
worker contexts. A downstream link belongs to that invocation; finishing or
dropping its response stream disposes the link without cancelling the parent or
other calls. An already canceled parent rejects downstream work locally. Broker
cancellation discards buffered requests before application delivery and acknowledges
their cleanup immediately; active requests acknowledge when their context is released.
Older brokers receive unchanged request and registration bytes;
local cancellation reports `Unsupported` when remote cancellation is unavailable.

For an A → B → C chain, B passes its inbound context explicitly:

```rust,no_run
use futures_util::StreamExt;
# async fn forward(rpc: cntryl_fitz::client_domains::rpc::RpcClient,
# mut inbound: cntryl_fitz::client_domains::rpc::RpcRequest) -> cntryl_fitz::Result<()> {
let mut child = rpc.call_from_request(&inbound, "rpc://prod/app/c", &inbound.body).await?;
while let Some(frame) = child.next().await {
    inbound.respond(&frame?.body, false).await?;
}
drop(child);
// Release invocation-owned resources before finishing or dropping the context.
inbound.finish().await?;
# Ok(())
# }
```

Sending a terminal response alone does not acknowledge worker cleanup. Finish
or release the request context only after cleanup has completed; a negotiated
cleanup acknowledgment then lets the broker reclaim cancelled execution credit.
Cancellation is cooperative and best-effort. `Forwarded` confirms routing of
the signal, not stopped work or undone side effects. No cancellation outcome
establishes rollback or makes retry safe after dispatch.

The real SDK chain scenarios run against the candidate broker on either transport:

```console
FITZ_RPC_CHAIN_ADDR=tcp://127.0.0.1:4191 cargo test --test rpc_chain -- --ignored
FITZ_RPC_CHAIN_ADDR=ws://127.0.0.1:4190/ws cargo test --test rpc_chain -- --ignored
```

Set `FITZ_BROKER_JWT_HMAC_SECRET` (and optionally `FITZ_BROKER_JWT_AUDIENCE` and
`FITZ_BROKER_JWT_TENANT`) for the same authenticated scenarios. Stable package
publication and release tags remain separate from these source acceptance checks.

Schedule backend unavailability and broker saturation use the distinct coded
error `error_code::SCHEDULE_BACKEND_ERROR` (`7010`). It is retryable subject to
operation safety and is never mapped to a cron or parse error.

## Local broker

```console
docker compose up -d
```

This starts `ghcr.io/cntryl/fitz:latest` as an authenticated broker on
`127.0.0.1:4090/4091` and an anonymous broker on `127.0.0.1:4190/4191`.
Both are loopback-only and use local storage volumes. The development JWT
secret is `dev-test-secret`, the audience is `fitz`, and tenant `dev` maps to
identity `1`.

Run the broker-backed tests explicitly:

```console
cargo test --test conformance -- --ignored
CONFORMANCE_TRANSPORT=tcp CONFORMANCE_AUTH_MODE=anonymous cargo test --test conformance -- --ignored --nocapture
docker compose down --volumes
```

The broker-backed tests cover KV, Queue, RPC, Lease, Notice, Stream, and
Schedule lifecycles. The conformance runner covers shared scenarios
`CS-001` through `CS-017`, including a real relay-induced transport loss that
must recover on the same `Client` instance.

## Managed leases

`LeaseClient::with_lease` and `with_lease_with_options` supervise acquisition, renewal,
callback cancellation, and release without blocking Tokio executor threads. Their original
one-argument callback shape remains supported. Use `with_lease_authority` or
`with_lease_authority_with_options` when application code also needs the broker-issued
admission fence:

```rust,no_run
# use cntryl_fitz::Client;
# async fn run(client: &Client) {
client
    .lease()
    .expect("lease client")
    .with_lease_authority(
        "lease://my-realm/locks/leader",
        "worker-1",
        30,
        |cancellation, authority| async move {
            while !cancellation.is_cancelled() {
                perform_fenced_step(authority.fencing_token).await?;
            }
            Ok::<(), &'static str>(())
        },
    )
    .await
    .expect("managed lease");
# }
# async fn perform_fenced_step(_fencing_token: u64) -> Result<(), &'static str> { Ok(()) }
```

`LeaseAuthority::fencing_token` is copied from the final successful ACQUIRE response and
stays fixed for that callback even when managed renewal rotates the handle's live credential.
Tokens are ordered only across successive ownership of the same exact lease route. External
stores should atomically retain the greatest accepted token and reject lower values; do not
compare the admission snapshot for equality with a later live broker token. Low-level lease
handles rotate their private live credential after every successful `extend` and become stale
after an uncertain renewal.

## Development

```console
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings -D clippy::pedantic
cargo test --locked --workspace --all-targets --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
cargo package --allow-dirty
```

Licensed under Apache-2.0.


### Queue backpressure and acknowledgement retries

Queue capacity error `4005` means the request was rejected before admission.
Use bounded backoff and a cancellation or deadline budget. For a rejected ACK,
keep the existing reservation and retry its completion while the lease remains
valid; do not rerun the work handler just to retry the ACK. Successful completion
closes the reservation.

A timeout, disconnect, cancellation after sending, or error `4007` can leave the
outcome unknown. Do not blindly replay enqueue, reserve, or completion in those
cases. Reconnection invalidates old reservation handles. A retryable error is a
classification, not a guarantee of automatic retries or exactly-once processing.

### Commit-time persistence

KV BEGIN selects only scope and transaction mode. Choose Buffered or Sync explicitly at each KV and Stream COMMIT. Buffered maps to local Buffered or cloud CloudAsync; Sync maps to local Sync or cloud CloudStrict and is never silently downgraded. Queue remains best effort.

```rust,ignore
// Before: begin(route, TransactionMode::ReadWrite, KvDurability::Sync), then commit().
let tx = client.kv()?.begin(route, TransactionMode::ReadWrite).await?;
tx.commit(KvDurability::Sync).await?;
// Stream retains session.commit(StreamCommitMode::Sync).await?.
```

See the [workload identity example](examples/workload-identity/README.md) for AWS, Entra, Google Cloud, and Kubernetes.
