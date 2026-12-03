# Fitz workload identity example

This Rust worker connects to Fitz and stays connected until Ctrl+C. The SDK invokes
`TokenProvider` on initial CONNECT and on each reconnect. AWS, Entra, and Google
acquisition reject tokens with 30 seconds or less remaining. The provider can return
the same credential while it is valid according to the issuer's refresh policy.

Configure the broker's issuer trust, workload audience, and a local grant for the exact
identity and provisioned route family. Grant only the routes and operations that the
worker needs. Configure the realm independently where applicable. Use a `wss://` endpoint
with a certificate trusted by the worker. [Fitz workload identity guide](https://github.com/cntryl/fitz/blob/main/docs/user-guides/workload-identity.md)

## Run

Set the worker's environment, then start it.

```sh
export FITZ_ENDPOINT=wss://fitz.example.com/ws
export FITZ_IDENTITY=aws
export AWS_REGION=us-east-1
export FITZ_AUDIENCE=https://fitz.example.com/worker
cargo run --locked --manifest-path examples/workload-identity/Cargo.toml
```

| Identity | Worker settings | Deployment prerequisite |
| --- | --- | --- |
| `aws` | `AWS_REGION`, `FITZ_AUDIENCE` | Enable IAM outbound federation and allow the assigned role to call `sts:GetWebIdentityToken` for this audience. The callback requests RS256 and a 300-second lifetime from regional STS. |
| `azure` | `FITZ_AZURE_SCOPE` such as `api://<broker-api-id>/.default`, optional `AZURE_CLIENT_ID` | Attach a managed identity and configure the broker API to issue compatible app-only tokens. Set the client ID to select a user-assigned identity. |
| `google` | `FITZ_AUDIENCE` | Attach the service account to a worker with a Google Compute metadata identity endpoint. Bind the service account's numeric subject in Fitz. |
| `kubernetes` | `FITZ_TOKEN_FILE` such as `/var/run/fitz/identity/token` | Configure broker trust for the cluster issuer and bind the intended namespace and ServiceAccount. |

For Kubernetes, project a ServiceAccount token with the broker audience and mount the
projected directory without `subPath` so kubelet can rotate the token. The callback
opens the file afresh on every attempt and rejects an empty projection.
[Kubernetes ServiceAccount projection](https://kubernetes.io/docs/tasks/configure-pod-container/configure-service-account/#serviceaccount-token-volume-projection)

Use a current stable Rust toolchain for the example's cloud dependencies. Its standalone manifest enables TLS for the SDK's WebSocket transport.

## Local checks

```sh
cargo test --locked --manifest-path examples/workload-identity/Cargo.toml
```

The local checks use deterministic fixtures. Production federation depends on the
issuer, cloud identity assignment, broker trust, and role bindings in the deployment.
