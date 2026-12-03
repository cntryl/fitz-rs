mod providers;

use azure_identity::{ManagedIdentityCredential, ManagedIdentityCredentialOptions, UserAssignedId};
use cntryl_fitz::{Client, FitzError, Result};
use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

const GOOGLE_IDENTITY_ENDPOINT: &str =
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity";

#[tokio::main]
async fn main() -> ExitCode {
    if run().await.is_ok() {
        ExitCode::SUCCESS
    } else {
        // Provider errors can contain credential response details.
        eprintln!("Fitz connection failed. Check the endpoint, identity, and broker grant.");
        ExitCode::FAILURE
    }
}

fn required(name: &str) -> Result<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| FitzError::Connection(format!("Set {name}")))
}

async fn run() -> Result<()> {
    let endpoint = required("FITZ_ENDPOINT")?;
    let url = url::Url::parse(&endpoint)
        .map_err(|_| FitzError::Connection("Invalid FITZ_ENDPOINT".into()))?;
    if url.scheme() != "wss"
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(FitzError::Connection(
            "FITZ_ENDPOINT must be a wss:// URL without user information".into(),
        ));
    }
    let client = match required("FITZ_IDENTITY")?.as_str() {
        "aws" => {
            let region = required("AWS_REGION")?;
            if region.eq_ignore_ascii_case("aws-global") {
                return Err(FitzError::Connection("Set a regional AWS_REGION".into()));
            }
            let audience = required("FITZ_AUDIENCE")?;
            let config = aws_config::from_env()
                .region(aws_sdk_sts::config::Region::new(region))
                .load()
                .await;
            let sts = aws_sdk_sts::Client::new(&config);
            Client::builder(endpoint, move || {
                let sts = sts.clone();
                let audience = audience.clone();
                async move { providers::aws_token(&sts, &audience).await }
            })
        }
        "azure" => {
            let scope = required("FITZ_AZURE_SCOPE")?;
            if !scope.ends_with("/.default") {
                return Err(FitzError::Connection(
                    "FITZ_AZURE_SCOPE must end in /.default".into(),
                ));
            }
            let options = ManagedIdentityCredentialOptions {
                user_assigned_id: env::var("AZURE_CLIENT_ID")
                    .ok()
                    .filter(|id| !id.is_empty())
                    .map(UserAssignedId::ClientId),
                ..ManagedIdentityCredentialOptions::default()
            };
            let credential = ManagedIdentityCredential::new(Some(options)).map_err(|_| {
                FitzError::Connection("Invalid Entra managed identity configuration".into())
            })?;
            Client::builder(endpoint, move || {
                let credential = credential.clone();
                let scope = scope.clone();
                async move { providers::azure_token(credential.as_ref(), &scope).await }
            })
        }
        "google" => {
            let audience = required("FITZ_AUDIENCE")?;
            let metadata = providers::metadata_client().map_err(|_| {
                FitzError::Connection("Could not initialize metadata client".into())
            })?;
            Client::builder(endpoint, move || {
                let metadata = metadata.clone();
                let audience = audience.clone();
                async move {
                    providers::google_token(&metadata, GOOGLE_IDENTITY_ENDPOINT, &audience).await
                }
            })
        }
        "kubernetes" => {
            let path = PathBuf::from(required("FITZ_TOKEN_FILE")?);
            Client::builder(endpoint, move || {
                let path = path.clone();
                async move { providers::projected_token(&path).await }
            })
        }
        _ => {
            return Err(FitzError::Connection(
                "FITZ_IDENTITY must be aws, azure, google, or kubernetes".into(),
            ));
        }
    }
    .build()?;

    let result = tokio::select! {
        status = tokio::signal::ctrl_c() => status.map_err(|error| FitzError::Connection(error.to_string())),
        result = client.connect() => {
            if result.is_ok() {
                println!("Connected to Fitz. Press Ctrl+C to close.");
                tokio::signal::ctrl_c().await.map_err(|error| FitzError::Connection(error.to_string()))
            } else {
                result
            }
        }
    };
    let closed = client.close().await;
    result.and(closed)
}
