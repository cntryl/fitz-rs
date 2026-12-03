use azure_core::credentials::TokenCredential;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use cntryl_fitz::{FitzError, Result};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub async fn aws_token(client: &aws_sdk_sts::Client, audience: &str) -> Result<String> {
    let response = client
        .get_web_identity_token()
        .audience(audience)
        .signing_algorithm("RS256")
        .duration_seconds(300)
        .send()
        .await
        .map_err(|_| FitzError::Connection("AWS STS token acquisition failed".into()))?;
    require_fresh(
        response.web_identity_token(),
        response
            .expiration()
            .map(aws_sdk_sts::primitives::DateTime::secs),
    )
}

pub async fn azure_token(credential: &dyn TokenCredential, scope: &str) -> Result<String> {
    let response = credential
        .get_token(&[scope], None)
        .await
        .map_err(|_| FitzError::Connection("Entra token acquisition failed".into()))?;
    require_fresh(
        Some(response.token.secret()),
        Some(response.expires_on.unix_timestamp()),
    )
}

pub fn metadata_client() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
}

#[derive(serde::Deserialize)]
struct Claims {
    exp: i64,
}

pub async fn google_token(
    client: &reqwest::Client,
    identity_endpoint: &str,
    audience: &str,
) -> Result<String> {
    let failure = || FitzError::Connection("Google metadata ID token acquisition failed".into());
    let response = client
        .get(identity_endpoint)
        .header("Metadata-Flavor", "Google")
        .query(&[("audience", audience)])
        .send()
        .await
        .map_err(|_| failure())?;
    if !response.status().is_success()
        || response
            .headers()
            .get("Metadata-Flavor")
            .is_none_or(|header| header != "Google")
    {
        return Err(failure());
    }
    let text = response.text().await.map_err(|_| failure())?;
    let token = text.trim();
    // Only read the lifetime here. Fitz verifies the token's signature and claims.
    let payload = token.split('.').nth(1).ok_or_else(failure)?;
    let bytes = URL_SAFE_NO_PAD.decode(payload).map_err(|_| failure())?;
    let claims: Claims = serde_json::from_slice(&bytes).map_err(|_| failure())?;
    require_fresh(Some(token), Some(claims.exp))
}

pub async fn projected_token(path: &Path) -> Result<String> {
    let token = tokio::fs::read_to_string(path).await.map_err(|_| {
        FitzError::Connection("Could not read projected ServiceAccount token".into())
    })?;
    let token = token.trim();
    if token.is_empty() {
        return Err(FitzError::Connection(
            "The projected ServiceAccount token file is empty".into(),
        ));
    }
    Ok(token.to_owned())
}

fn require_fresh(token: Option<&str>, expiration: Option<i64>) -> Result<String> {
    let deadline = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .saturating_add(30);
    let expires = expiration.and_then(|seconds| u64::try_from(seconds).ok());
    if let Some(token) = token.filter(|token| !token.trim().is_empty())
        && expires.is_some_and(|expires| expires > deadline)
    {
        return Ok(token.to_owned());
    }
    Err(FitzError::Connection(
        "The identity provider returned no usable token".into(),
    ))
}

#[cfg(test)]
mod tests;
