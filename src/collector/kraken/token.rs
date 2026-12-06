//! Kraken WebSocket auth token, needed only by `level3`. A token is good for 15 minutes,
//! so a fresh one is fetched on every connect (v1 bug: reusing an expired one).

use anyhow::{bail, Context};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256, Sha512};
use tokio::sync::Mutex;

pub const API_KEY_ENV: &str = "KRAKEN_API_KEY";
pub const API_SECRET_ENV: &str = "KRAKEN_API_PRIVATE_KEY";

const BASE_URL: &str = "https://api.kraken.com";
const PATH: &str = "/0/private/GetWebSocketsToken";

/// Shared by every level3 pipeline. Kraken rejects a nonce that isn't larger than the
/// last one used with this key, so fetches take turns and the nonce only goes up.
pub struct TokenSource {
    api_key: String,
    secret: Vec<u8>,
    client: reqwest::Client,
    last_nonce: Mutex<u64>,
}

impl TokenSource {
    /// Reads the key pair from the environment. Fails at startup, not at the first
    /// connect, if it's missing.
    pub fn from_env() -> anyhow::Result<TokenSource> {
        let api_key = std::env::var(API_KEY_ENV)
            .with_context(|| format!("{API_KEY_ENV} is not set (needed for level3)"))?;
        let secret = std::env::var(API_SECRET_ENV)
            .with_context(|| format!("{API_SECRET_ENV} is not set (needed for level3)"))?;
        let secret = BASE64
            .decode(secret.trim())
            .with_context(|| format!("{API_SECRET_ENV} isn't valid base64"))?;
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()?;
        Ok(TokenSource {
            api_key,
            secret,
            client,
            last_nonce: Mutex::new(0),
        })
    }

    pub async fn fetch(&self) -> anyhow::Result<String> {
        // Held until the request finishes, so nonces reach Kraken in order.
        let mut last = self.last_nonce.lock().await;
        let now_ms = chrono::Utc::now().timestamp_millis() as u64;
        let nonce = now_ms.max(*last + 1);
        *last = nonce;

        let body = format!("nonce={nonce}");
        let response = self
            .client
            .post(format!("{BASE_URL}{PATH}"))
            .header("API-Key", &self.api_key)
            .header("API-Sign", self.sign(nonce, &body)?)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
            .context("GetWebSocketsToken request failed")?;
        let status = response.status();
        let json: serde_json::Value = response
            .json()
            .await
            .with_context(|| format!("GetWebSocketsToken: HTTP {status}, body isn't JSON"))?;

        if let Some(errors) = json["error"].as_array().filter(|e| !e.is_empty()) {
            bail!("GetWebSocketsToken: {errors:?}");
        }
        json["result"]["token"]
            .as_str()
            .map(str::to_string)
            .context("GetWebSocketsToken: no token in the response")
    }

    /// Kraken's REST signature: HMAC-SHA512(secret, path + SHA256(nonce + body)), base64.
    fn sign(&self, nonce: u64, body: &str) -> anyhow::Result<String> {
        let digest = Sha256::digest(format!("{nonce}{body}").as_bytes());
        let mut mac = Hmac::<Sha512>::new_from_slice(&self.secret)?;
        mac.update(PATH.as_bytes());
        mac.update(&digest);
        Ok(BASE64.encode(mac.finalize().into_bytes()))
    }
}
