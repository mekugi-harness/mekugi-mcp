use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::{STANDARD as BASE64_STD, URL_SAFE_NO_PAD as BASE64_URL};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue, IF_MATCH};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::sync::{Mutex, RwLock};

pub const DEFAULT_SBX_BASE_URL: &str = "https://connect.docker.com/sandboxes";
pub const DEFAULT_DOCKER_AUTH_URL: &str = "https://hub.docker.com/v2/auth/token";
pub const DEFAULT_SBX_POLL_INTERVAL_MS: u64 = 5_000;
const TOKEN_REFRESH_SKEW_SECS: i64 = 30;
const DEFAULT_TOKEN_TTL_SECS: i64 = 300;
const MAX_PAGINATION_PAGES: usize = 50;

#[derive(Debug, Error)]
pub enum SbxError {
    #[error("Docker Sandboxes auth error: {0}")]
    Auth(String),
    #[error("Docker Sandboxes HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Docker Sandboxes API error ({status}): {message}")]
    Api { status: u16, message: String },
    #[error("Docker Sandboxes error: {0}")]
    Other(String),
}

#[derive(Debug, Clone)]
pub enum SbxAuthConfig {
    Bearer(String),
    Pat { username: String, pat: String },
}

#[derive(Debug, Clone)]
pub struct SbxConfig {
    pub auth: SbxAuthConfig,
    pub base_url: String,
    pub auth_url: String,
    pub poll_interval: Duration,
    pub default_image: Option<String>,
    pub default_kit: Option<String>,
}

impl SbxConfig {
    /// Resolve optional Docker Cloud Sandboxes configuration from environment variables.
    ///
    /// Auto-enables when `DOCKER_ACCESS_TOKEN` or both `DOCKER_USERNAME` and `DOCKER_PAT`
    /// are set, unless `DOCKER_SANDBOXES_ENABLED=false`.
    pub fn from_env() -> Result<Option<Self>, SbxError> {
        let enabled_raw = std::env::var("DOCKER_SANDBOXES_ENABLED")
            .ok()
            .map(|v| v.trim().to_ascii_lowercase())
            .filter(|v| !v.is_empty());

        if matches!(enabled_raw.as_deref(), Some("0" | "false" | "no" | "off")) {
            return Ok(None);
        }
        let explicitly_enabled = matches!(enabled_raw.as_deref(), Some("1" | "true" | "yes" | "on"));

        let access_token = std::env::var("DOCKER_ACCESS_TOKEN")
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty());
        let username = std::env::var("DOCKER_USERNAME")
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty());
        let pat = std::env::var("DOCKER_PAT")
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty());

        let auth = if let Some(tok) = access_token {
            SbxAuthConfig::Bearer(tok)
        } else if let (Some(u), Some(p)) = (username, pat) {
            SbxAuthConfig::Pat {
                username: u,
                pat: p,
            }
        } else if explicitly_enabled {
            return Err(SbxError::Auth(
                "DOCKER_SANDBOXES_ENABLED is true, but neither DOCKER_ACCESS_TOKEN nor DOCKER_USERNAME+DOCKER_PAT is set".into(),
            ));
        } else {
            return Ok(None);
        };

        let base_url = std::env::var("DOCKER_SANDBOXES_BASE_URL")
            .ok()
            .map(|v| v.trim().trim_end_matches('/').to_owned())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_SBX_BASE_URL.to_owned());

        let auth_url = std::env::var("DOCKER_HUB_AUTH_URL")
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_DOCKER_AUTH_URL.to_owned());

        let poll_ms = std::env::var("DOCKER_SANDBOXES_POLL_INTERVAL_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_SBX_POLL_INTERVAL_MS)
            .clamp(500, 120_000);

        let default_image = std::env::var("DOCKER_SANDBOXES_DEFAULT_IMAGE")
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty());

        let default_kit = std::env::var("DOCKER_SANDBOXES_DEFAULT_KIT")
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty());

        Ok(Some(Self {
            auth,
            base_url,
            auth_url,
            poll_interval: Duration::from_millis(poll_ms),
            default_image,
            default_kit,
        }))
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxResources {
    #[serde(default, deserialize_with = "deserialize_opt_u32_or_string")]
    pub cpus: Option<u32>,
    #[serde(default, deserialize_with = "deserialize_opt_u32_or_string")]
    pub memory_mib: Option<u32>,
}

fn deserialize_opt_u32_or_string<'de, D>(deserializer: D) -> Result<Option<u32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<Value>::deserialize(deserializer)?;
    match opt {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid u32 number: {n}"))),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                trimmed
                    .parse::<u32>()
                    .map(Some)
                    .map_err(|e| serde::de::Error::custom(format!("invalid u32 string '{s}': {e}")))
            }
        }
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected integer or string, got {other}"
        ))),
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxPlatform {
    #[serde(default)]
    pub os: Option<String>,
    #[serde(default)]
    pub architecture: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxEndpoint {
    pub uri: String,
    #[serde(default)]
    pub protocol: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AppliedKit {
    #[serde(default)]
    pub r#ref: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxPort {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub number: Option<u16>,
    #[serde(default)]
    pub protocol: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub public_url: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxCore {
    pub status: String,
    #[serde(default)]
    pub resources: Option<SandboxResources>,
    #[serde(default)]
    pub platform: Option<SandboxPlatform>,
    #[serde(default)]
    pub endpoint: Option<SandboxEndpoint>,
    #[serde(default)]
    pub applied_kits: Vec<AppliedKit>,
    #[serde(default)]
    pub ports: Vec<SandboxPort>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub etag: Option<String>,
    #[serde(default)]
    pub image: Option<String>,
    #[serde(default)]
    pub image_ref: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxFailure {
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxRecord {
    pub name: String,
    pub uid: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub core: SandboxCore,
    #[serde(default)]
    pub failure: Option<SandboxFailure>,
}

impl SandboxRecord {
    pub fn resource_id(&self) -> &str {
        self.name.strip_prefix("sandboxes/").unwrap_or(&self.name)
    }

    pub fn image_display(&self) -> Option<String> {
        self.core
            .image
            .clone()
            .or_else(|| self.core.image_ref.clone())
    }

    pub fn kit_refs(&self) -> Vec<String> {
        self.core
            .applied_kits
            .iter()
            .filter_map(|k| k.r#ref.clone())
            .collect()
    }
}

#[derive(Debug, Clone, Default)]
pub struct CreateSandboxParams {
    pub name: Option<String>,
    pub image: Option<String>,
    pub kits: Vec<String>,
    pub cpus: Option<u32>,
    pub memory_mib: Option<u32>,
    pub size: Option<String>,
    pub env: BTreeMap<String, String>,
    pub labels: BTreeMap<String, String>,
    pub pull_policy: Option<String>,
    pub platform_os: Option<String>,
    pub platform_arch: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ExecProcessResult {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub incomplete: bool,
}

#[derive(Debug, Clone)]
pub struct ProcessOutputPage {
    pub text: String,
    pub next_resume_from: Option<String>,
    pub exit_code: Option<i32>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListSandboxesResponse {
    #[serde(default)]
    sandboxes: Vec<SandboxRecord>,
    #[serde(default)]
    next_page_token: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EndpointCredentialResponse {
    token: String,
    #[serde(default)]
    expire_time: Option<String>,
}

#[derive(Debug, Clone)]
struct CachedToken {
    token: String,
    expires_at_unix: i64,
}

impl CachedToken {
    fn is_fresh(&self) -> bool {
        now_unix() + TOKEN_REFRESH_SKEW_SECS < self.expires_at_unix
    }
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn parse_jwt_exp(jwt: &str) -> Option<i64> {
    let payload_b64 = jwt.split('.').nth(1)?;
    let decoded = BASE64_URL.decode(payload_b64).ok()?;
    let val: Value = serde_json::from_slice(&decoded).ok()?;
    val.get("exp").and_then(Value::as_i64)
}

fn parse_rfc3339_unix(ts: &str) -> Option<i64> {
    OffsetDateTime::parse(ts, &Rfc3339)
        .ok()
        .map(|dt| dt.unix_timestamp())
}

pub fn resolve_size_resources(size: &str) -> Option<(u32, u32)> {
    match size.trim().to_ascii_lowercase().as_str() {
        "micro" => Some((1, 2048)),
        "small" => Some((2, 4096)),
        "medium" => Some((4, 8192)),
        "large" => Some((8, 16384)),
        "xl" => Some((16, 32768)),
        _ => None,
    }
}

#[derive(Debug)]
pub struct SbxClient {
    config: SbxConfig,
    http: reqwest::Client,
    mgmt_token: RwLock<Option<CachedToken>>,
    mgmt_refresh_lock: Mutex<()>,
    endpoint_tokens: RwLock<HashMap<String, CachedToken>>,
}

impl SbxClient {
    pub fn new(config: SbxConfig) -> Result<Self, SbxError> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            config,
            http,
            mgmt_token: RwLock::new(None),
            mgmt_refresh_lock: Mutex::new(()),
            endpoint_tokens: RwLock::new(HashMap::new()),
        })
    }

    pub fn config(&self) -> &SbxConfig {
        &self.config
    }

    pub async fn invalidate_endpoint_token(&self, uid: &str) {
        self.endpoint_tokens.write().await.remove(uid);
    }

    async fn management_token(&self) -> Result<String, SbxError> {
        match &self.config.auth {
            SbxAuthConfig::Bearer(tok) => Ok(tok.clone()),
            SbxAuthConfig::Pat { username, pat } => {
                if let Some(cached) = self.mgmt_token.read().await.as_ref()
                    && cached.is_fresh()
                {
                    return Ok(cached.token.clone());
                }
                let _refresh_guard = self.mgmt_refresh_lock.lock().await;
                if let Some(cached) = self.mgmt_token.read().await.as_ref()
                    && cached.is_fresh()
                {
                    return Ok(cached.token.clone());
                }

                let resp = self
                    .http
                    .post(&self.config.auth_url)
                    .json(&json!({
                        "identifier": username,
                        "secret": pat,
                    }))
                    .send()
                    .await?;
                let status = resp.status();
                if !status.is_success() {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(SbxError::Auth(format!(
                        "Docker Hub PAT exchange failed ({}): {}",
                        status.as_u16(),
                        body
                    )));
                }
                let data: Value = resp.json().await?;
                let token = data
                    .get("access_token")
                    .or_else(|| data.get("token"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        SbxError::Auth("Docker Hub auth response missing access_token".into())
                    })?
                    .to_owned();
                let expires_at_unix =
                    parse_jwt_exp(&token).unwrap_or_else(|| now_unix() + DEFAULT_TOKEN_TTL_SECS);
                *self.mgmt_token.write().await = Some(CachedToken {
                    token: token.clone(),
                    expires_at_unix,
                });
                Ok(token)
            }
        }
    }

    async fn mgmt_headers(&self, etag: Option<&str>) -> Result<HeaderMap, SbxError> {
        let token = self.management_token().await?;
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|e| SbxError::Auth(e.to_string()))?,
        );
        if let Some(tag) = etag
            && !tag.is_empty()
        {
            headers.insert(
                IF_MATCH,
                HeaderValue::from_str(tag)
                    .map_err(|e| SbxError::Other(format!("Invalid ETag: {e}")))?,
            );
        }
        Ok(headers)
    }

    async fn check_response(resp: reqwest::Response) -> Result<reqwest::Response, SbxError> {
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        let code = status.as_u16();
        let body = resp.text().await.unwrap_or_default();
        let message = serde_json::from_str::<Value>(&body)
            .ok()
            .and_then(|v| {
                v.get("message")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            })
            .filter(|m| !m.is_empty())
            .unwrap_or(body);
        Err(SbxError::Api {
            status: code,
            message,
        })
    }

    pub async fn list_sandboxes(&self) -> Result<Vec<SandboxRecord>, SbxError> {
        let mut all = Vec::new();
        let mut page_token: Option<String> = None;

        for _ in 0..MAX_PAGINATION_PAGES {
            let headers = self.mgmt_headers(None).await?;
            let url = format!("{}/v1/sandboxes", self.config.base_url);
            let mut req = self.http.get(&url).headers(headers);
            if let Some(tok) = &page_token {
                req = req.query(&[("pageToken", tok.as_str())]);
            }
            let resp = Self::check_response(req.send().await?).await?;
            let page: ListSandboxesResponse = resp.json().await?;
            all.extend(page.sandboxes);
            match page.next_page_token {
                Some(next) if !next.is_empty() => page_token = Some(next),
                _ => break,
            }
        }
        Ok(all)
    }

    pub async fn get_sandbox(&self, sandbox_id: &str) -> Result<SandboxRecord, SbxError> {
        let id = sandbox_id.strip_prefix("sandboxes/").unwrap_or(sandbox_id);
        let headers = self.mgmt_headers(None).await?;
        let url = format!("{}/v1/sandboxes/{id}", self.config.base_url);
        let resp = Self::check_response(self.http.get(&url).headers(headers).send().await?).await?;
        Ok(resp.json().await?)
    }

    pub async fn create_sandbox(
        &self,
        params: CreateSandboxParams,
    ) -> Result<SandboxRecord, SbxError> {
        let mut body = serde_json::Map::new();
        if let Some(name) = params.name.filter(|s| !s.trim().is_empty()) {
            body.insert("displayName".into(), Value::String(name));
        }

        let effective_image = params
            .image
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                if params.kits.is_empty() {
                    self.config.default_image.clone()
                } else {
                    None
                }
            });

        if let Some(image) = effective_image {
            // Docker Cloud Sandboxes distinguishes managed image resource names
            // ("images/<id>" -> "image") from OCI registry refs (e.g.
            // "docker.io/yusing/mekugi-dev:latest" -> "imageRef").
            if image.starts_with("images/") {
                body.insert("image".into(), Value::String(image));
            } else {
                body.insert("imageRef".into(), Value::String(image));
            }
        }

        if !params.kits.is_empty() {
            let kits_json: Vec<Value> = params
                .kits
                .iter()
                .map(|k| json!({ "artifact": { "ref": k } }))
                .collect();
            body.insert("kits".into(), Value::Array(kits_json));
        } else if !body.contains_key("image") && !body.contains_key("imageRef") {
            let default_kit = self
                .config
                .default_kit
                .as_deref()
                .unwrap_or("shell");
            body.insert(
                "kits".into(),
                json!([{ "artifact": { "ref": default_kit } }]),
            );
        }

        let (size_cpus, size_mem) = params
            .size
            .as_deref()
            .and_then(resolve_size_resources)
            .map(|(c, m)| (Some(c), Some(m)))
            .unwrap_or((None, None));
        let cpus = params.cpus.or(size_cpus);
        let memory_mib = params.memory_mib.or(size_mem);
        if cpus.is_some() || memory_mib.is_some() {
            let mut res = serde_json::Map::new();
            if let Some(c) = cpus {
                res.insert("cpus".into(), json!(c));
            }
            if let Some(m) = memory_mib {
                res.insert("memoryMib".into(), json!(m));
            }
            body.insert("resources".into(), Value::Object(res));
        }

        if !params.env.is_empty() {
            body.insert("environment".into(), json!(params.env));
        }
        if !params.labels.is_empty() {
            body.insert("labels".into(), json!(params.labels));
        }
        if let Some(pp) = params.pull_policy.filter(|s| !s.trim().is_empty()) {
            body.insert("pullPolicy".into(), Value::String(pp));
        }
        if params.platform_os.is_some() || params.platform_arch.is_some() {
            let mut plat = serde_json::Map::new();
            if let Some(os) = params.platform_os {
                plat.insert("os".into(), Value::String(os));
            }
            if let Some(arch) = params.platform_arch {
                plat.insert("architecture".into(), Value::String(arch));
            }
            body.insert("platform".into(), Value::Object(plat));
        }

        let headers = self.mgmt_headers(None).await?;
        let url = format!("{}/v1/sandboxes", self.config.base_url);
        let resp = Self::check_response(
            self.http
                .post(&url)
                .headers(headers)
                .json(&Value::Object(body))
                .send()
                .await?,
        )
        .await?;
        Ok(resp.json().await?)
    }

    pub async fn start_sandbox(&self, sandbox_id: &str) -> Result<SandboxRecord, SbxError> {
        let current = self.get_sandbox(sandbox_id).await?;
        let id = current.resource_id();
        let headers = self.mgmt_headers(current.core.etag.as_deref()).await?;
        let url = format!("{}/v1/sandboxes/{id}/start", self.config.base_url);
        let resp = Self::check_response(
            self.http
                .post(&url)
                .headers(headers)
                .json(&json!({}))
                .send()
                .await?,
        )
        .await?;
        Ok(resp.json().await?)
    }

    pub async fn stop_sandbox(&self, sandbox_id: &str) -> Result<SandboxRecord, SbxError> {
        let current = self.get_sandbox(sandbox_id).await?;
        let id = current.resource_id();
        let headers = self.mgmt_headers(current.core.etag.as_deref()).await?;
        let url = format!("{}/v1/sandboxes/{id}/stop", self.config.base_url);
        let resp = Self::check_response(
            self.http
                .post(&url)
                .headers(headers)
                .json(&json!({}))
                .send()
                .await?,
        )
        .await?;
        self.endpoint_tokens.write().await.remove(&current.uid);
        Ok(resp.json().await?)
    }

    pub async fn delete_sandbox(&self, sandbox_id: &str, force: bool) -> Result<(), SbxError> {
        let current = self.get_sandbox(sandbox_id).await?;
        let id = current.resource_id();
        let headers = self.mgmt_headers(current.core.etag.as_deref()).await?;
        let url = format!("{}/v1/sandboxes/{id}", self.config.base_url);
        let mut req = self.http.delete(&url).headers(headers);
        if force {
            req = req.query(&[("force", "true")]);
        }
        Self::check_response(req.send().await?).await?;
        self.endpoint_tokens.write().await.remove(&current.uid);
        Ok(())
    }

    pub async fn expose_port(
        &self,
        sandbox_id: &str,
        port: u16,
    ) -> Result<SandboxPort, SbxError> {
        let id = sandbox_id.strip_prefix("sandboxes/").unwrap_or(sandbox_id);
        let headers = self.mgmt_headers(None).await?;
        let url = format!("{}/v1/sandboxes/{id}/ports", self.config.base_url);
        let resp = Self::check_response(
            self.http
                .post(&url)
                .headers(headers)
                .json(&json!({
                    "port": {
                        "number": port,
                        "protocol": "tcp"
                    }
                }))
                .send()
                .await?,
        )
        .await?;
        Ok(resp.json().await?)
    }

    pub async fn wait_for_status(
        &self,
        sandbox_id: &str,
        target_status: &str,
        timeout: Duration,
    ) -> Result<SandboxRecord, SbxError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rec = self.get_sandbox(sandbox_id).await?;
            if rec.core.status == target_status {
                return Ok(rec);
            }
            if rec.core.status == "failed" {
                let msg = rec
                    .failure
                    .as_ref()
                    .and_then(|f| f.message.as_deref())
                    .unwrap_or("sandbox entered failed state");
                return Err(SbxError::Other(format!(
                    "Sandbox '{}' failed: {msg}",
                    rec.display_name.as_deref().unwrap_or(rec.resource_id())
                )));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(SbxError::Other(format!(
                    "Timed out waiting for sandbox '{}' to reach status '{target_status}' (current: '{}')",
                    rec.display_name.as_deref().unwrap_or(rec.resource_id()),
                    rec.core.status
                )));
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    pub async fn endpoint_token(&self, rec: &SandboxRecord) -> Result<String, SbxError> {
        if let Some(cached) = self.endpoint_tokens.read().await.get(&rec.uid)
            && cached.is_fresh()
        {
            return Ok(cached.token.clone());
        }
        let id = rec.resource_id();
        let headers = self.mgmt_headers(None).await?;
        let url = format!(
            "{}/v1/sandboxes/{id}/endpoint-credentials",
            self.config.base_url
        );
        let resp = Self::check_response(
            self.http
                .post(&url)
                .headers(headers)
                .json(&json!({
                    "permissions": [
                        "sandboxesExec",
                        "sandboxesFilesRead",
                        "sandboxesFilesWrite"
                    ]
                }))
                .send()
                .await?,
        )
        .await?;
        let cred: EndpointCredentialResponse = resp.json().await?;
        let expires_at_unix = cred
            .expire_time
            .as_deref()
            .and_then(parse_rfc3339_unix)
            .or_else(|| parse_jwt_exp(&cred.token))
            .unwrap_or_else(|| now_unix() + DEFAULT_TOKEN_TTL_SECS);
        self.endpoint_tokens.write().await.insert(
            rec.uid.clone(),
            CachedToken {
                token: cred.token.clone(),
                expires_at_unix,
            },
        );
        Ok(cred.token)
    }

    pub async fn exec_process(
        &self,
        rec: &SandboxRecord,
        cmd: Vec<String>,
        working_dir: Option<&str>,
        env: Option<&BTreeMap<String, String>>,
        timeout: Duration,
    ) -> Result<ExecProcessResult, SbxError> {
        let endpoint = rec
            .core
            .endpoint
            .as_ref()
            .map(|e| e.uri.trim_end_matches('/'))
            .ok_or_else(|| {
                SbxError::Other(format!(
                    "Sandbox '{}' has no active endpoint (status: {})",
                    rec.display_name.as_deref().unwrap_or(rec.resource_id()),
                    rec.core.status
                ))
            })?;
        let token = self.endpoint_token(rec).await?;
        let mut body = serde_json::Map::new();
        body.insert("cmd".into(), json!(cmd));
        if let Some(wd) = working_dir
            && !wd.is_empty()
        {
            body.insert("workingDir".into(), Value::String(wd.to_owned()));
        }
        if let Some(e) = env
            && !e.is_empty()
        {
            body.insert("env".into(), json!(e));
        }

        let url = format!("{endpoint}/v1/processes/exec");
        let resp = Self::check_response(
            self.http
                .post(&url)
                .header(AUTHORIZATION, format!("Bearer {token}"))
                .header(CONTENT_TYPE, "application/json")
                .timeout(timeout)
                .json(&Value::Object(body))
                .send()
                .await?,
        )
        .await?;
        let raw: Value = resp.json().await?;
        let exit_code = raw.get("exitCode").and_then(Value::as_i64).unwrap_or(0) as i32;
        let incomplete = raw
            .get("incomplete")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let stdout = decode_proto_bytes(raw.get("stdout"));
        let stderr = decode_proto_bytes(raw.get("stderr"));
        Ok(ExecProcessResult {
            exit_code,
            stdout,
            stderr,
            incomplete,
        })
    }

    pub async fn create_process(
        &self,
        rec: &SandboxRecord,
        cmd: Vec<String>,
        working_dir: Option<&str>,
        env: Option<&BTreeMap<String, String>>,
        tty: bool,
    ) -> Result<String, SbxError> {
        let endpoint = rec
            .core
            .endpoint
            .as_ref()
            .map(|e| e.uri.trim_end_matches('/'))
            .ok_or_else(|| SbxError::Other("Sandbox has no active endpoint".into()))?;
        let token = self.endpoint_token(rec).await?;
        let mut body = serde_json::Map::new();
        body.insert("cmd".into(), json!(cmd));
        if let Some(wd) = working_dir
            && !wd.is_empty()
        {
            body.insert("workingDir".into(), Value::String(wd.to_owned()));
        }
        if let Some(e) = env
            && !e.is_empty()
        {
            body.insert("env".into(), json!(e));
        }
        if tty {
            body.insert(
                "pty".into(),
                json!({ "initialSize": { "cols": 120, "rows": 40 } }),
            );
        }
        let url = format!("{endpoint}/v1/processes");
        let resp = Self::check_response(
            self.http
                .post(&url)
                .header(AUTHORIZATION, format!("Bearer {token}"))
                .json(&Value::Object(body))
                .send()
                .await?,
        )
        .await?;
        let raw: Value = resp.json().await?;
        let name = raw
            .get("name")
            .or_else(|| raw.get("process").and_then(|p| p.get("name")))
            .and_then(Value::as_str)
            .ok_or_else(|| SbxError::Other("CreateProcess response missing name".into()))?;
        Ok(name.strip_prefix("processes/").unwrap_or(name).to_owned())
    }

    pub async fn interact_process(
        &self,
        rec: &SandboxRecord,
        process_id: &str,
        stdin: Option<&[u8]>,
        close_stdin: bool,
    ) -> Result<(), SbxError> {
        let endpoint = rec
            .core
            .endpoint
            .as_ref()
            .map(|e| e.uri.trim_end_matches('/'))
            .ok_or_else(|| SbxError::Other("Sandbox has no active endpoint".into()))?;
        let token = self.endpoint_token(rec).await?;
        let url = format!("{endpoint}/v1/processes/{process_id}/interact");
        if let Some(bytes) = stdin
            && !bytes.is_empty()
        {
            let encoded = BASE64_STD.encode(bytes);
            Self::check_response(
                self.http
                    .post(&url)
                    .header(AUTHORIZATION, format!("Bearer {token}"))
                    .json(&json!({ "stdin": encoded }))
                    .send()
                    .await?,
            )
            .await?;
        }
        if close_stdin {
            Self::check_response(
                self.http
                    .post(&url)
                    .header(AUTHORIZATION, format!("Bearer {token}"))
                    .json(&json!({ "closeStdin": true }))
                    .send()
                    .await?,
            )
            .await?;
        }
        Ok(())
    }

    pub async fn read_process_output(
        &self,
        rec: &SandboxRecord,
        process_id: &str,
        resume_from: Option<&str>,
    ) -> Result<ProcessOutputPage, SbxError> {
        let endpoint = rec
            .core
            .endpoint
            .as_ref()
            .map(|e| e.uri.trim_end_matches('/'))
            .ok_or_else(|| SbxError::Other("Sandbox has no active endpoint".into()))?;
        let token = self.endpoint_token(rec).await?;
        let url = format!("{endpoint}/v1/processes/{process_id}/output");
        let mut req = self
            .http
            .get(&url)
            .header(AUTHORIZATION, format!("Bearer {token}"));
        if let Some(cursor) = resume_from.filter(|s| !s.is_empty()) {
            req = req.query(&[("resumeFrom", cursor)]);
        }
        let resp = Self::check_response(
            req.send().await?,
        )
        .await?;
        let text = resp.text().await.unwrap_or_default();
        let mut out = String::new();
        let mut next_resume_from: Option<String> = None;
        let mut exit_code: Option<i32> = None;
        for line in text.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
                if let Some(chunks) = val.get("chunks").and_then(Value::as_array) {
                    for chunk in chunks {
                        out.push_str(&decode_proto_bytes(chunk.get("data")));
                    }
                }
                if let Some(chunk) = val.get("chunk") {
                    out.push_str(&decode_proto_bytes(chunk.get("data")));
                }
                if let Some(cursor) = val.get("nextResumeFrom") {
                    if let Some(s) = cursor.as_str() {
                        if !s.is_empty() {
                            next_resume_from = Some(s.to_owned());
                        }
                    } else if let Some(n) = cursor.as_u64() {
                        next_resume_from = Some(n.to_string());
                    }
                }
                if let Some(ex) = val.get("exited") {
                    exit_code = Some(ex.get("exitCode").and_then(Value::as_i64).unwrap_or(0) as i32);
                }
                if let Some(data) = val.get("output").and_then(Value::as_str) {
                    out.push_str(data);
                }
                if let Some(proc_obj) = val.get("process")
                    && proc_obj.get("status").and_then(Value::as_str) == Some("exited")
                {
                    exit_code = Some(
                        proc_obj
                            .get("exitCode")
                            .and_then(Value::as_i64)
                            .unwrap_or(0) as i32,
                    );
                }
            }
        }
        Ok(ProcessOutputPage {
            text: out,
            next_resume_from,
            exit_code,
        })
    }
}

fn decode_proto_bytes(val: Option<&Value>) -> String {
    let Some(v) = val else {
        return String::new();
    };
    if let Some(s) = v.as_str() {
        if let Ok(bytes) = BASE64_STD.decode(s) {
            return String::from_utf8_lossy(&bytes).into_owned();
        }
        return s.to_owned();
    }
    String::new()
}
