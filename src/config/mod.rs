use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{collections::BTreeMap, fs, net::SocketAddr, path::Path};
use url::Url;
mod database;
pub use database::{Database, DatabaseType};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub server: Server,
    pub database: Database,
    #[serde(default)]
    pub instance: Instance,
    #[serde(default)]
    pub site: Site,
    #[serde(default)]
    pub groups: Groups,
    #[serde(default)]
    pub delivery: Delivery,
    #[serde(default)]
    pub federation: Federation,
    #[serde(default)]
    pub notices: Notices,
    #[serde(default)]
    pub profiles: Profiles,
    #[serde(default)]
    pub network: Network,
    #[serde(default)]
    pub logging: Logging,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Server {
    #[serde(default = "listen")]
    pub listen: SocketAddr,
    pub origin: String,
    #[serde(default = "default_name")]
    pub name: String,
    #[serde(default = "default_description")]
    pub description: String,
    #[serde(default = "default_locale")]
    pub default_locale: String,
}
fn default_name() -> String {
    "Piyowa".into()
}
fn default_description() -> String {
    "ActivityPub groups".into()
}
fn default_locale() -> String {
    "en".into()
}
fn listen() -> SocketAddr {
    ([0, 0, 0, 0], 8080).into()
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Instance {
    pub data_path: std::path::PathBuf,
    pub database_connections: u32,
    pub timezone: chrono_tz::Tz,
}
impl Default for Instance {
    fn default() -> Self {
        Self {
            data_path: "/data".into(),
            database_connections: 16,
            timezone: chrono_tz::UTC,
        }
    }
}

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Maintainer {
    pub name: String,
    pub email: String,
}
#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Site {
    pub maintainer: Maintainer,
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Groups {
    pub open_registration: bool,
    pub create_limit_per_hour: u32,
    pub system_name: String,
    pub reserved_names: Vec<String>,
    pub rules: Vec<Rule>,
}
impl Default for Groups {
    fn default() -> Self {
        Self {
            open_registration: true,
            create_limit_per_hour: 10,
            system_name: "system".into(),
            reserved_names: vec![],
            rules: vec![],
        }
    }
}
#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RuleType {
    User,
    Club,
    Site,
    Dupl,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub group: String,
    #[serde(rename = "type")]
    pub rule_type: RuleType,
    pub window_hours: u32,
    pub limit: u32,
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Concurrency {
    pub follow: usize,
    pub notice: usize,
    pub announce: usize,
    pub relay: usize,
}
impl Default for Concurrency {
    fn default() -> Self {
        Self {
            follow: 2,
            notice: 2,
            announce: 2,
            relay: 2,
        }
    }
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Delivery {
    pub concurrency: Concurrency,
    pub probe: usize,
    pub inbox_concurrency: usize,
    pub proof_concurrency: usize,
}
impl Default for Delivery {
    fn default() -> Self {
        Self {
            concurrency: Concurrency::default(),
            probe: 1,
            inbox_concurrency: 16,
            proof_concurrency: 2,
        }
    }
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Federation {
    pub verify_inbox: bool,
    pub relay_limit_bytes: usize,
}
impl Default for Federation {
    fn default() -> Self {
        Self {
            verify_inbox: true,
            relay_limit_bytes: 512 * 1024,
        }
    }
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Notices {
    pub enabled: bool,
    pub limit_per_user_24h: u32,
    pub retention_days: u32,
}
impl Default for Notices {
    fn default() -> Self {
        Self {
            enabled: true,
            limit_per_user_24h: 20,
            retention_days: 30,
        }
    }
}
#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Profiles {
    pub nickname: String,
    pub summary: String,
    pub avatar: String,
    pub banner: String,
    pub substitutions: BTreeMap<String, String>,
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Network {
    pub doh: Vec<Resolver>,
    pub connect_timeout_seconds: u32,
    pub timeout_seconds: u32,
    pub proxy: Option<Proxy>,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resolver {
    pub url: String,
    #[serde(default)]
    pub addresses: Vec<std::net::IpAddr>,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proxy {
    pub url: String,
    pub scope: ProxyScope,
    pub mode: ProxyMode,
}
#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum ProxyScope {
    All,
    Federation,
    Doh,
}
#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum ProxyMode {
    ProxyOnly,
    ProxyFirst,
    DirectFirst,
}
impl Default for Network {
    fn default() -> Self {
        Self {
            doh: vec![Resolver {
                url: "https://dns.google/resolve".into(),
                addresses: vec![[8, 8, 8, 8].into(), [8, 8, 4, 4].into()],
            }],
            connect_timeout_seconds: 3,
            timeout_seconds: 15,
            proxy: None,
        }
    }
}
impl Network {
    pub fn timeout_budget(&self, endpoints: usize) -> i64 {
        (4 * i64::from(self.timeout_seconds)).saturating_mul(endpoints as i64)
    }
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Logging {
    pub level: String,
    pub retention_days: u32,
    pub output: LogOutput,
}
#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogOutput {
    Stderr,
    Stdout,
    File,
}
impl Default for Logging {
    fn default() -> Self {
        Self {
            level: "info".into(),
            retention_days: 30,
            output: LogOutput::Stderr,
        }
    }
}

pub fn valid_group(name: &str) -> bool {
    let bytes = name.as_bytes();
    (2..=30).contains(&bytes.len())
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || *c == b'_')
}
impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        let mut c: Self = toml::from_str(&text).map_err(|e: toml::de::Error| {
            let line = e.span().map_or(1, |s| {
                text[..s.start].bytes().filter(|&b| b == b'\n').count() + 1
            });
            anyhow::anyhow!("invalid TOML configuration at line {line}")
        })?;
        let base = Url::parse(&c.server.origin)?;
        ensure!(
            base.scheme() == "https"
                && base.has_host()
                && base.username().is_empty()
                && base.password().is_none()
                && base.path() == "/"
                && base.query().is_none()
                && base.fragment().is_none(),
            "server.origin must be an HTTPS origin"
        );
        let origin = c.server.origin.trim_end_matches('/');
        let authority = origin.strip_prefix("https://").filter(|a| {
            !a.is_empty()
                && !a.contains(['/', '\\', '@', '?', '#'])
                && !a.chars().any(char::is_whitespace)
        });
        ensure!(
            authority.is_some(),
            "server.origin must contain a plain HTTPS authority"
        );
        c.server.origin = origin.to_owned();
        ensure!(
            crate::i18n::lookup(&c.server.default_locale).is_some(),
            "unsupported server.default_locale"
        );
        ensure!(
            valid_group(&c.groups.system_name),
            "invalid groups.system_name"
        );
        ensure!(
            c.groups.reserved_names.iter().all(|n| valid_group(n)),
            "invalid groups.reserved_names"
        );
        for rule in &c.groups.rules {
            ensure!(
                valid_group(&rule.group) && rule.window_hours > 0 && rule.limit > 0,
                "invalid groups.rules"
            );
        }
        let q = &c.delivery.concurrency;
        ensure!(
            [
                q.follow,
                q.notice,
                q.announce,
                q.relay,
                c.delivery.inbox_concurrency,
                c.delivery.proof_concurrency
            ]
            .into_iter()
            .all(|n| (1..=256).contains(&n))
                && c.delivery.probe <= 64,
            "invalid delivery concurrency"
        );
        ensure!(
            c.network.timeout_seconds > 0
                && c.network.connect_timeout_seconds > 0
                && !c.network.doh.is_empty(),
            "invalid network timeouts or resolvers"
        );
        for resolver in &c.network.doh {
            let u = Url::parse(&resolver.url)?;
            ensure!(
                u.scheme() == "https"
                    && u.has_host()
                    && u.username().is_empty()
                    && u.password().is_none(),
                "network.doh requires HTTPS"
            );
        }
        if let Some(proxy) = &c.network.proxy {
            let u = Url::parse(&proxy.url)?;
            ensure!(
                matches!(u.scheme(), "http" | "https" | "socks5" | "socks5h") && u.has_host(),
                "invalid network.proxy"
            );
        }
        ensure!(
            !c.instance.data_path.as_os_str().is_empty(),
            "instance.data_path must not be empty"
        );
        tracing_subscriber::EnvFilter::try_new(&c.logging.level)
            .context("invalid logging.level")?;
        ensure!(
            (1..=256).contains(&c.instance.database_connections),
            "instance.database_connections must be between 1 and 256"
        );
        c.database.resolve(
            path.parent().unwrap_or(Path::new(".")),
            &c.instance.data_path,
        )?;
        Ok(c)
    }
    pub fn group_uri(&self, name: &str) -> String {
        group_uri(&self.server.origin, name)
    }
    pub fn authority(&self) -> &str {
        self.server.origin.trim_start_matches("https://")
    }
}
pub(crate) fn group_uri(origin: &str, name: &str) -> String {
    format!("{origin}/club/{name}")
}
