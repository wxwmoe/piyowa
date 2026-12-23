use super::{
    client::{Client, Traffic},
    dns::Dns,
    signature::sign,
};
use crate::{
    config::Config,
    model::{Db, groups::Group},
};
use anyhow::{Context, Result, bail, ensure};
use axum::http::{HeaderValue, StatusCode};
use std::net::IpAddr;
use url::{Host, Url};
#[derive(Clone, Copy, Debug)]
pub(super) enum AddressError {
    Unresolved,
    Blocked,
}
impl std::fmt::Display for AddressError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Unresolved => "destination does not resolve",
            Self::Blocked => "destination is unavailable",
        })
    }
}
impl std::error::Error for AddressError {}
#[derive(Debug)]
pub(super) struct LookupStatus(StatusCode);
impl LookupStatus {
    pub(super) fn hides_actor(&self) -> bool {
        matches!(self.0.as_u16(), 403 | 404 | 410)
    }
}
impl std::fmt::Display for LookupStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "federation fetch returned {}", self.0)
    }
}
impl std::error::Error for LookupStatus {}
fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v) => {
            let [a, b, c, _] = v.octets();
            !matches!(
                (a, b, c),
                (0 | 10 | 127 | 224..=255, _, _)
                    | (100, 64..=127, _)
                    | (169, 254, _)
                    | (172, 16..=31, _)
                    | (192, 168, _)
                    | (192, 0, 0 | 2)
                    | (192, 88, 99)
                    | (198, 18 | 19, _)
                    | (198, 51, 100)
                    | (203, 0, 113)
            )
        }
        IpAddr::V6(v) => {
            let s = v.segments();
            (s[0] & 0xe000) == 0x2000
                && !matches!(s[0], 0x2002 | 0x3fff)
                && !(s[0] == 0x2001 && (s[1] <= 0x01ff || s[1] == 0xdb8))
        }
    }
}
pub(super) fn identifier(input: &str, actor: bool) -> Result<Url> {
    ensure!(
        input.len() <= 1020
            && input.chars().count() <= 255
            && !input.chars().any(|ch| ch.is_control()
                || ch.is_whitespace()
                || matches!(ch, '<' | '>' | '"' | '{' | '}' | '|' | '\\' | '^' | '`')),
        "invalid identity"
    );
    ensure!(
        !actor || (input.is_ascii() && !input.contains('#')),
        "invalid actor identity"
    );
    for (i, byte) in input.bytes().enumerate() {
        if byte == b'%' {
            ensure!(
                input
                    .as_bytes()
                    .get(i + 1..i + 3)
                    .is_some_and(|s| s.iter().all(u8::is_ascii_hexdigit)),
                "invalid URI escape"
            );
        }
    }
    destination(input)
}
pub fn destination(input: &str) -> Result<Url> {
    let u = Url::parse(input)?;
    ensure!(
        matches!(u.scheme(), "http" | "https")
            && u.has_host()
            && u.username().is_empty()
            && u.password().is_none(),
        "invalid federation URL"
    );
    match u.host().context("missing host")? {
        Host::Ipv4(v) => ensure!(public(v.into()), "destination is unavailable"),
        Host::Ipv6(v) => ensure!(public(v.into()), "destination is unavailable"),
        Host::Domain(v) => ensure!(
            v.trim_end_matches('.').contains('.')
                && !v.trim_end_matches('.').ends_with(".localhost"),
            "destination is unavailable"
        ),
    };
    Ok(u)
}
pub struct Transport {
    client: Client,
    dns: Dns,
}
impl Transport {
    pub fn new(cfg: &Config, db: &Db) -> Result<Self> {
        let client = Client::new(&cfg.network);
        let dns = Dns::new(db, &cfg.network, client.clone());
        Ok(Self { client, dns })
    }
    async fn addresses(&self, url: &Url) -> Result<Vec<IpAddr>> {
        let ips = self
            .dns
            .lookup(url.host_str().context("missing host")?, false)
            .await
            .context(super::Temporary("DNS lookup temporarily unavailable"))?;
        if ips.is_empty() {
            return Err(AddressError::Unresolved.into());
        }
        if !ips.iter().all(|ip| public(*ip)) {
            return Err(AddressError::Blocked.into());
        }
        Ok(ips)
    }
    pub async fn get(
        &self,
        url: &str,
        signer: &Group,
        cfg: &Config,
        accept: &str,
        revalidate: bool,
    ) -> Result<serde_json::Value> {
        let mut u = destination(url)?;
        u.set_fragment(None);
        for _ in 0..=3 {
            let mut h = sign("get", &u, signer, &cfg.group_uri(&signer.name), None)?;
            h.insert("accept", HeaderValue::from_str(accept)?);
            if revalidate {
                h.insert("cache-control", HeaderValue::from_static("no-cache"));
            }
            let res = self
                .client
                .request(
                    Traffic::Federation,
                    &u,
                    self.addresses(&u).await?,
                    h,
                    None,
                    1024 * 1024,
                )
                .await?;
            if res.status.is_redirection() {
                let next = u.join(
                    res.location
                        .as_deref()
                        .context("missing redirect location")?,
                )?;
                ensure!(
                    u.scheme() != "https" || next.scheme() == "https",
                    "insecure redirect"
                );
                u = destination(next.as_str())?;
                continue;
            }
            if matches!(res.status.as_u16(), 408 | 429 | 500 | 502..=599) {
                return Err(super::Temporary("remote lookup temporarily unavailable").into());
            }
            ensure!(res.status.is_success(), LookupStatus(res.status));
            ensure!(
                res.status != StatusCode::PARTIAL_CONTENT && !res.partial,
                "federation fetch returned {}",
                res.status
            );
            return Ok(serde_json::from_slice(&res.body)?);
        }
        bail!("too many redirects")
    }
    pub async fn post(
        &self,
        target: &str,
        group: &Group,
        cfg: &Config,
        body: &[u8],
        lease: &super::worker::Lease,
    ) -> Result<StatusCode> {
        let url = destination(target).context(AddressError::Blocked)?;
        ensure!(
            url.fragment().is_none(),
            "inbox must not contain a fragment"
        );
        let mut headers = sign("post", &url, group, &cfg.group_uri(&group.name), Some(body))
            .context(super::Temporary("local signing unavailable"))?;
        headers.insert(
            "content-type",
            HeaderValue::from_static("application/activity+json"),
        );
        Ok(self
            .client
            .send(
                Traffic::Federation,
                super::client::Request::new(
                    &url,
                    self.addresses(&url).await?,
                    headers,
                    Some(body.to_vec()),
                    65536,
                ),
                Some(lease),
            )
            .await?
            .status)
    }
}
