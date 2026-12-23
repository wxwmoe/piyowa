use super::client::{Client, Traffic};
use crate::{
    config::{Config, Network, Resolver},
    model::{Db, admin::normalize_host, execute, now, number, one, string},
};
use anyhow::{Context, Result, bail, ensure};
use axum::http::{HeaderMap, HeaderValue};
use serde_json::{Value, json};
use std::{collections::BTreeSet, net::IpAddr};

#[derive(Clone)]
pub(super) struct Dns {
    db: Db,
    settings: Network,
    http: Client,
}
impl Dns {
    pub fn new(db: &Db, settings: &Network, http: Client) -> Self {
        Self {
            db: db.clone(),
            settings: settings.clone(),
            http,
        }
    }
    pub async fn lookup(&self, host: &str, force: bool) -> Result<Vec<IpAddr>> {
        let host = normalize_host(host)?;
        if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
            return Ok(vec![ip]);
        }
        let b = self.db.backend;
        let t = now();
        let mut tx = self.db.write().await?;
        execute(
            b,
            &mut tx,
            &b.insert_ignore(
                "piyowa_dns",
                "host,ips,checked_at,lock_until",
                "?,'',0,0",
                "host",
            ),
            &[(&host).into()],
        )
        .await?;
        let r = one(
            b,
            &mut tx,
            &format!(
                "select ips,checked_at,lock_until from piyowa_dns where host=?{}",
                b.for_update()
            ),
            &[(&host).into()],
        )
        .await?
        .context("missing DNS entry")?;
        let old = string(&r, "ips")?
            .split(',')
            .filter_map(|s| s.parse::<IpAddr>().ok())
            .collect::<Vec<_>>();
        let age = t.saturating_sub(number(&r, "checked_at")?);
        if !force && age < if old.is_empty() { 60 } else { 300 } {
            tx.commit().await?;
            return Ok(old);
        }
        if number(&r, "lock_until")? > t {
            tx.commit().await?;
            if !old.is_empty() && age <= 3600 {
                return Ok(old);
            }
            bail!("DNS refresh in progress")
        }
        let token = uuid::Uuid::new_v4().to_string();
        let lease = t
            .saturating_add(self.settings.timeout_budget(self.settings.doh.len()))
            .saturating_add(5);
        execute(
            b,
            &mut tx,
            "update piyowa_dns set lock_until=?,token=? where host=?",
            &[lease.into(), (&token).into(), (&host).into()],
        )
        .await?;
        tx.commit().await?;
        let answer = self.query(&host).await;
        let mut tx = self.db.write().await?;
        let stored = match &answer {
            Ok(ips) => {
                let s = ips
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                execute(b,&mut tx,"update piyowa_dns set ips=?,checked_at=?,lock_until=0,token=null where host=? and token=?",&[(&s).into(),now().into(),(&host).into(),(&token).into()]).await?
            }
            Err(_) => {
                execute(
                    b,
                    &mut tx,
                    "update piyowa_dns set lock_until=0,token=null where host=? and token=?",
                    &[(&host).into(), (&token).into()],
                )
                .await?
            }
        };
        tx.commit().await?;
        ensure!(stored == 1, "DNS refresh lease changed");
        if answer.is_err() && !old.is_empty() && age <= 3600 {
            return Ok(old);
        }
        answer
    }
    async fn query(&self, host: &str) -> Result<Vec<IpAddr>> {
        for resolver in &self.settings.doh {
            let (a, aaaa) = tokio::join!(
                self.rr(resolver, host, "A", 1),
                self.rr(resolver, host, "AAAA", 28)
            );
            match (a, aaaa) {
                (Ok(mut v), Ok(w)) => {
                    v.extend(w);
                    v.sort();
                    v.dedup();
                    return Ok(v);
                }
                (Ok(v), Err(_)) | (Err(_), Ok(v)) if !v.is_empty() => return Ok(v),
                _ => continue,
            }
        }
        bail!("DNS resolvers temporarily unavailable")
    }
    async fn rr(&self, r: &Resolver, host: &str, query: &str, rr: u64) -> Result<Vec<IpAddr>> {
        let mut url = url::Url::parse(&r.url)?;
        url.query_pairs_mut()
            .append_pair("name", host)
            .append_pair("type", query);
        let mut headers = HeaderMap::new();
        headers.insert("accept", HeaderValue::from_static("application/dns-json"));
        let response = self
            .http
            .request(
                Traffic::Dns,
                &url,
                r.addresses.clone(),
                headers,
                None,
                65536,
            )
            .await?;
        ensure!(
            response.status == axum::http::StatusCode::OK && !response.partial,
            "incomplete DNS response"
        );
        let d: Value = serde_json::from_slice(&response.body)?;
        ensure!(
            matches!(d["Status"].as_u64(), Some(0 | 3)) && d["TC"] != true,
            "temporary DNS error"
        );
        let mut ips = BTreeSet::new();
        let mut names = BTreeSet::from([host.trim_end_matches('.').to_ascii_lowercase()]);
        if let Some(records) = d.get("Answer") {
            let records = records.as_array().context("invalid DNS records")?;
            ensure!(records.len() <= 256, "too many DNS records");
            for _ in 0..8 {
                let previous = names.len();
                for r in records {
                    if r["type"] == 5
                        && names.contains(
                            &r["name"]
                                .as_str()
                                .unwrap_or("")
                                .trim_end_matches('.')
                                .to_ascii_lowercase(),
                        )
                        && let Some(alias) = r["data"].as_str()
                    {
                        names.insert(alias.trim_end_matches('.').to_ascii_lowercase());
                    }
                }
                if names.len() == previous {
                    break;
                }
            }
            for row in records {
                if row["type"].as_u64() != Some(rr)
                    || !names.contains(
                        &row["name"]
                            .as_str()
                            .unwrap_or("")
                            .trim_end_matches('.')
                            .to_ascii_lowercase(),
                    )
                {
                    continue;
                }
                let ip = row["data"]
                    .as_str()
                    .context("invalid DNS entry")?
                    .parse::<IpAddr>()?;
                ensure!(
                    ip.is_ipv4() == (rr == 1) && d["Status"] == 0,
                    "inconsistent DNS answer"
                );
                if ips.len() < 8 {
                    ips.insert(ip);
                }
            }
        }
        Ok(ips.into_iter().collect())
    }
}
pub async fn refresh_dns(db: &Db, cfg: &Config, host: &str) -> Result<Value> {
    let dns = Dns::new(db, &cfg.network, Client::new(&cfg.network));
    let ips = dns.lookup(host, true).await?;
    Ok(json!({"host":normalize_host(host)?,"addresses":ips}))
}
