use crate::config::{Network, ProxyMode, ProxyScope};
use anyhow::{Context, Result, ensure};
use axum::http::{HeaderMap, StatusCode};
use curl::easy::{Easy, List};
use std::{cell::RefCell, net::IpAddr, sync::Arc, time::Duration};
use url::Url;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Traffic {
    Federation,
    Dns,
}
pub(super) struct Response {
    pub status: StatusCode,
    pub location: Option<String>,
    pub partial: bool,
    pub body: Vec<u8>,
}
#[derive(Debug)]
pub(super) struct Failure {
    pub local: bool,
    pub unsent: bool,
    pub code: u32,
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "transport error {}", self.code)
    }
}
impl std::error::Error for Failure {}
thread_local! {static EASY:RefCell<(Easy,String)>=RefCell::new((Easy::new(),String::new()));}
#[derive(Clone)]
pub(super) struct Client {
    cfg: Arc<Network>,
}
pub(super) struct Request {
    url: Url,
    ips: Vec<IpAddr>,
    headers: HeaderMap,
    body: Option<Vec<u8>>,
    limit: usize,
}
impl Request {
    pub(super) fn new(
        url: &Url,
        ips: Vec<IpAddr>,
        headers: HeaderMap,
        body: Option<Vec<u8>>,
        limit: usize,
    ) -> Self {
        Self {
            url: url.clone(),
            ips,
            headers,
            body,
            limit,
        }
    }
}
impl Client {
    pub fn new(cfg: &Network) -> Self {
        Self {
            cfg: Arc::new(cfg.clone()),
        }
    }
    pub async fn request(
        &self,
        traffic: Traffic,
        url: &Url,
        ips: Vec<IpAddr>,
        headers: HeaderMap,
        body: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<Response> {
        self.send(traffic, Request::new(url, ips, headers, body, limit), None)
            .await
    }
    pub async fn send(
        &self,
        traffic: Traffic,
        request: Request,
        lease: Option<&super::worker::Lease>,
    ) -> Result<Response> {
        let proxy = self.cfg.proxy.as_ref().filter(|p| {
            matches!(
                (p.scope, traffic),
                (ProxyScope::All, _)
                    | (ProxyScope::Doh, Traffic::Dns)
                    | (ProxyScope::Federation, Traffic::Federation)
            )
        });
        let read = request.body.is_none();
        let request = Arc::new(request);
        let routes: Vec<Option<&str>> = match proxy {
            None => vec![None],
            Some(p) => match p.mode {
                ProxyMode::ProxyOnly => vec![Some(&p.url)],
                ProxyMode::ProxyFirst => vec![Some(&p.url), None],
                ProxyMode::DirectFirst => vec![None, Some(&p.url)],
            },
        };
        let mut prior = None;
        for (index, proxy) in routes.iter().enumerate() {
            if let Some(lease) = lease {
                lease.check().await?;
            }
            let cfg = self.cfg.clone();
            let req = request.clone();
            let proxy = proxy.map(str::to_owned);
            let result = tokio::task::spawn_blocking(move || {
                transfer(
                    &cfg,
                    &req.url,
                    &req.ips,
                    &req.headers,
                    req.body.as_deref(),
                    proxy.as_deref(),
                    req.limit,
                )
            })
            .await?;
            if index + 1 == routes.len() {
                if matches!(&result,Ok(r) if r.status==StatusCode::FORBIDDEN)
                    && let Some(first) = prior
                {
                    return first;
                }
                return result;
            }
            let retry = match &result {
                Ok(r) => {
                    r.status == StatusCode::FORBIDDEN
                        || (read
                            && r.status.is_server_error()
                            && r.status != StatusCode::NOT_IMPLEMENTED)
                }
                Err(e) => e
                    .downcast_ref::<Failure>()
                    .is_some_and(|f| read || f.unsent),
            };
            if !retry {
                return result;
            }
            prior = Some(result);
        }
        anyhow::bail!("missing transport route")
    }
}
fn transfer(
    cfg: &Network,
    url: &Url,
    ips: &[IpAddr],
    headers: &HeaderMap,
    body: Option<&[u8]>,
    proxy: Option<&str>,
    limit: usize,
) -> Result<Response> {
    EASY.with_borrow_mut(|(h, previous)| {
        let host = url.host_str().context("missing host")?;
        let port = url.port_or_known_default().context("missing port")?;
        let addresses: Vec<_> = ips
            .iter()
            .map(|i| match i {
                IpAddr::V4(v) => v.to_string(),
                IpAddr::V6(v) => format!("[{v}]"),
            })
            .collect();
        let route = format!("{}:{host}:{port}:{addresses:?}:{proxy:?}", url.scheme());
        if *previous != route {
            *h = Easy::new();
            *previous = route;
        } else {
            h.reset();
        }
        h.url(url.as_str())?;
        h.path_as_is(true)?;
        h.follow_location(false)?;
        h.signal(false)?;
        h.connect_timeout(Duration::from_secs(cfg.connect_timeout_seconds.into()))?;
        h.timeout(Duration::from_secs(cfg.timeout_seconds.into()))?;
        h.useragent(concat!("Piyowa/", env!("CARGO_PKG_VERSION")))?;
        h.proxy(proxy.unwrap_or(""))?;
        if proxy.is_some() {
            h.noproxy("")?;
            h.http_proxy_tunnel(true)?;
            if let Some(ip) = addresses.first() {
                let mut list = List::new();
                list.append(&format!("::{ip}:"))?;
                h.connect_to(list)?;
            }
        } else if !addresses.is_empty()
            && url
                .host()
                .is_some_and(|v| matches!(v, url::Host::Domain(_)))
        {
            let mut pins = List::new();
            pins.append(&format!("{host}:{port}:{}", addresses.join(",")))?;
            h.resolve(pins)?;
        }
        let mut list = List::new();
        for (name, v) in headers {
            list.append(&format!("{}: {}", name.as_str(), v.to_str()?))?;
        }
        h.http_headers(list)?;
        if let Some(bytes) = body {
            h.post(true)?;
            h.post_fields_copy(bytes)?;
        }
        let mut response = Vec::new();
        let mut location = None;
        let mut partial = false;
        let mut headers_complete = false;
        let mut header_size = 0;
        let mut received = 0;
        let result = {
            let mut tx = h.transfer();
            tx.write_function(|chunk| {
                received += chunk.len();
                if received > limit {
                    return Ok(0);
                }
                if body.is_none() {
                    response.extend_from_slice(chunk);
                }
                Ok(chunk.len())
            })?;
            tx.header_function(|line| {
                header_size += line.len();
                if header_size > 65536 {
                    return false;
                }
                if line.starts_with(b"HTTP/") {
                    headers_complete = false;
                    location = None;
                    partial = false;
                } else if line == b"\r\n" || line == b"\n" {
                    headers_complete = true;
                } else if let Ok(text) = std::str::from_utf8(line)
                    && let Some((k, v)) = text.split_once(':')
                {
                    if k.eq_ignore_ascii_case("location") {
                        location = Some(v.trim().to_owned());
                    }
                    if k.eq_ignore_ascii_case("content-range") {
                        partial = true;
                    }
                }
                true
            })?;
            tx.perform()
        };
        let code = h.response_code()?;
        let tunnel = h.http_connectcode()?;
        let sent = h.upload_size().unwrap_or(0.) > 0.;
        let complete = headers_complete && code >= 200;
        let receipt = body.is_some() && complete;
        if let Err(e) = result
            && !receipt
        {
            let local = proxy.is_some()
                && (e.is_couldnt_resolve_proxy()
                    || (e.is_couldnt_connect() && tunnel == 0)
                    || tunnel == 407);
            let unsent = !sent
                && (e.is_couldnt_connect()
                    || e.is_couldnt_resolve_proxy()
                    || e.is_couldnt_resolve_host()
                    || e.is_ssl_connect_error()
                    || e.is_peer_failed_verification()
                    || (e.is_operation_timedout() && h.request_size().unwrap_or(1) == 0));
            h.reset();
            return Err(Failure {
                local,
                unsent,
                code: e.code(),
            }
            .into());
        }
        h.reset();
        ensure!(complete, "incomplete HTTP response headers");
        ensure!(
            receipt || (received <= limit && header_size <= 65536),
            "HTTP response exceeds limit"
        );
        Ok(Response {
            status: StatusCode::from_u16(code.try_into()?)?,
            body: response,
            location,
            partial,
        })
    })
}
