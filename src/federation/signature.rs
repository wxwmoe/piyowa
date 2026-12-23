use crate::model::groups::Group;
use anyhow::{Context, Result, bail, ensure};
use axum::http::HeaderMap;
use base64::{Engine, engine::general_purpose::STANDARD};
use openssl::{
    hash::MessageDigest,
    pkey::{Id, PKey},
    sign::{Signer, Verifier},
};
use sha2::{Digest, Sha256, Sha512};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{SystemTime, UNIX_EPOCH},
};
use url::Url;

pub struct Signature {
    pub key: String,
    algorithm: MessageDigest,
    lines: String,
    bytes: Vec<u8>,
}
fn fields(header: &str) -> Result<BTreeMap<String, String>> {
    ensure!(header.len() <= 16384, "signature too long");
    let mut map = BTreeMap::new();
    let mut rest = header.trim();
    while !rest.is_empty() {
        let (field, tail) = rest.split_once('=').context("missing signature field")?;
        let key = field.trim().to_ascii_lowercase();
        ensure!(
            !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "invalid signature field"
        );
        let tail = tail.trim_start();
        let (value, tail) = if let Some(s) = tail.strip_prefix('"') {
            let end = s.find('"').context("unterminated signature field")?;
            (&s[..end], s[end + 1..].trim_start())
        } else {
            let end = tail.find(',').unwrap_or(tail.len());
            (tail[..end].trim(), &tail[end..])
        };
        ensure!(
            map.insert(key, value.to_owned()).is_none(),
            "duplicate signature field"
        );
        if tail.is_empty() {
            break;
        }
        rest = tail
            .strip_prefix(',')
            .context("invalid signature separator")?
            .trim_start();
        ensure!(!rest.is_empty(), "trailing signature separator");
    }
    Ok(map)
}
fn header<'a>(headers: &'a HeaderMap, name: &str) -> Result<&'a str> {
    let mut values = headers.get_all(name).iter();
    let first = values
        .next()
        .context("missing signed header")?
        .to_str()?
        .trim();
    ensure!(values.next().is_none(), "ambiguous signed header");
    Ok(first)
}
impl Signature {
    pub fn parse(headers: &HeaderMap, path: &str, body: &[u8]) -> Result<Self> {
        let fields = fields(header(headers, "signature")?)?;
        let get = |key: &str| {
            fields
                .get(key)
                .filter(|s| !s.is_empty())
                .map(String::as_str)
                .context("missing signature parameter")
        };
        let key = get("keyid")?.to_owned();
        let algorithm = match fields
            .get("algorithm")
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            None | Some("hs2019" | "rsa-sha256") => MessageDigest::sha256(),
            Some("rsa-sha512") => MessageDigest::sha512(),
            _ => bail!("unsupported signature algorithm"),
        };
        let bytes = STANDARD.decode(get("signature")?)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let mut signed = BTreeSet::new();
        let mut lines = Vec::new();
        let (mut created, mut expires) = (None, None);
        for name in get("headers")?.to_ascii_lowercase().split_whitespace() {
            ensure!(signed.insert(name.to_owned()), "duplicate signed header");
            let value = match name {
                "(request-target)" => format!("post {path}"),
                "(created)" | "(expires)" => {
                    let value = get(&name[1..name.len() - 1])?;
                    ensure!(
                        value.len() <= 10 && value.bytes().all(|b| b.is_ascii_digit()),
                        "invalid signature time"
                    );
                    let sec = value.parse::<u64>()?;
                    if name == "(created)" {
                        ensure!(now.abs_diff(sec) <= 300, "invalid signature creation time");
                        created = Some(sec);
                    } else {
                        ensure!(sec >= now, "expired signature");
                        expires = Some(sec);
                    }
                    value.to_owned()
                }
                "date" => {
                    let date = header(headers, name)?;
                    let sec = httpdate::parse_http_date(date)?
                        .duration_since(UNIX_EPOCH)?
                        .as_secs();
                    ensure!(now.abs_diff(sec) <= 300, "expired date");
                    date.to_owned()
                }
                _ => header(headers, name)?.to_owned(),
            };
            lines.push(format!("{name}: {value}"));
        }
        if let (Some(created), Some(expires)) = (created, expires) {
            ensure!(created <= expires, "signature expiry precedes creation");
        }
        ensure!(
            signed.contains("(request-target)")
                && signed.contains("digest")
                && (signed.contains("date") || signed.contains("(created)")),
            "incomplete signed request"
        );
        let mut known = false;
        for entry in header(headers, "digest")?.split(',') {
            let (name, value) = entry.trim().split_once('=').context("invalid digest")?;
            let expected = match name.to_ascii_lowercase().as_str() {
                "sha-256" => Sha256::digest(body).to_vec(),
                "sha-512" => Sha512::digest(body).to_vec(),
                _ => continue,
            };
            ensure!(expected == STANDARD.decode(value)?, "digest mismatch");
            known = true;
        }
        ensure!(known, "unsupported digest");
        Ok(Self {
            key,
            algorithm,
            lines: lines.join("\n"),
            bytes,
        })
    }
    pub fn verify(&self, pem: &str) -> Result<()> {
        let key = PKey::public_key_from_pem(pem.as_bytes())?;
        ensure!(key.id() == Id::RSA, "expected RSA signing key");
        let mut check = Verifier::new(self.algorithm, &key)?;
        check.update(self.lines.as_bytes())?;
        ensure!(check.verify(&self.bytes)?, "signature mismatch");
        Ok(())
    }
}
pub fn sign(
    method: &str,
    url: &Url,
    group: &Group,
    actor: &str,
    body: Option<&[u8]>,
) -> Result<HeaderMap> {
    let host = &url[url::Position::BeforeHost..url::Position::AfterPort];
    let path = &url[url::Position::BeforePath..url::Position::AfterQuery];
    let date = httpdate::fmt_http_date(SystemTime::now());
    let mut names = "(request-target) host date".to_owned();
    let mut lines = format!("(request-target): {method} {path}\nhost: {host}\ndate: {date}");
    let mut headers = HeaderMap::new();
    headers.insert("host", host.parse()?);
    headers.insert("date", date.parse()?);
    if let Some(body) = body {
        let digest = format!("SHA-256={}", STANDARD.encode(Sha256::digest(body)));
        names.push_str(" digest");
        lines.push_str(&format!("\ndigest: {digest}"));
        headers.insert("digest", digest.parse()?);
    }
    let key = PKey::private_key_from_pem(group.private_key.as_bytes())?;
    let mut sign = Signer::new(MessageDigest::sha256(), &key)?;
    sign.update(lines.as_bytes())?;
    let sig = STANDARD.encode(sign.sign_to_vec()?);
    headers.insert("signature",format!("keyId=\"{actor}#main-key\",algorithm=\"rsa-sha256\",headers=\"{names}\",signature=\"{sig}\"").parse()?);
    Ok(headers)
}
