use super::transport::destination;
use crate::{
    activitypub::{
        AS,
        linked_data::{self, IDENTITY, Input, Interpretation, SECURITY},
    },
    http::App,
    model::actors::Actor,
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use openssl::{
    hash::MessageDigest,
    pkey::{Id, PKey},
    sign::Verifier,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};
pub(super) type Cache = HashMap<String, (Instant, String)>;
pub(super) async fn read(app: &App, doc: &Value, proof: bool) -> Result<Interpretation> {
    let _permit = app
        .gateway
        .proofs
        .try_acquire()
        .context(super::Temporary("JSON-LD processor is busy"))?;
    let mut pending = Vec::new();
    linked_data::context_urls(doc, &mut pending);
    let mut queue: VecDeque<_> = pending
        .into_iter()
        .map(|uri| (uri, None::<url::Url>))
        .collect();
    let mut seen = HashSet::new();
    let mut contexts = HashMap::new();
    let mut total = 0;
    while let Some((input, base)) = queue.pop_front() {
        if matches!(input.as_str(), AS | SECURITY | IDENTITY) {
            continue;
        }
        let uri = match base {
            Some(b) => b.join(&input)?,
            None => url::Url::parse(&input)?,
        };
        if !seen.insert(uri.to_string()) {
            continue;
        }
        ensure!(
            seen.len() <= 8 && uri.scheme() == "https",
            "remote context limit or scheme"
        );
        destination(uri.as_str())?;
        let cached = app
            .gateway
            .contexts
            .lock()
            .await
            .get(uri.as_str())
            .filter(|(t, _)| t.elapsed() < Duration::from_secs(3600))
            .map(|(_, v)| v.clone());
        let body = if let Some(v) = cached {
            v
        } else {
            let system = app
                .db
                .group(&app.cfg, &app.cfg.groups.system_name, true)
                .await?
                .context("missing system signer")?;
            let v = app
                .gateway
                .net
                .get(
                    uri.as_str(),
                    &system,
                    &app.cfg,
                    "application/ld+json, application/json",
                    false,
                )
                .await?;
            let text = serde_json::to_string(&v)?;
            ensure!(
                text.len() <= 64 * 1024 && v.get("@context").is_some(),
                "invalid remote context"
            );
            let mut cache = app.gateway.contexts.lock().await;
            if cache.len() >= 32
                && let Some(old) = cache
                    .iter()
                    .min_by_key(|(_, v)| v.0)
                    .map(|(k, _)| k.clone())
            {
                cache.remove(&old);
            }
            cache.insert(uri.to_string(), (Instant::now(), text.clone()));
            text
        };
        total += body.len();
        ensure!(total <= 256 * 1024, "remote context bytes exceed limit");
        let parsed: Value = serde_json::from_str(&body)?;
        let mut more = Vec::new();
        linked_data::context_urls(&parsed, &mut more);
        queue.extend(more.into_iter().map(|s| (s, Some(uri.clone()))));
        contexts.insert(uri.to_string(), body);
    }
    linked_data::process(Input {
        document: doc.clone(),
        contexts,
        proof,
    })
    .await
}
pub(super) fn valid(signature: &Value, hashes: &str, actor: &Actor) -> bool {
    fn verify(s: &Value, hashes: &str, a: &Actor) -> Result<()> {
        ensure!(s["type"] == "RsaSignature2017", "unsupported proof");
        let creator = s["creator"].as_str().context("missing proof creator")?;
        ensure!(
            a.key_id.as_deref().map_or_else(
                || creator == format!("{}#main-key", a.uri)
                    || creator == format!("{}/main-key", a.uri),
                |id| id == creator
            ),
            "unbound proof creator"
        );
        if let Some(expires) = s.get("expires") {
            ensure!(
                chrono::DateTime::parse_from_rfc3339(expires.as_str().context("invalid expiry")?)?
                    .timestamp()
                    > crate::model::now(),
                "expired proof"
            );
        }
        let key = PKey::public_key_from_pem(a.public_key.as_bytes())?;
        ensure!(key.id() == Id::RSA, "expected RSA key");
        let sig = STANDARD.decode(
            s["signatureValue"]
                .as_str()
                .context("missing proof value")?,
        )?;
        let mut check = Verifier::new(MessageDigest::sha256(), &key)?;
        check.update(hashes.as_bytes())?;
        ensure!(check.verify(&sig)?, "invalid proof");
        Ok(())
    }
    verify(signature, hashes, actor).is_ok()
}
