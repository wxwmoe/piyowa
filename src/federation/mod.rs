mod client;
mod discovery;
mod inbox;
mod notices;
pub use discovery::{confirm_users, fetch_user};
mod dns;
pub use dns::refresh_dns;
mod proof;
mod signature;
mod transport;
mod worker;
use crate::{
    activitypub::{activity_type, id, values},
    config::Config,
    http::{App, Error},
    model::actors::{Actor, ActorSnapshot, KeySource, LookupInterrupted, same_key},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json,
    body::Bytes,
    extract::{FromRequest, OriginalUri, Path, Request, State},
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use signature::Signature;
use tokio::sync::Semaphore;
use transport::{Transport, destination};
pub(crate) use worker::run_worker;

pub(crate) struct Gateway {
    net: Transport,
    space: Semaphore,
    proofs: Semaphore,
    contexts: tokio::sync::Mutex<proof::Cache>,
    key_refreshes: tokio::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>,
}
#[derive(Clone, Copy, PartialEq)]
enum AccountEvent {
    Update,
    Delete,
}
#[derive(PartialEq)]
enum AuthorLookup {
    Account(AccountEvent),
    RefreshKnown,
    FetchMissing,
}
#[derive(PartialEq)]
enum Signer {
    Author,
    Relay,
    Account(AccountEvent),
}
#[derive(Debug)]
pub(crate) struct Temporary(&'static str);
impl std::fmt::Display for Temporary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Temporary {}
#[derive(Debug)]
pub(crate) struct InvalidActivity(&'static str);
impl std::fmt::Display for InvalidActivity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for InvalidActivity {}
impl App {
    async fn actor_snapshot(&self, uri: &str, known: Option<&Actor>) -> Result<ActorSnapshot> {
        let network = &self.cfg.network;
        let lifetime = network.timeout_budget(4 * (network.doh.len() + 1)).max(120);
        self.db.actor_snapshot(uri, known, lifetime).await
    }
}
impl Gateway {
    pub fn new(cfg: &Config, db: &crate::model::Db) -> Result<Self> {
        Ok(Self {
            net: Transport::new(cfg, db)?,
            space: Semaphore::new(cfg.delivery.inbox_concurrency),
            proofs: Semaphore::new(cfg.delivery.proof_concurrency),
            contexts: Default::default(),
            key_refreshes: Default::default(),
        })
    }
    async fn actor_document(&self, app: &App, uri: &str) -> Result<Value> {
        ensure!(
            destination(uri)?.fragment().is_none(),
            "invalid actor identity"
        );
        let system = app.system().await?;
        let doc = self
            .net
            .get(uri, &system, &app.cfg, "application/activity+json", true)
            .await?;
        ensure!(id(&doc) == Some(uri), "actor identity mismatch");
        Ok(doc)
    }
    fn owned_key<'a>(
        doc: &'a Value,
        uri: &str,
        requested: Option<&str>,
        normalized: bool,
    ) -> Result<(&'a str, &'a str)> {
        const PUBLIC_KEY: &str = "https://w3id.org/security#publicKey";
        let [keys, owner, pem] = if normalized || doc.get(PUBLIC_KEY).is_some() {
            [
                PUBLIC_KEY,
                "https://w3id.org/security#owner",
                "https://w3id.org/security#publicKeyPem",
            ]
        } else {
            ["publicKey", "owner", "publicKeyPem"]
        };
        let k = values(&doc[keys])
            .find(|p| {
                id(&p[owner]) == Some(uri)
                    && p["id"]
                        .as_str()
                        .is_some_and(|s| requested.is_none_or(|r| r == s))
                    && p[pem].is_string()
            })
            .context("missing actor signing key")?;
        let key = k[pem].as_str().context("missing public key")?;
        ensure!(
            key.len() <= 16384
                && openssl::pkey::PKey::public_key_from_pem(key.as_bytes())?.id()
                    == openssl::pkey::Id::RSA,
            "expected RSA key"
        );
        Ok((k["id"].as_str().context("missing key ID")?, key))
    }
    async fn fetch_actor(
        &self,
        app: &App,
        uri: &str,
        requested: Option<&str>,
    ) -> Result<(Actor, Value)> {
        let u = destination(uri)?;
        let doc = self.actor_document(app, uri).await?;
        let (key_id, key) = Self::owned_key(&doc, uri, requested, false)?;
        let inbox = id(&doc["inbox"]).context("missing actor inbox")?;
        destination(inbox)?;
        let shared = id(&doc["endpoints"]["sharedInbox"])
            .filter(|v| destination(v).is_ok())
            .unwrap_or(inbox);
        let host = &u[url::Position::BeforeHost..url::Position::AfterPort];
        let handle = discovery::advertised_handle(&doc, host)?;
        let actor = Actor {
            id: 0,
            handle,
            confirmed: false,
            uri: uri.into(),
            inbox: inbox.into(),
            shared: shared.into(),
            key_id: Some(key_id.into()),
            public_key: key.into(),
        };
        Ok((actor, doc))
    }
    async fn reserve_key_refresh(&self, uri: &str) -> Result<()> {
        let mut refreshes = self.key_refreshes.lock().await;
        refreshes.retain(|_, at| at.elapsed().as_secs() < 60);
        if refreshes.contains_key(uri) || refreshes.len() >= 1024 {
            return Err(Temporary("key refresh on cooldown").into());
        }
        refreshes.insert(uri.to_owned(), std::time::Instant::now());
        Ok(())
    }
    async fn verify_account_key(
        &self,
        app: &App,
        previous: &Actor,
        requested: &str,
        verify: impl FnOnce(&Actor) -> bool,
        event: AccountEvent,
    ) -> Result<Option<Actor>> {
        self.reserve_key_refresh(&previous.uri).await?;
        let doc = self.actor_document(app, &previous.uri).await.map_err(|e| {
            if e.downcast_ref::<transport::LookupStatus>()
                .is_some_and(|s| s.hides_actor())
            {
                Temporary("account signing key temporarily unavailable").into()
            } else {
                e
            }
        })?;
        let candidate = Self::owned_key(&doc, &previous.uri, Some(requested), false);
        if candidate.is_err()
            && Self::owned_key(&doc, &previous.uri, previous.key_id.as_deref(), false)
                .is_ok_and(|(_, key)| same_key(&previous.public_key, key))
        {
            return Err(Temporary("origin still serves the previous signing key").into());
        }
        let (key_id, key) = candidate?;
        ensure!(
            !app.db.recently_superseded_key(previous.id, key).await?,
            Temporary("origin still serves a superseded signing key")
        );
        let mut actor = previous.clone();
        actor.key_id = Some(key_id.into());
        actor.public_key = key.into();
        if !verify(&actor) {
            ensure!(
                !same_key(&previous.public_key, key),
                Temporary("origin still serves the previous signing key")
            );
            anyhow::bail!("invalid account signature");
        }
        if event == AccountEvent::Update {
            return app
                .db
                .update_actor_key(previous, key_id, key, KeySource::VerifiedRequest)
                .await;
        }
        Ok(Some(actor))
    }
    async fn authenticate(
        &self,
        app: &App,
        uri: &str,
        sig: &Signature,
        cached: Option<Actor>,
        signer: Signer,
    ) -> Result<Option<Actor>> {
        if let Some(a) = &cached {
            let known = a.key_id.as_deref().map_or_else(
                || sig.key.starts_with(&format!("{uri}#")) || sig.key == format!("{uri}/main-key"),
                |k| k == sig.key,
            );
            if known && sig.verify(&a.public_key).is_ok() {
                return Ok(Some(a.clone()));
            }
        }
        if let Signer::Account(event) = signer {
            return self
                .verify_account_key(
                    app,
                    cached.as_ref().context("unknown account")?,
                    &sig.key,
                    |a| sig.verify(&a.public_key).is_ok(),
                    event,
                )
                .await;
        }
        if cached.is_some() {
            self.reserve_key_refresh(uri).await?;
        }
        let snapshot = app.actor_snapshot(uri, cached.as_ref()).await?;
        let (actor, profile) = self.fetch_actor(app, uri, Some(&sig.key)).await?;
        sig.verify(&actor.public_key)?;
        match discovery::cache_actor(app, &actor, &profile, snapshot, KeySource::VerifiedRequest)
            .await
        {
            Err(e)
                if signer == Signer::Relay
                    && matches!(
                        e.downcast_ref::<LookupInterrupted>(),
                        Some(LookupInterrupted::Changed)
                    ) =>
            {
                Ok(None)
            }
            saved => saved,
        }
    }
    async fn verify_forwarded_author(
        &self,
        app: &App,
        uri: &str,
        cached: Option<Actor>,
        signature: &Value,
        hashes: &str,
        lookup: AuthorLookup,
    ) -> Result<Option<Actor>> {
        let creator = signature["creator"]
            .as_str()
            .context("missing proof creator")?;
        if let Some(actor) = &cached {
            if proof::valid(signature, hashes, actor) {
                return Ok(cached);
            }
            if let AuthorLookup::Account(event) = lookup {
                return self
                    .verify_account_key(
                        app,
                        actor,
                        creator,
                        |a| proof::valid(signature, hashes, a),
                        event,
                    )
                    .await;
            }
        } else if lookup != AuthorLookup::FetchMissing {
            return Ok(None);
        }
        self.reserve_key_refresh(uri).await?;
        let expected = app.actor_snapshot(uri, cached.as_ref()).await?;
        let (actor, profile) = self.fetch_actor(app, uri, Some(creator)).await?;
        ensure!(
            proof::valid(signature, hashes, &actor),
            "invalid author proof"
        );
        discovery::cache_actor(app, &actor, &profile, expected, KeySource::VerifiedRequest).await
    }
}
pub(crate) async fn shared_inbox(
    State(app): State<App>,
    OriginalUri(uri): OriginalUri,
    request: Request,
) -> Response {
    receive(app, None, uri, request).await.into_response()
}
pub(crate) async fn group_inbox(
    State(app): State<App>,
    Path(name): Path<String>,
    OriginalUri(uri): OriginalUri,
    request: Request,
) -> Response {
    receive(app, Some(name), uri, request).await.into_response()
}
async fn receive(
    app: App,
    group: Option<String>,
    uri: Uri,
    request: Request,
) -> std::result::Result<Response, Error> {
    let _permit = app
        .gateway
        .space
        .try_acquire()
        .map_err(|_| Error::new(StatusCode::SERVICE_UNAVAILABLE, "Inbox is busy"))?;
    if let Some(name) = &group
        && app.db.group(&app.cfg, name, false).await?.is_none()
    {
        return Err(Error::new(StatusCode::NOT_FOUND, "Unknown group"));
    }
    let h = request.headers().clone();
    let b = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        Bytes::from_request(request, &app),
    )
    .await
    .map_err(|_| Error::new(StatusCode::REQUEST_TIMEOUT, "Inbox body timed out"))?
    .map_err(|rejection| Error::new(rejection.status(), "Could not read inbox body"))?;
    let root: Value = serde_json::from_slice(&b)
        .map_err(|_| Error::new(StatusCode::BAD_REQUEST, "Invalid JSON"))?;
    let raw_doc = match root.as_array() {
        Some(a) if a.len() == 1 => &a[0],
        Some(_) => return Err(Error::new(StatusCode::BAD_REQUEST, "Expected one activity")),
        None => &root,
    };
    let signature = &raw_doc["signature"];
    let wants_proof = root.is_object()
        && signature["type"] == "RsaSignature2017"
        && signature["signatureValue"].is_string()
        && b.len() <= app.cfg.federation.relay_limit_bytes;
    let parsed = if wants_proof || !crate::activitypub::linked_data::simple(raw_doc) {
        Some(proof::read(&app, raw_doc, wants_proof).await.map_err(|e| {
            if e.is::<Temporary>() {
                Error::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "JSON-LD processor unavailable",
                )
            } else {
                Error::new(StatusCode::BAD_REQUEST, "Unusable JSON-LD document")
            }
        })?)
    } else {
        None
    };
    let doc = parsed.as_ref().map_or(raw_doc, |p| &p.activity);
    let activity = activity_type(doc)
        .ok_or_else(|| Error::new(StatusCode::BAD_REQUEST, "Missing activity type"))?;
    let actor =
        id(&doc["actor"]).ok_or_else(|| Error::new(StatusCode::BAD_REQUEST, "Missing actor"))?;
    let remote = transport::identifier(actor, true)
        .map_err(|_| Error::new(StatusCode::BAD_REQUEST, "Invalid actor URI"))?;
    let origin = url::Url::parse(&app.cfg.server.origin).map_err(anyhow::Error::from)?;
    if remote.host() == origin.host() {
        return Err(Error::new(
            StatusCode::BAD_REQUEST,
            "Remote actor claims local identity",
        ));
    }
    let accepted = || (StatusCode::ACCEPTED, Json(json!({"message":"Accepted"}))).into_response();
    let account_event = match (activity, id(&doc["object"]) == Some(actor)) {
        ("Delete", true) => Some(AccountEvent::Delete),
        ("Update", true) => Some(AccountEvent::Update),
        _ => None,
    };
    let pending =
        account_event == Some(AccountEvent::Delete) && app.db.actor_lookup_pending(actor).await?;
    let cached = app.db.actor(actor).await?;
    if account_event.is_some() && cached.is_none() {
        if pending {
            return Err(Error::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "Actor signing key lookup in progress",
            ));
        }
        return Ok(accepted());
    }
    let auth_error = |e: anyhow::Error| {
        if e.is::<Temporary>()
            || e.is::<LookupInterrupted>()
            || e.is::<sqlx::Error>()
            || e.is::<client::Failure>()
            || matches!(
                e.downcast_ref::<transport::AddressError>(),
                Some(transport::AddressError::Unresolved)
            )
        {
            Error::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "Actor verification temporarily unavailable",
            )
        } else {
            Error::new(StatusCode::FORBIDDEN, "Signature verification failed")
        }
    };
    let hashes = parsed.as_ref().and_then(|p| p.hashes.as_deref());
    let mut forwarded = false;
    let user = if app.cfg.federation.verify_inbox
        || matches!(activity, "Delete" | "Update" | "Move" | "Undo" | "Follow")
    {
        let path = uri.path_and_query().map_or(uri.path(), |p| p.as_str());
        let sig = Signature::parse(&h, path, &b).map_err(auth_error)?;
        let signer = sig
            .key
            .split_once('#')
            .map(|(uri, _)| uri)
            .or_else(|| sig.key.strip_suffix("/main-key"))
            .unwrap_or(&sig.key);
        let author_key =
            cached.as_ref().and_then(|a| a.key_id.as_deref()) == Some(sig.key.as_str());
        if signer != actor && !author_key && matches!(activity, "Update" | "Delete") && wants_proof
        {
            // The verified transport signature is independent of the relay cache entry.
            app.gateway
                .authenticate(
                    &app,
                    signer,
                    &sig,
                    app.db.actor(signer).await?,
                    Signer::Relay,
                )
                .await
                .map_err(auth_error)?;
            forwarded = true;
            let lookup = if let Some(event) = account_event {
                AuthorLookup::Account(event)
            } else if activity == "Delete"
                && id(&doc["object"])
                    .and_then(|u| transport::identifier(u, false).ok())
                    .is_some_and(|u| u.host() == remote.host())
            {
                AuthorLookup::FetchMissing
            } else {
                AuthorLookup::RefreshKnown
            };
            let Some(author) = app
                .gateway
                .verify_forwarded_author(
                    &app,
                    actor,
                    cached,
                    signature,
                    hashes
                        .ok_or_else(|| Error::new(StatusCode::FORBIDDEN, "Missing author proof"))?,
                    lookup,
                )
                .await
                .map_err(auth_error)?
            else {
                return Ok(accepted());
            };
            author
        } else {
            let Some(author) = app
                .gateway
                .authenticate(
                    &app,
                    actor,
                    &sig,
                    cached,
                    account_event.map_or(Signer::Author, Signer::Account),
                )
                .await
                .map_err(auth_error)?
            else {
                return Ok(accepted());
            };
            author
        }
    } else if let Some(a) = cached {
        a
    } else {
        let expected = app.actor_snapshot(actor, None).await?;
        let (a, profile) = app
            .gateway
            .fetch_actor(&app, actor, None)
            .await
            .map_err(auth_error)?;
        let Some(author) =
            discovery::cache_actor(&app, &a, &profile, expected, KeySource::Profile).await?
        else {
            return Ok(accepted());
        };
        author
    };
    let attested = forwarded || hashes.is_some_and(|h| proof::valid(signature, h, &user));
    if activity != "Delete" {
        let reason = {
            let mut c = app.db.pool.acquire().await.map_err(anyhow::Error::from)?;
            app.db.banned(&mut c, &user, None).await?
        };
        if let Some(code) = reason {
            if account_event == Some(AccountEvent::Update) {
                inbox::update_signing_key(&app, &user, &doc["object"], parsed.is_some()).await?;
                return Ok(accepted());
            }
            let system = app.system().await?;
            let mut tx = app.db.write().await?;
            let reply = id(&doc["object"]).filter(|u| destination(u).is_ok());
            notices::send(
                &app,
                &mut tx,
                &system,
                &user,
                notices::Notice {
                    code: &code,
                    group: "",
                    rule: None,
                    reply,
                    language: crate::i18n::message_language(
                        &doc["object"],
                        &app.cfg.server.default_locale,
                    ),
                },
            )
            .await?;
            tx.commit().await.map_err(anyhow::Error::from)?;
            return Ok(accepted());
        }
    }
    let target = match activity {
        "Follow" => id(&doc["object"]),
        "Undo" if activity_type(&doc["object"]) == Some("Follow") => id(&doc["object"]["object"]),
        _ => None,
    }
    .and_then(|s| crate::activitypub::group_name(&app.cfg, s));
    if group
        .as_deref()
        .is_some_and(|s| s.eq_ignore_ascii_case(&app.cfg.groups.system_name))
        || target.is_some_and(|s| s.eq_ignore_ascii_case(&app.cfg.groups.system_name))
    {
        return Err(Error::new(
            StatusCode::FORBIDDEN,
            "System actor does not accept this activity",
        ));
    }
    if let (Some(inbox), Some(target)) = (group.as_deref(), target)
        && !inbox.eq_ignore_ascii_case(target)
    {
        return Ok(accepted());
    }
    if account_event == Some(AccountEvent::Update) {
        inbox::update_actor(&app, &user, &doc["object"], parsed.is_some()).await?;
    } else {
        inbox::apply(&app, &user, activity, doc, attested.then_some(b.as_ref())).await?;
    }
    Ok(accepted())
}
