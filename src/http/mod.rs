mod pages;
use crate::{
    activitypub::{self, AS},
    config::{Config, valid_group},
    model::{Db, groups::Page, now},
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc};

#[derive(Clone)]
pub(crate) struct App {
    pub cfg: Arc<Config>,
    pub db: Db,
    pub gateway: Arc<crate::federation::Gateway>,
}
impl App {
    pub(crate) async fn system(&self) -> Result<crate::model::groups::Group> {
        self.db
            .group(&self.cfg, &self.cfg.groups.system_name, true)
            .await?
            .context("missing system signer")
    }
}
pub(crate) struct Error(StatusCode, String);
impl Error {
    pub(crate) fn new(code: StatusCode, msg: impl Into<String>) -> Self {
        Self(code, msg.into())
    }
}
impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        if let Some(input) = e.downcast_ref::<crate::federation::InvalidActivity>() {
            return Self::new(StatusCode::BAD_REQUEST, input.to_string());
        }
        if e.is::<crate::federation::Temporary>()
            || e.is::<crate::model::actors::LookupInterrupted>()
        {
            return Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "Request temporarily unavailable",
            );
        }
        tracing::error!(error=%e,"request failed");
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "Request failed")
    }
}
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let mut response = (self.0, Json(json!({"message":self.1}))).into_response();
        if self.0 == StatusCode::SERVICE_UNAVAILABLE {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("60"));
        }
        response
    }
}
type Reply = std::result::Result<Response, Error>;

pub async fn serve(cfg: Config, db: Db) -> Result<()> {
    let listen = cfg.server.listen;
    let gateway = Arc::new(crate::federation::Gateway::new(&cfg, &db)?);
    let state = App {
        cfg: Arc::new(cfg),
        db,
        gateway,
    };
    let router = Router::new()
        .route("/", get(home))
        .route(
            "/.well-known/webfinger",
            get(webfinger).layer(axum::middleware::map_response(cors)),
        )
        .route("/.well-known/nodeinfo", get(discovery))
        .route("/nodeinfo/2.0", get(nodeinfo))
        .route("/club/{name}", get(profile))
        .route(
            "/club/{name}/inbox",
            get(group_inbox).post(crate::federation::group_inbox),
        )
        .route("/inbox", get(inbox).post(crate::federation::shared_inbox))
        .route("/club/{name}/outbox", get(outbox))
        .route("/club/{name}/following", get(following))
        .route("/club/{name}/followers", get(followers))
        .route("/club/{name}/collections/{collection}", get(collection))
        .fallback(|| async { Error::new(StatusCode::NOT_FOUND, "Route not found") })
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind(listen).await?;
    let listen = listener.local_addr()?;
    tracing::info!(%listen,"listening");
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(crate::federation::run_worker(state, shutdown));
    let notify = stop.clone();
    let served = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            let _ = notify.send(true);
        })
        .await;
    let _ = stop.send(true);
    worker.await??;
    served?;
    Ok(())
}
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! {_=tokio::signal::ctrl_c()=>{},_=term.recv()=>{}}
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
async fn cors(mut response: Response) -> Response {
    response.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    response
}
fn document(v: Value, content_type: &'static str) -> Response {
    let mut r = Json(v).into_response();
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    r
}
fn ap(v: Value) -> Response {
    document(v, "application/activity+json")
}
fn collection_json(uri: &str, total: i64, ordered: bool) -> Value {
    let mut v = json!({"@context":AS,"id":uri,"type":if ordered{"OrderedCollection"}else{"Collection"},"totalItems":total});
    if total == 0 {
        v[if ordered { "orderedItems" } else { "items" }] = json!([]);
    }
    v
}
fn missing() -> Error {
    Error::new(StatusCode::NOT_FOUND, "Group not found")
}
fn bad_page() -> Error {
    Error::new(StatusCode::BAD_REQUEST, "Invalid page cursor")
}
fn page(q: &HashMap<String, String>, outbox: bool) -> std::result::Result<Page, Error> {
    let p = q.get("page").map(String::as_str);
    if !matches!(p, None | Some("last" | "true")) {
        return Err(bad_page());
    }
    match (q.get("max"), q.get("min")) {
        (None, None) => Ok(if p == Some("last") {
            Page::Last
        } else {
            Page::First
        }),
        (Some(s), None) | (None, Some(s))
            if p != Some("last") && (!outbox || p == Some("true")) =>
        {
            let (a, b) = s.split_once('.').ok_or_else(bad_page)?;
            if [a, b]
                .iter()
                .any(|x| x.is_empty() || x.len() > 10 || !x.bytes().all(|v| v.is_ascii_digit()))
            {
                return Err(bad_page());
            }
            let t = a.parse::<i32>().map_err(|_| bad_page())?;
            let id = b.parse::<u32>().map_err(|_| bad_page())?;
            Ok(if q.contains_key("max") {
                Page::Before(t.into(), id.into())
            } else {
                Page::After(t.into(), id.into())
            })
        }
        _ => Err(bad_page()),
    }
}
fn prefer_ap(headers: &HeaderMap) -> bool {
    let mut ap = 0.0_f32;
    let mut html = 0.0_f32;
    for raw in headers.get_all(header::ACCEPT) {
        for range in raw.to_str().unwrap_or("").split(',') {
            let lower = range.trim().to_ascii_lowercase();
            let mut parts = lower.split(';').map(str::trim);
            let t = parts.next().unwrap_or("");
            let q = parts
                .filter_map(|p| p.strip_prefix("q="))
                .next()
                .map_or(1., |v| v.parse::<f32>().unwrap_or(0.).clamp(0., 1.));
            if matches!(t, "application/json" | "application/activity+json")
                || (t == "application/ld+json" && lower.contains("activitystreams"))
            {
                ap = ap.max(q)
            } else if t == "text/html" {
                html = html.max(q)
            }
        }
    }
    ap > html
}
async fn home(State(app): State<App>, headers: HeaderMap) -> Reply {
    let groups = app.db.recent(&app.cfg.groups.system_name).await?;
    Ok(pages::home(&app.cfg, &headers, &groups))
}
async fn profile(
    State(app): State<App>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Reply {
    let page = page(&q, false)?;
    let g = app
        .db
        .group(&app.cfg, &name, true)
        .await?
        .ok_or_else(missing)?;
    let mut r = if prefer_ap(&headers) || g.name.eq_ignore_ascii_case(&app.cfg.groups.system_name) {
        ap(activitypub::actor(&app.cfg, &g))
    } else {
        let entries = app.db.entries(g.id, page).await?;
        pages::profile(&app.cfg, &headers, &g, &entries)
    };
    r.headers_mut().insert(
        header::VARY,
        HeaderValue::from_static("Accept, Accept-Language"),
    );
    Ok(r)
}
async fn webfinger(State(app): State<App>, Query(q): Query<HashMap<String, String>>) -> Reply {
    let resource = q.get("resource").map_or("", String::as_str);
    let name = if let Some(acct) = resource.strip_prefix("acct:") {
        let (name, host) = acct
            .split_once('@')
            .ok_or_else(|| Error::new(StatusCode::BAD_REQUEST, "Invalid resource"))?;
        if !host.eq_ignore_ascii_case(app.cfg.authority()) {
            return Err(missing());
        }
        name
    } else {
        let (origin, path) = resource
            .split_once("/club/")
            .ok_or_else(|| Error::new(StatusCode::BAD_REQUEST, "Invalid resource"))?;
        if !origin.eq_ignore_ascii_case(&app.cfg.server.origin) {
            return Err(missing());
        }
        path
    };
    if !valid_group(name) {
        return Err(missing());
    }
    let g = app
        .db
        .group(&app.cfg, name, true)
        .await?
        .ok_or_else(missing)?;
    let uri = app.cfg.group_uri(&g.name);
    Ok(document(
        json!({"subject":format!("acct:{}@{}",g.name,app.cfg.authority()),"links":[{"rel":"http://webfinger.net/rel/profile-page","type":"text/html","href":uri},{"rel":"self","type":"application/activity+json","href":uri}]}),
        "application/jrd+json",
    ))
}
async fn discovery(State(app): State<App>) -> Response {
    Json(json!({"links":[{"rel":"http://nodeinfo.diaspora.software/ns/schema/2.0","href":format!("{}/nodeinfo/2.0",app.cfg.server.origin)}]})).into_response()
}
async fn nodeinfo(State(app): State<App>) -> Reply {
    let users = app
        .db
        .count("select count(*) as n from piyowa_groups", &[])
        .await?;
    let posts = app
        .db
        .count("select count(*) as n from piyowa_boosts", &[])
        .await?;
    let active = "select count(distinct group_id) as n from piyowa_boosts where created>=?";
    let month = app.db.count(active, &[(now() - 30 * 86400).into()]).await?;
    let half = app
        .db
        .count(active, &[(now() - 180 * 86400).into()])
        .await?;
    Ok(Json(json!({
        "version": "2.0",
        "software": {"name": "piyowa", "version": env!("CARGO_PKG_VERSION")},
        "protocols": ["activitypub"],
        "services": {"inbound": [], "outbound": []},
        "openRegistrations": app.cfg.groups.open_registration,
        "usage": {
            "users": {"total": users, "activeMonth": month, "activeHalfyear": half},
            "localPosts": posts
        },
        "metadata": {
            "nodeName": app.cfg.server.name,
            "nodeDescription": app.cfg.server.description,
            "maintainer": {"name": app.cfg.site.maintainer.name, "email": app.cfg.site.maintainer.email}
        }
    })).into_response())
}
async fn inbox(State(app): State<App>) -> Response {
    ap(collection_json(
        &format!("{}/inbox", app.cfg.server.origin),
        0,
        true,
    ))
}
async fn group_collection(app: App, name: String, part: &str, ordered: bool) -> Reply {
    let g = app
        .db
        .group(&app.cfg, &name, false)
        .await?
        .ok_or_else(missing)?;
    let n = if part == "followers" {
        app.db
            .count(
                "select count(*) as n from piyowa_follows where group_id=?",
                &[g.id.into()],
            )
            .await?
    } else {
        0
    };
    Ok(ap(collection_json(
        &format!("{}/{part}", app.cfg.group_uri(&g.name)),
        n,
        ordered,
    )))
}
async fn group_inbox(State(a): State<App>, Path(n): Path<String>) -> Reply {
    group_collection(a, n, "inbox", true).await
}
async fn following(State(a): State<App>, Path(n): Path<String>) -> Reply {
    group_collection(a, n, "following", true).await
}
async fn followers(State(a): State<App>, Path(n): Path<String>) -> Reply {
    group_collection(a, n, "followers", true).await
}
async fn collection(State(a): State<App>, Path((n, c)): Path<(String, String)>) -> Reply {
    if !matches!(c.as_str(), "featured" | "tags" | "devices") {
        return Err(missing());
    }
    group_collection(a, n, &format!("collections/{c}"), c == "featured").await
}
async fn outbox(
    State(a): State<App>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Reply {
    let page = page(&q, true)?;
    let g =
        a.db.group(&a.cfg, &name, false)
            .await?
            .ok_or_else(missing)?;
    let group = a.cfg.group_uri(&g.name);
    let uri = format!("{group}/outbox");
    if !q.contains_key("page") {
        let count =
            a.db.count(
                "select count(*) as n from piyowa_boosts where group_id=?",
                &[g.id.into()],
            )
            .await?;
        return Ok(ap(
            json!({"@context":AS,"type":"OrderedCollection","id":uri,"totalItems":count,"first":format!("{uri}?page=true"),"last":format!("{uri}?page=last")}),
        ));
    }
    let cursor = match page {
        Page::First => "true".to_owned(),
        Page::Last => "last".to_owned(),
        Page::Before(t, id) => format!("true&max={t}.{id}"),
        Page::After(t, id) => format!("true&min={t}.{id}"),
    };
    let e = a.db.entries(g.id, page).await?;
    let mut doc = json!({"@context":AS,"type":"OrderedCollectionPage","id":format!("{uri}?page={cursor}"),"partOf":uri,"orderedItems":e.items.iter().map(|r|activitypub::announce(&group,&r.public_id,r.published,&r.actor,&r.object)).collect::<Vec<_>>()});
    if e.older
        && let Some(r) = e.items.last()
    {
        doc["next"] = format!("{uri}?page=true&max={}.{}", r.created, r.id).into();
    }
    if e.newer
        && let Some(r) = e.items.first()
    {
        doc["prev"] = format!("{uri}?page=true&min={}.{}", r.created, r.id).into();
    }
    Ok(ap(doc))
}
