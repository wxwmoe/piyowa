use super::{Gateway, transport::destination};
use crate::{
    activitypub::id,
    config::Config,
    http::App,
    model::{
        Db,
        actors::{Actor, ActorSnapshot, KeySource},
        execute, now, number, one, rows, string,
    },
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::sync::Arc;
#[cfg(test)]
mod tests;
pub(super) fn application(db: &Db, cfg: &Config) -> Result<App> {
    Ok(App {
        cfg: Arc::new(cfg.clone()),
        db: db.clone(),
        gateway: Arc::new(Gateway::new(cfg, db)?),
    })
}
fn handle_host(acct: &str) -> Result<&str> {
    let (name, host) = acct
        .split_once('@')
        .context("expected a handle or actor URL")?;
    ensure!(
        !name.is_empty()
            && !host.is_empty()
            && !host.contains(['@', '/', '\\', '?', '#', '%'])
            && acct.chars().count() <= 255
            && !acct.chars().any(|c| c.is_whitespace() || c.is_control()),
        "invalid handle"
    );
    Ok(host)
}
pub(super) fn advertised_handle(doc: &Value, authority: &str) -> Result<String> {
    if let Some(raw) = doc["webfinger"].as_str() {
        let acct = raw.strip_prefix("acct:").unwrap_or(raw);
        if handle_host(acct).is_ok() {
            return Ok(acct.to_owned());
        }
    }
    let name = doc["preferredUsername"]
        .as_str()
        .context("missing actor username")?;
    let acct = format!("{name}@{authority}");
    handle_host(&acct)?;
    Ok(acct)
}
async fn finger(app: &App, input: &str) -> Result<(String, String)> {
    let acct = input.trim_start_matches('@');
    let host = handle_host(acct)?;
    let mut url = destination(&format!("https://{host}/.well-known/webfinger"))?;
    ensure!(
        url.path() == "/.well-known/webfinger",
        "invalid handle host"
    );
    url.query_pairs_mut()
        .append_pair("resource", &format!("acct:{acct}"));
    let g = app
        .db
        .group(&app.cfg, &app.cfg.groups.system_name, true)
        .await?
        .context("missing system signer")?;
    let doc = app
        .gateway
        .net
        .get(
            url.as_str(),
            &g,
            &app.cfg,
            "application/jrd+json, application/json",
            false,
        )
        .await?;
    let subject = doc["subject"]
        .as_str()
        .and_then(|s| s.strip_prefix("acct:"))
        .context("missing WebFinger subject")?;
    let link = doc["links"]
        .as_array()
        .context("missing WebFinger links")?
        .iter()
        .filter(|l| l["rel"] == "self" && l["href"].is_string())
        .max_by_key(|l| {
            l["type"].as_str().is_some_and(|t| {
                t == "application/activity+json" || t.starts_with("application/ld+json")
            })
        })
        .context("missing WebFinger self link")?;
    let uri = link["href"].as_str().context("missing actor URI")?;
    destination(uri)?;
    Ok((subject.to_owned(), uri.to_owned()))
}
async fn resolve_handle<F: Future<Output = Result<(String, String)>>>(
    candidate: &str,
    actor_uri: &str,
    query: impl Fn(String) -> F,
) -> Result<String> {
    let (subject, uri) = query(candidate.to_owned()).await?;
    handle_host(&subject)?;
    ensure!(uri == actor_uri, "WebFinger does not confirm the actor");
    if subject != candidate {
        let (canonical, self_uri) = query(subject.clone()).await?;
        ensure!(
            canonical == subject && self_uri == actor_uri,
            "canonical handle is not confirmed"
        );
    }
    Ok(subject)
}
async fn confirm(app: &App, actor: &Actor, advertised: &str) -> Result<Option<String>> {
    confirm_with(&app.db, actor, advertised, |name| async move {
        finger(app, &name).await
    })
    .await
}
async fn confirm_with<F: Future<Output = Result<(String, String)>>>(
    db: &Db,
    actor: &Actor,
    advertised: &str,
    query: impl Fn(String) -> F,
) -> Result<Option<String>> {
    let Ok(subject) = resolve_handle(advertised, &actor.uri, query).await else {
        return Ok(None);
    };
    let b = db.backend;
    let mut tx = db.write().await?;
    db.lock_sequence(&mut tx, "actors").await?;
    let candidates = rows(b,&mut tx,"select id from piyowa_actors where id=? or (confirmed>0 and lower(handle)=lower(?)) order by id",&[actor.id.into(),(&subject).into()]).await?;
    let mut conflicts = Vec::new();
    let mut present = false;
    for row in candidates {
        let id = number(&row, "id")?;
        if db.lock_actor(&mut tx, id).await? {
            if id == actor.id {
                present = true;
            } else {
                conflicts.push(id);
            }
        }
    }
    if !present {
        tx.rollback().await?;
        return Ok(None);
    }
    let current = one(b, &mut tx, "select coalesce(c.handle,a.handle) as candidate from piyowa_actors a left join piyowa_handle_candidates c on c.actor_id=a.id where a.id=? and a.uri=?", &[actor.id.into(), (&actor.uri).into()]).await?;
    if current
        .as_ref()
        .map(|r| string(r, "candidate"))
        .transpose()?
        .as_deref()
        != Some(advertised)
    {
        return Ok(None);
    }
    execute(
        b,
        &mut tx,
        "update piyowa_actors set handle=?,confirmed=? where id=? and uri=?",
        &[
            (&subject).into(),
            now().into(),
            actor.id.into(),
            (&actor.uri).into(),
        ],
    )
    .await?;
    for id in conflicts {
        execute(
            b,
            &mut tx,
            "update piyowa_actors set confirmed=0 where id=?",
            &[id.into()],
        )
        .await?;
    }
    execute(
        b,
        &mut tx,
        "delete from piyowa_handle_candidates where actor_id=?",
        &[actor.id.into()],
    )
    .await?;
    tx.commit().await?;
    Ok(Some(subject))
}
pub(super) async fn cache_actor(
    app: &App,
    fetched: &Actor,
    profile: &Value,
    expected: ActorSnapshot,
    source: KeySource,
) -> Result<Option<Actor>> {
    let Some(mut saved) = app.db.store_actor(fetched, Some(expected), source).await? else {
        return Ok(None);
    };
    reconcile_aliases(app, profile, &saved).await?;
    if (!saved.confirmed || saved.handle != fetched.handle)
        && let Some(handle) = confirm(app, &saved, &fetched.handle).await?
    {
        saved.handle = handle;
        saved.confirmed = true;
    }
    Ok(Some(saved))
}
pub async fn fetch_user(db: &Db, cfg: &Config, input: &str) -> Result<Value> {
    let app = application(db, cfg)?;
    let by_uri = input.starts_with("https://") || input.starts_with("http://");
    let uri = if by_uri {
        input.to_owned()
    } else {
        finger(&app, input).await?.1
    };
    let expected = app
        .actor_snapshot(&uri, app.db.actor(&uri).await?.as_ref())
        .await?;
    let (author, profile) = app.gateway.fetch_actor(&app, &uri, None).await?;
    let actor = app
        .db
        .store_actor(&author, Some(expected), KeySource::Profile)
        .await?
        .context("account removed during lookup")?;
    reconcile_aliases(&app, &profile, &actor).await?;
    let confirmed = confirm(&app, &actor, &author.handle).await?;
    Ok(
        json!({"actor":actor.uri,"handle":confirmed.as_ref().unwrap_or(&actor.handle),"confirmed":confirmed.is_some()||actor.confirmed,"inbox":actor.inbox,"shared_inbox":actor.shared}),
    )
}
pub async fn confirm_users(db: &Db, cfg: &Config, after: i64, limit: i64) -> Result<Value> {
    ensure!(
        after >= 0 && (1..=500).contains(&limit),
        "invalid confirmation page"
    );
    let app = application(db, cfg)?;
    let mut c = db.pool.acquire().await?;
    let batch = rows(
        db.backend,
        &mut c,
        "select a.id,a.uri,coalesce(c.handle,a.handle) as candidate from piyowa_actors a left join piyowa_handle_candidates c on c.actor_id=a.id where (a.confirmed=0 or c.actor_id is not null) and a.id>? order by a.id limit ?",
        &[after.into(), (limit + 1).into()],
    )
    .await?;
    drop(c);
    let mut items = Vec::new();
    let mut end = after;
    for r in batch.iter().take(limit as usize) {
        end = number(r, "id")?;
        let uri = string(r, "uri")?;
        if let Some(actor) = db.actor(&uri).await? {
            let candidate = string(r, "candidate")?;
            items.push(
                json!({"id":end,"actor":actor.uri,"confirmed":confirm(&app,&actor,&candidate).await?.is_some()}),
            );
        }
    }
    let more = batch.len() > limit as usize;
    Ok(json!({"items":items,"has_more":more,"next_after":more.then_some(end)}))
}
async fn reconcile_aliases(app: &App, doc: &Value, actor: &Actor) -> Result<()> {
    for alias in crate::activitypub::values(&doc["alsoKnownAs"])
        .filter_map(id)
        .take(10)
    {
        if alias == actor.uri {
            continue;
        }
        let Some(old) = app.db.actor(alias).await? else {
            continue;
        };
        if app
            .db
            .count(
                "select count(*) as n from piyowa_follows where actor_id=?",
                &[old.id.into()],
            )
            .await?
            == 0
        {
            continue;
        }
        let signer = app
            .db
            .group(&app.cfg, &app.cfg.groups.system_name, true)
            .await?
            .context("missing system signer")?;
        let Ok(previous) = app
            .gateway
            .net
            .get(alias, &signer, &app.cfg, "application/activity+json", true)
            .await
        else {
            continue;
        };
        if id(&previous) == Some(alias) && id(&previous["movedTo"]) == Some(actor.uri.as_str()) {
            let mut tx = app.db.write().await?;
            if !app.db.lock_actor(&mut tx, actor.id).await? {
                tx.rollback().await?;
                return Ok(());
            }
            execute(
                app.db.backend,
                &mut tx,
                "delete from piyowa_follows where actor_id=?",
                &[old.id.into()],
            )
            .await?;
            tx.commit().await?;
        }
    }
    Ok(())
}
