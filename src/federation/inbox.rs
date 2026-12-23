use super::notices::{self, Notice};
use super::transport::destination;
use crate::{
    activitypub::{self, AS, PUBLIC, activity_type, id, values},
    config::{Rule, RuleType},
    http::App,
    model::{
        actors::{Actor, KeySource, same_key},
        execute,
        groups::Group,
        next_id, now, number, one, rows, string,
    },
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::AnyConnection;
use std::collections::BTreeSet;

async fn limited(
    app: &App,
    c: &mut AnyConnection,
    user: &Actor,
    g: &Group,
    rule: &Rule,
    content: &str,
) -> Result<bool> {
    let mut params = vec![
        g.id.into(),
        (now() - 3600 * i64::from(rule.window_hours)).into(),
    ];
    let filter = match rule.rule_type {
        RuleType::User => {
            params.push(user.id.into());
            " and a.actor_id=?"
        }
        RuleType::Site => {
            params.push((&user.shared).into());
            " and u.shared_inbox=?"
        }
        RuleType::Dupl => {
            params.extend([user.id.into(), content.into()]);
            " and a.actor_id=? and a.content=?"
        }
        RuleType::Club => "",
    };
    let r=one(app.db.backend,c,&format!("select count(*) as n from piyowa_boosts a join piyowa_actors u on u.id=a.actor_id where a.group_id=? and a.created>=?{filter}"),&params).await?.context("missing limit count")?;
    Ok(number(&r, "n")? >= i64::from(rule.limit))
}
fn plaintext(object: &Value) -> String {
    ammonia::Builder::empty()
        .clean(activitypub::text_field(object, "content", "contentMap").unwrap_or(""))
        .to_string()
}
fn deletion_key(actor: &str, object: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(actor);
    digest.update([0]);
    digest.update(object);
    format!("urn:wxwclub:delete:{:x}", digest.finalize())
}
async fn create(app: &App, user: &Actor, doc: &Value) -> Result<()> {
    let obj = &doc["object"];
    let Some(object) = id(obj) else { return Ok(()) };
    let remote = super::transport::identifier(object, false)
        .context(super::InvalidActivity("Invalid object identity"))?;
    let uri = destination(&user.uri)?;
    ensure!(
        remote.host() == uri.host()
            && values(&obj["attributedTo"]).take(33).count() <= 32
            && values(&obj["attributedTo"]).any(|v| id(v) == Some(&user.uri)),
        super::InvalidActivity("Invalid object attribution")
    );
    let to: Vec<_> = values(&doc["to"])
        .chain(values(&doc["cc"]))
        .filter_map(id)
        .collect();
    if !to.contains(&PUBLIC) {
        return Ok(());
    }
    let mut names = BTreeSet::new();
    for uri in to {
        if let Some(name) = activitypub::group_name(&app.cfg, uri) {
            names.insert(name);
        }
    }
    ensure!(
        serde_json::to_string(&names)?.len() <= 255,
        super::InvalidActivity("Too many recipient groups")
    );
    if names.is_empty() {
        return Ok(());
    }
    let deleted = deletion_key(&user.uri, object);
    let recorded = "select id from piyowa_activities where object_uri=? or (object_uri=? and activity_type='Delete' and author_id=?) limit 1";
    let object_keys = [object.into(), (&deleted).into(), user.id.into()];
    {
        let mut c = app.db.pool.acquire().await?;
        if app.db.banned(&mut c, user, None).await?.is_some()
            || one(app.db.backend, &mut c, recorded, &object_keys)
                .await?
                .is_some()
        {
            return Ok(());
        }
    }
    let mut groups = Vec::new();
    let mut quota = false;
    for name in names {
        match app.db.group(&app.cfg, name, true).await? {
            Some(g)
                if !g.name.eq_ignore_ascii_case(&app.cfg.groups.system_name)
                    && !groups.iter().any(|old: &Group| old.id == g.id) =>
            {
                groups.push(g)
            }
            None if app.cfg.groups.open_registration
                && !app
                    .cfg
                    .groups
                    .reserved_names
                    .iter()
                    .any(|s| s.eq_ignore_ascii_case(name)) =>
            {
                quota = true
            }
            _ => {}
        }
    }
    if groups.is_empty() && !quota {
        return Ok(());
    }
    groups.sort_by_key(|g| g.id);
    let system = app.system().await?;
    let language = crate::i18n::message_language(obj, &app.cfg.server.default_locale);
    let b = app.db.backend;
    let mut tx = app.db.write().await?;
    if !app.db.lock_inbox_author(&mut tx, user).await? {
        tx.rollback().await?;
        return Ok(());
    }
    let t = now();
    let aid = next_id(b, &mut tx, "activities").await?;
    if app.db.banned(&mut tx, user, None).await?.is_some()
        || one(b, &mut tx, recorded, &object_keys).await?.is_some()
    {
        tx.rollback().await?;
        return Ok(());
    }
    let public_id = format!("p-{}", uuid::Uuid::new_v4());
    let content = plaintext(obj);
    let summary = activitypub::text_field(obj, "summary", "summaryMap");
    let mut accepted = Vec::new();
    let mut notified = false;
    if quota {
        notified = notices::send(
            app,
            &mut tx,
            &system,
            user,
            Notice {
                code: "create-limit",
                group: "",
                rule: None,
                reply: None,
                language,
            },
        )
        .await?;
    }
    if groups.is_empty() {
        tx.commit().await?;
        return Ok(());
    }
    execute(b,&mut tx,"insert into piyowa_activities(id,author_id,activity_type,object_uri,public_id,groups_json,created,updated,polled) values(?,?,'Create',?,?,'[]',?,0,0)",&[aid.into(),user.id.into(),object.into(),(&public_id).into(),t.into()]).await?;
    for g in groups {
        if let Some(code) = app.db.banned(&mut tx, user, Some(&g.name)).await? {
            if !notified {
                notified = notices::send(
                    app,
                    &mut tx,
                    &system,
                    user,
                    Notice {
                        code: &code,
                        group: &g.name,
                        rule: None,
                        reply: Some(object),
                        language,
                    },
                )
                .await?;
            }
            continue;
        }
        let mut restricted = false;
        for rule in app
            .cfg
            .groups
            .rules
            .iter()
            .filter(|r| r.group.eq_ignore_ascii_case(&g.name))
        {
            if limited(app, &mut tx, user, &g, rule, &content).await? {
                let code = match rule.rule_type {
                    RuleType::User => "limit-user",
                    RuleType::Club => "limit-club",
                    RuleType::Site => "limit-site",
                    RuleType::Dupl => "limit-dupl",
                };
                if !notified {
                    notified = notices::send(
                        app,
                        &mut tx,
                        &system,
                        user,
                        Notice {
                            code,
                            group: &g.name,
                            rule: Some(rule),
                            reply: Some(object),
                            language,
                        },
                    )
                    .await?;
                }
                restricted = true;
                break;
            }
        }
        if restricted {
            continue;
        }
        accepted.push(g);
    }
    let mut names = Vec::with_capacity(accepted.len());
    for g in accepted {
        let msg = activitypub::announce(
            &app.cfg.group_uri(&g.name),
            &public_id,
            t,
            &user.uri,
            object,
        );
        app.db
            .enqueue(
                &mut tx,
                g.id,
                "announce",
                &serde_json::to_vec(&msg)?,
                true,
                Some(&user.shared),
            )
            .await?;
        let row = next_id(b, &mut tx, "boosts").await?;
        execute(b,&mut tx,"insert into piyowa_boosts(id,group_id,actor_id,activity_id,summary,content,created) values(?,?,?,?,?,?,?)",&[row.into(),g.id.into(),user.id.into(),aid.into(),summary.into(),(&content).into(),t.into()]).await?;
        names.push(g.name);
    }
    execute(
        b,
        &mut tx,
        "update piyowa_activities set groups_json=? where id=?",
        &[(&serde_json::to_string(&names)?).into(), aid.into()],
    )
    .await?;
    tx.commit().await?;
    Ok(())
}
async fn follow(app: &App, user: &Actor, doc: &Value, undo: bool) -> Result<()> {
    let Some(name) = id(&doc["object"]).and_then(|s| activitypub::group_name(&app.cfg, s)) else {
        return Ok(());
    };
    let Some(g) = app.db.group(&app.cfg, name, false).await? else {
        return Ok(());
    };
    if g.name.eq_ignore_ascii_case(&app.cfg.groups.system_name) {
        return Ok(());
    }
    let system = app.system().await?;
    let b = app.db.backend;
    let mut tx = app.db.write().await?;
    app.db.lock_sequence(&mut tx, "follows").await?;
    if !app.db.lock_inbox_author(&mut tx, user).await? {
        tx.rollback().await?;
        return Ok(());
    }
    if undo {
        execute(
            b,
            &mut tx,
            "delete from piyowa_follows where group_id=? and actor_id=?",
            &[g.id.into(), user.id.into()],
        )
        .await?;
    } else if let Some(code) = app.db.banned(&mut tx, user, Some(&g.name)).await? {
        notices::send(
            app,
            &mut tx,
            &system,
            user,
            Notice {
                code: &code,
                group: &g.name,
                rule: None,
                reply: None,
                language: crate::i18n::message_language(
                    &doc["object"],
                    &app.cfg.server.default_locale,
                ),
            },
        )
        .await?;
    } else {
        let id_new = next_id(b, &mut tx, "follows").await?;
        let group = app.cfg.group_uri(&g.name);
        execute(
            b,
            &mut tx,
            &b.insert_ignore(
                "piyowa_follows",
                "id,group_id,actor_id,created",
                "?,?,?,?",
                "group_id",
            ),
            &[id_new.into(), g.id.into(), user.id.into(), now().into()],
        )
        .await?;
        let fid = number(
            &one(
                b,
                &mut tx,
                "select id from piyowa_follows where group_id=? and actor_id=?",
                &[g.id.into(), user.id.into()],
            )
            .await?
            .context("follow missing")?,
            "id",
        )?;
        ensure!(
            one(
                b,
                &mut tx,
                "select target from piyowa_blocked where target=?",
                &[(&user.inbox).into()]
            )
            .await?
            .is_none(),
            super::Temporary("Follow target temporarily unavailable")
        );
        let accept = json!({"@context":AS,"id":format!("{group}#accepts/follows/{fid}"),"type":"Accept","actor":group,"object":{"id":id(doc).unwrap_or(""),"type":"Follow","actor":user.uri,"object":group}});
        let queued = app
            .db
            .enqueue(
                &mut tx,
                g.id,
                "follow",
                &serde_json::to_vec(&accept)?,
                false,
                Some(&user.inbox),
            )
            .await?;
        ensure!(
            queued == 1,
            super::Temporary("Follow delivery temporarily unavailable")
        );
    }
    tx.commit().await?;
    Ok(())
}
fn revision(v: i64) -> i64 {
    if (1..=(now() + 86400).min(i32::MAX.into())).contains(&v) {
        v
    } else {
        0
    }
}
fn replacement_key<'a>(
    user: &Actor,
    object: &'a Value,
    normalized: bool,
) -> Option<(&'a str, &'a str)> {
    super::Gateway::owned_key(object, &user.uri, user.key_id.as_deref(), normalized)
        .or_else(|_| super::Gateway::owned_key(object, &user.uri, None, normalized))
        .ok()
        .filter(|(key, pem)| {
            user.key_id.as_deref() != Some(*key) || !same_key(pem, &user.public_key)
        })
}
pub(super) async fn update_signing_key(
    app: &App,
    user: &Actor,
    object: &Value,
    normalized: bool,
) -> Result<()> {
    if let Some((id, pem)) = replacement_key(user, object, normalized) {
        app.db
            .update_actor_key(user, id, pem, KeySource::SignedRotation)
            .await?;
    }
    Ok(())
}
pub(super) async fn update_actor(
    app: &App,
    user: &Actor,
    object: &Value,
    normalized: bool,
) -> Result<()> {
    let rotation = replacement_key(user, object, normalized);
    let fetched = app.gateway.fetch_actor(app, &user.uri, None).await;
    if let Some((key_id, pem)) = rotation {
        let old_or_unavailable = match &fetched {
            Ok((actor, _)) => {
                same_key(&actor.public_key, &user.public_key)
                    && (actor.key_id.as_deref() != Some(key_id)
                        || !same_key(&actor.public_key, pem))
            }
            Err(e) => e
                .downcast_ref::<super::transport::LookupStatus>()
                .is_some_and(|s| s.hides_actor()),
        };
        if old_or_unavailable {
            // Mastodon signs the replacement key with the previous one.
            app.db
                .update_actor_key(user, key_id, pem, KeySource::SignedRotation)
                .await?;
            return Ok(());
        }
        if let Ok((actor, _)) = &fetched
            && actor.key_id.as_deref() == Some(key_id)
            && same_key(&actor.public_key, pem)
        {
            app.db
                .update_actor_key(user, key_id, pem, KeySource::SignedRotation)
                .await?;
        }
    }
    let (actor, profile) = fetched?;
    super::discovery::cache_actor(app, &actor, &profile, user.snapshot(), KeySource::Profile)
        .await?;
    Ok(())
}
async fn modify(app: &App, user: &Actor, typ: &str, doc: &Value, raw: Option<&[u8]>) -> Result<()> {
    let o = &doc["object"];
    let Some(object) = id(o) else { return Ok(()) };
    let b = app.db.backend;
    let signer = app.system().await?;
    let mut tx = app.db.write().await?;
    if object == user.uri {
        if !app.db.lock_actor(&mut tx, user.id).await? {
            tx.rollback().await?;
            return app.db.close_evicted_actor(user).await;
        }
        let groups = app
            .db
            .retract_actor_announces(&mut tx, &app.cfg.server.origin, user.id, &user.uri, None)
            .await?;
        if let Some(bytes) = raw
            && !groups.is_empty()
        {
            app.db
                .enqueue_attested(&mut tx, signer.id, bytes, &groups, user)
                .await?;
        }
        app.db
            .record_actor_removal(&mut tx, &user.uri, user.id)
            .await?;
        execute(
            b,
            &mut tx,
            "delete from piyowa_actors where id=? and uri=?",
            &[user.id.into(), (&user.uri).into()],
        )
        .await?;
        tx.commit().await?;
        return Ok(());
    }
    if !app.db.lock_inbox_author(&mut tx, user).await? {
        tx.rollback().await?;
        return Ok(());
    }
    if typ == "Delete" {
        app.db.lock_sequence(&mut tx, "activities").await?;
    }
    let sql = format!(
        "select id,public_id,created,updated,polled from piyowa_activities where object_uri=? and author_id=? and activity_type='Create'{}",
        b.for_update()
    );
    let act = one(b, &mut tx, &sql, &[object.into(), user.id.into()]).await?;
    if typ == "Delete" {
        notices::revoke_replies(app, &mut tx, &signer, user.id, object).await?;
    }
    let Some(act) = act else {
        if typ == "Delete"
            && super::transport::identifier(object, false)
                .is_ok_and(|u| destination(&user.uri).is_ok_and(|actor| actor.host() == u.host()))
        {
            let key = deletion_key(&user.uri, object);
            if one(
                b,
                &mut tx,
                "select id from piyowa_activities where object_uri=?",
                &[(&key).into()],
            )
            .await?
            .is_none()
            {
                let id = next_id(b, &mut tx, "activities").await?;
                execute(b,&mut tx,"insert into piyowa_activities(id,author_id,activity_type,object_uri,public_id,groups_json,created,updated,polled)
                    values(?,?,'Delete',?,?,'[]',?,0,0)", &[id.into(),user.id.into(),(&key).into(),(&id.to_string()).into(),now().into()]).await?;
            }
        }
        tx.commit().await?;
        return Ok(());
    };
    let aid = number(&act, "id")?;
    let groups=rows(b,&mut tx,"select g.id,g.name from piyowa_groups g join piyowa_boosts s on s.group_id=g.id where s.activity_id=? order by g.id",&[aid.into()]).await?;
    if groups.is_empty() {
        tx.commit().await?;
        return Ok(());
    }
    let mut changed = typ == "Delete";
    if typ == "Delete" {
        for g in &groups {
            let gid = number(g, "id")?;
            let u = activitypub::undo(
                &app.cfg.group_uri(&string(g, "name")?),
                &string(&act, "public_id")?,
                number(&act, "created")?,
                &user.uri,
                object,
            );
            app.db.retract_announce(&mut tx, gid, &u, None).await?;
        }
        execute(
            b,
            &mut tx,
            "delete from piyowa_boosts where activity_id=?",
            &[aid.into()],
        )
        .await?;
        execute(
            b,
            &mut tx,
            "update piyowa_activities set groups_json='[]' where id=?",
            &[aid.into()],
        )
        .await?;
    } else {
        let edited = o["updated"]
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map_or(0, |v| revision(v.timestamp()));
        let mut poll = 0;
        if doc["published"].is_null()
            && values(&o["type"]).any(|v| v.as_str() == Some("Question"))
            && (o["oneOf"].is_array() || o["anyOf"].is_array())
        {
            poll = id(doc)
                .and_then(|s| s.rsplit_once("#updates/"))
                .and_then(|(_, n)| n.parse().ok())
                .map_or(0, revision);
        }
        if edited > number(&act, "updated")? {
            changed = true;
            execute(
                b,
                &mut tx,
                "update piyowa_activities set updated=? where id=?",
                &[edited.into(), aid.into()],
            )
            .await?;
            execute(
                b,
                &mut tx,
                "update piyowa_boosts set content=?,summary=? where activity_id=?",
                &[
                    (&plaintext(o)).into(),
                    activitypub::text_field(o, "summary", "summaryMap").into(),
                    aid.into(),
                ],
            )
            .await?;
        }
        if poll > number(&act, "polled")? {
            changed = true;
            execute(
                b,
                &mut tx,
                "update piyowa_activities set polled=? where id=?",
                &[poll.into(), aid.into()],
            )
            .await?;
        }
    }
    if changed && let Some(bytes) = raw {
        let groups = groups
            .iter()
            .map(|r| number(r, "id"))
            .collect::<Result<Vec<_>>>()?;
        app.db
            .enqueue_attested(&mut tx, signer.id, bytes, &groups, user)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}
pub(super) async fn apply(
    app: &App,
    user: &Actor,
    typ: &str,
    doc: &Value,
    raw: Option<&[u8]>,
) -> Result<()> {
    match typ {
        "Create" => create(app, user, doc).await,
        "Follow" => follow(app, user, doc, false).await,
        "Undo"
            if activity_type(&doc["object"]) == Some("Follow")
                && id(&doc["object"]["actor"]).is_none_or(|uri| uri == user.uri) =>
        {
            follow(app, user, &doc["object"], true).await
        }
        "Update" | "Delete" => modify(app, user, typ, doc, raw).await,
        "Move"
            if id(&doc["object"]) == Some(&user.uri)
                && id(&doc["target"]).is_some_and(|s| s != user.uri && destination(s).is_ok()) =>
        {
            let mut tx = app.db.write().await?;
            execute(
                app.db.backend,
                &mut tx,
                "delete from piyowa_follows where actor_id=?",
                &[user.id.into()],
            )
            .await?;
            tx.commit().await?;
            Ok(())
        }
        _ => Ok(()),
    }
}
