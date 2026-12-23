use super::transport::destination;
use crate::{
    activitypub::{AS, instant},
    config::Rule,
    http::App,
    i18n::{Language, notice_text},
    model::{
        actors::Actor, execute, groups::Group, next_id, now, number, one, optional, rows, string,
    },
};
use anyhow::{Context, Result};
use serde_json::json;
use sqlx::AnyConnection;

pub(super) struct Notice<'a> {
    pub code: &'a str,
    pub group: &'a str,
    pub rule: Option<&'a Rule>,
    pub reply: Option<&'a str>,
    pub language: Language,
}

fn endpoint<'a>(personal: &'a str, shared: &'a str) -> Option<&'a str> {
    [personal, shared]
        .into_iter()
        .find(|s| destination(s).is_ok_and(|u| u.fragment().is_none()))
}

pub(super) async fn send(
    app: &App,
    c: &mut AnyConnection,
    system: &Group,
    user: &Actor,
    notice: Notice<'_>,
) -> Result<bool> {
    let cfg = &app.cfg;
    if !cfg.notices.enabled || cfg.notices.limit_per_user_24h == 0 {
        return Ok(false);
    }
    let Some(inbox) = endpoint(&user.inbox, &user.shared) else {
        return Ok(false);
    };
    let b = app.db.backend;
    let t = now();
    if one(
        b,
        c,
        &format!("select id from piyowa_actors where id=?{}", b.for_update()),
        &[user.id.into()],
    )
    .await?
    .is_none()
    {
        return Ok(false);
    }
    let r = one(
        b,
        c,
        "select count(*) as n from piyowa_notices where actor_id=? and created>=?",
        &[user.id.into(), (t - 86400).into()],
    )
    .await?
    .context("missing notice count")?;
    if number(&r, "n")? >= i64::from(cfg.notices.limit_per_user_24h) {
        return Ok(false);
    }
    if notice.reply.is_none() && one(b,c,"select id from piyowa_notices where actor_id=? and notice_type=? and created>? limit 1",&[user.id.into(),notice.code.into(),(t-3600).into()]).await?.is_some() { return Ok(false) }
    let id = next_id(b, c, "notices").await?;
    let signer = cfg.group_uri(&system.name);
    let note = format!("{signer}/notice/{id}");
    let time = instant(t);
    let text = notice_text(notice.language, notice.code, notice.group, notice.rule)?;
    let name = if user.confirmed {
        format!("@{}", user.handle)
    } else {
        user.uri.clone()
    };
    let content = format!(
        "<p><a href=\"{}\" class=\"u-url mention\">{}</a> {}</p>",
        html_escape::encode_double_quoted_attribute(&user.uri),
        html_escape::encode_text(&name),
        html_escape::encode_text(&text)
    );
    let body = json!({"@context":AS,"id":format!("{note}/create"),"type":"Create","actor":signer,"published":time,"to":[user.uri],"cc":[],
        "object":{"id":note,"type":"Note","attributedTo":signer,"inReplyTo":notice.reply,"published":time,"content":content,"contentMap":{(notice.language.tag):content},
        "to":[user.uri],"cc":[],"tag":[{"type":"Mention","href":user.uri,"name":name}]}});
    if app
        .db
        .enqueue(
            c,
            system.id,
            "notice",
            &serde_json::to_vec(&body)?,
            false,
            Some(inbox),
        )
        .await?
        == 0
    {
        return Ok(false);
    }
    execute(b,c,"insert into piyowa_notices(id,actor_id,notice_type,note,object_uri,created) values(?,?,?,?,?,?)",
        &[id.into(),user.id.into(),notice.code.into(),(&note).into(),notice.reply.into(),t.into()]).await?;
    Ok(true)
}

async fn revoke(app: &App, c: &mut AnyConnection, system: &Group, id: i64) -> Result<()> {
    let b = app.db.backend;
    let sql = format!(
        "select n.note,a.uri,a.inbox,a.shared_inbox from piyowa_notices n join piyowa_actors a on a.id=n.actor_id where n.id=?{}",
        b.for_update()
    );
    let Some(row) = one(b, c, &sql, &[id.into()]).await? else {
        return Ok(());
    };
    let Some(note) = optional(&row, "note")? else {
        return Ok(());
    };
    let personal = string(&row, "inbox")?;
    let shared = string(&row, "shared_inbox")?;
    let Some(target) = endpoint(&personal, &shared) else {
        return Ok(());
    };
    let body = json!({"@context":AS,"id":format!("{note}/delete"),"type":"Delete","actor":app.cfg.group_uri(&system.name),"to":[string(&row,"uri")?],"object":{"id":note,"type":"Tombstone","atomUri":note}});
    if app
        .db
        .enqueue(
            c,
            system.id,
            "notice",
            &serde_json::to_vec(&body)?,
            false,
            Some(target),
        )
        .await?
        > 0
    {
        execute(
            b,
            c,
            "update piyowa_notices set note=null where id=?",
            &[id.into()],
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn revoke_replies(
    app: &App,
    c: &mut AnyConnection,
    system: &Group,
    user: i64,
    object: &str,
) -> Result<()> {
    let mut cursor = 0;
    loop {
        let batch=rows(app.db.backend,c,"select id from piyowa_notices where actor_id=? and object_uri=? and note is not null and id>? order by id limit 64",&[user.into(),object.into(),cursor.into()]).await?;
        for row in &batch {
            cursor = number(row, "id")?;
            revoke(app, c, system, cursor).await?;
        }
        if batch.len() < 64 {
            return Ok(());
        }
    }
}

pub(super) async fn expire(app: &App, system: &Group, cursor: &mut i64) -> Result<bool> {
    if app.cfg.notices.retention_days == 0 {
        return Ok(false);
    }
    let cutoff = now() - 86400 * i64::from(app.cfg.notices.retention_days);
    let b = app.db.backend;
    let batch = {
        let mut c = app.db.pool.acquire().await?;
        rows(
            b,
            &mut c,
            "select id,actor_id from piyowa_notices where created<=? and id>? order by id limit 20",
            &[cutoff.into(), (*cursor).into()],
        )
        .await?
    };
    let mut last = *cursor;
    for row in &batch {
        last = number(row, "id")?;
        let mut tx = app.db.write().await?;
        if !app.db.lock_actor(&mut tx, number(row, "actor_id")?).await? {
            tx.rollback().await?;
            continue;
        }
        revoke(app, &mut tx, system, last).await?;
        execute(
            b,
            &mut tx,
            "delete from piyowa_notices where id=? and note is null",
            &[last.into()],
        )
        .await?;
        tx.commit().await?;
    }
    let more = batch.len() == 20;
    *cursor = if more { last } else { 0 };
    Ok(more)
}
