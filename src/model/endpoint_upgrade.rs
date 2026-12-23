use super::{Backend, Db, Param, execute, now, number, one, rows, string};
use crate::activitypub::inbox_url;
use anyhow::{Context, Result};
use serde_json::{Value, json};
use sqlx::AnyConnection;

fn legacy_inbox(value: &str) -> Result<String> {
    let mut url = url::Url::parse(value)?;
    url.set_fragment(None);
    inbox_url(url.as_str())
}

impl Db {
    pub(super) async fn invalid_endpoint(
        &self,
        c: &mut AnyConnection,
        wxwclub: bool,
    ) -> Result<Option<Value>> {
        let columns = if wxwclub {
            [
                ("users", "uid", "inbox"),
                ("queues", "id", "target"),
                ("endpoints", "url", "url"),
                ("blacklist", "target", "target"),
            ]
        } else {
            [
                ("piyowa_actors", "id", "inbox"),
                ("piyowa_deliveries", "id", "target"),
                ("piyowa_peers", "url", "url"),
                ("piyowa_blocked", "target", "target"),
            ]
        };
        for (table, key, field) in columns {
            let mut cursor: Option<String> = None;
            loop {
                let filter = if cursor.is_some() {
                    format!("where {key}>?")
                } else {
                    String::new()
                };
                let param = match cursor.as_deref() {
                    Some(v) if key != field => Some(Param::Int(v.parse()?)),
                    other => other.map(Param::Text),
                };
                let batch = rows(self.backend,c,&format!("select {key} as row_key,{field} as url from {table} {filter} order by {key} limit 256"),param.as_slice()).await?;
                for row in &batch {
                    let row_key = if key == field {
                        string(row, "row_key")?
                    } else {
                        number(row, "row_key")?.to_string()
                    };
                    if legacy_inbox(&string(row, "url")?).is_err() {
                        return Ok(Some(
                            json!({"table":table,"column":field,"key":key,"value":row_key}),
                        ));
                    }
                    cursor = Some(row_key);
                }
                if batch.len() < 256 {
                    break;
                }
            }
        }
        Ok(None)
    }
    pub(super) async fn normalize_endpoints(&self, c: &mut AnyConnection) -> Result<()> {
        let b = self.backend;
        let mut after = 0;
        loop {
            let batch = rows(
                b,
                c,
                "select id,inbox,shared_inbox from piyowa_actors where id>? order by id limit 256",
                &[after.into()],
            )
            .await?;
            for row in &batch {
                after = number(row, "id")?;
                let personal = string(row, "inbox")?;
                let shared = string(row, "shared_inbox")?;
                let inbox = legacy_inbox(&personal)
                    .with_context(|| format!("invalid inbox for actor {after}"))?;
                let shared_inbox = legacy_inbox(&shared).unwrap_or_else(|_| inbox.clone());
                if inbox != personal || shared_inbox != shared {
                    execute(
                        b,
                        c,
                        "update piyowa_actors set inbox=?,shared_inbox=? where id=?",
                        &[(&inbox).into(), (&shared_inbox).into(), after.into()],
                    )
                    .await?;
                }
            }
            if batch.len() < 256 {
                break;
            }
        }
        for (table, key) in [("peers", "url"), ("blocked", "target")] {
            let mut cursor: Option<String> = None;
            loop {
                let filter = if cursor.is_some() {
                    format!("where {key}>?")
                } else {
                    String::new()
                };
                let args = cursor.iter().map(Into::into).collect::<Vec<_>>();
                let batch = rows(
                    b,
                    c,
                    &format!(
                        "select {key} as url from piyowa_{table} {filter} order by {key} limit 256"
                    ),
                    &args,
                )
                .await?;
                for row in &batch {
                    let old = string(row, "url")?;
                    let target = legacy_inbox(&old).with_context(|| {
                        format!("invalid delivery target in piyowa_{table}: {old}")
                    })?;
                    if old != target {
                        self.merge_endpoint(c, &old, &target).await?;
                    }
                    cursor = Some(old);
                }
                if batch.len() < 256 {
                    break;
                }
            }
        }
        let mut after = 0;
        loop {
            let batch = rows(
                b,
                c,
                "select id,target from piyowa_deliveries where id>? order by id limit 256",
                &[after.into()],
            )
            .await?;
            let mut changed = std::collections::BTreeMap::new();
            for row in &batch {
                after = number(row, "id")?;
                let old = string(row, "target")?;
                let target = legacy_inbox(&old)
                    .with_context(|| format!("invalid target for delivery {after}"))?;
                if old != target {
                    changed.insert(old, target);
                }
            }
            for (old, target) in changed {
                self.merge_endpoint(c, &old, &target).await?;
            }
            if batch.len() < 256 {
                break;
            }
        }
        Ok(())
    }
    async fn merge_endpoint(&self, c: &mut AnyConnection, old: &str, target: &str) -> Result<()> {
        let b = self.backend;
        let keys = [old.into(), target.into()];
        let exact = if b == Backend::Mysql {
            " and binary target=binary ?"
        } else {
            ""
        };
        let select = format!(
            "select id,job_id,due,retries from piyowa_deliveries where target=?{exact} order by id limit 256"
        );
        let mut args = vec![old.into()];
        if b == Backend::Mysql {
            args.push(old.into());
        }
        let mut has_deliveries = false;
        loop {
            let batch = rows(b, c, &select, &args).await?;
            for row in &batch {
                has_deliveries = true;
                let id = number(row, "id")?;
                if let Some(existing) = one(
                    b,
                    c,
                    "select id,due,retries from piyowa_deliveries where job_id=? and target=?",
                    &[number(row, "job_id")?.into(), target.into()],
                )
                .await?
                    && number(&existing, "id")? != id
                {
                    let due = number(row, "due")?.max(number(&existing, "due")?);
                    let retries = number(row, "retries")?.max(number(&existing, "retries")?);
                    execute(
                        b,
                        c,
                        "update piyowa_deliveries set due=?,retries=? where id=?",
                        &[due.into(), retries.into(), number(&existing, "id")?.into()],
                    )
                    .await?;
                    execute(
                        b,
                        c,
                        "delete from piyowa_deliveries where id=?",
                        &[id.into()],
                    )
                    .await?;
                } else {
                    execute(
                        b,
                        c,
                        "update piyowa_deliveries set target=? where id=?",
                        &[target.into(), id.into()],
                    )
                    .await?;
                }
            }
            if batch.len() < 256 {
                break;
            }
        }
        let blocked = one(b, c, "select count(*) as n, min(created) as created, max(check_at) as check_at, max(checks) as checks,
                case when count(*)=count(restore_pending) then min(restore_pending) end as restore_pending,
                max(lease_until) as lease_until from piyowa_blocked where target in (?,?)", &keys)
            .await?.context("missing blacklist aggregate")?;
        if number(&blocked, "n")? > 0 {
            execute(
                b,
                c,
                "delete from piyowa_blocked where target in (?,?)",
                &keys,
            )
            .await?;
            let pending = sqlx::Row::try_get::<Option<i64>, _>(&blocked, "restore_pending")?;
            execute(b, c, "insert into piyowa_blocked(target,created,check_at,checks,restore_pending,lease_until)
                    values(?,?,?,?,case when ?=1 then ? else null end,?)", &[
                target.into(), number(&blocked,"created")?.into(), number(&blocked,"check_at")?.into(),
                number(&blocked,"checks")?.into(), i64::from(pending.is_some()).into(),
                pending.unwrap_or_default().into(), number(&blocked,"lease_until")?.into(),
            ]).await?;
        }
        let peer = one(b, c, "select count(*) as n, coalesce(max(fails),0) as fails,
                coalesce(min(nullif(fail_since,0)),0) as fail_since, coalesce(max(retry_at),0) as retry_at,
                coalesce(min(nullif(idle_since,0)),0) as idle_since, coalesce(max(lease_until),0) as lease_until
                from piyowa_peers where url in (?,?)", &keys)
            .await?.context("missing endpoint aggregate")?;
        if number(&peer, "n")? > 0 || has_deliveries {
            execute(b, c, "delete from piyowa_peers where url in (?,?)", &keys).await?;
            execute(b, c, "insert into piyowa_peers(url,fails,fail_since,retry_at,idle_since,lease_until) values(?,?,?,?,?,0)",
                &[target.into(),number(&peer,"fails")?.into(),number(&peer,"fail_since")?.into(),
                  number(&peer,"retry_at")?.into(),number(&peer,"idle_since")?.into()]).await?;
            self.refresh_schedule(c, target, now(), number(&peer, "lease_until")?)
                .await?;
        }
        Ok(())
    }
}
