use super::{Db, actors::Actor, execute, next_id, now, number, one, optional, rows, string};
use crate::{
    activitypub::{self, AS, PUBLIC},
    config::{Config, valid_group},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{AnyConnection, Column, Row, TypeInfo, ValueRef, any::AnyRow};
use std::collections::BTreeSet;

pub(super) fn record(r: &AnyRow) -> Result<Value> {
    let mut out = json!({});
    for column in r.columns() {
        let k = column.name();
        let raw = r.try_get_raw(k)?;
        out[k] = if raw.is_null() {
            Value::Null
        } else {
            match raw.type_info().name() {
                "TEXT" | "BLOB" => string(r, k)?.into(),
                _ => number(r, k)?.into(),
            }
        };
    }
    Ok(out)
}
pub fn normalize_host(raw: &str) -> Result<String> {
    ensure!(
        !raw.is_empty()
            && !raw.contains(['@', '/', '?', '#', '\\'])
            && !raw.chars().any(char::is_whitespace),
        "expected a hostname"
    );
    let host = url::Host::parse(raw.trim_end_matches('.'))
        .context("invalid hostname")?
        .to_string();
    Ok(host.to_ascii_lowercase())
}
pub(super) fn matches_host(uri: &str, host: &str) -> bool {
    url::Url::parse(uri)
        .ok()
        .and_then(|u| {
            u.host_str()
                .map(|s| s.trim_end_matches('.').to_ascii_lowercase())
        })
        .is_some_and(|s| s == host)
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Ban {
    pub target: String,
    #[serde(rename = "type")]
    pub target_type: String,
    pub clubs: Vec<String>,
    pub reason: Option<String>,
}
impl Ban {
    pub fn read(r: &AnyRow) -> Result<Self> {
        Ok(Self {
            target: string(r, "target")?,
            target_type: string(r, "target_type")?,
            clubs: optional(r, "groups_json")?
                .map(|s| serde_json::from_str(&s))
                .transpose()?
                .unwrap_or_default(),
            reason: optional(r, "reason")?,
        })
    }
}
impl Db {
    pub async fn list_groups(
        &self,
        after: Option<i64>,
        before: Option<i64>,
        desc: bool,
        limit: i64,
    ) -> Result<Value> {
        ensure!(
            (1..=500).contains(&limit) && !(after.is_some() && before.is_some()),
            "invalid pagination"
        );
        let mut c = self.pool.acquire().await?;
        let mut args = Vec::new();
        let filter = if let Some(id) = after {
            args.push(id.into());
            "where id>?"
        } else if let Some(id) = before {
            args.push(id.into());
            "where id<?"
        } else {
            ""
        };
        let order = if desc { "desc" } else { "asc" };
        args.push((limit + 1).into());
        let mut items=rows(self.backend,&mut c,&format!("select id,name,nickname,created from piyowa_groups {filter} order by id {order} limit ?"),&args).await?.iter().map(record).collect::<Result<Vec<_>>>()?;
        let more = items.len() > limit as usize;
        items.truncate(limit as usize);
        Ok(json!({"items":items,"has_more":more}))
    }
    pub async fn publish(&self, cfg: &Config, name: &str) -> Result<Value> {
        let g = self
            .group(cfg, name, false)
            .await?
            .context("unknown group")?;
        let uri = cfg.group_uri(&g.name);
        let b = self.backend;
        let mut tx = self.write().await?;
        let r=one(b,&mut tx,"select count(*) as followers,count(distinct shared_inbox) as targets from piyowa_follows f join piyowa_actors a on a.id=f.actor_id where f.group_id=? and not exists(select 1 from piyowa_blocked p where p.target=a.shared_inbox)",&[g.id.into()]).await?.context("missing counts")?;
        let count = number(&r, "targets")?;
        let fid = format!("{uri}#updates/{}-{}", now(), uuid::Uuid::new_v4().simple());
        if count > 0 {
            let doc = json!({"@context":AS,"id":fid,"type":"Update","actor":uri,"to":[PUBLIC],"object":activitypub::actor(cfg,&g)});
            self.enqueue(
                &mut tx,
                g.id,
                "relay",
                &serde_json::to_vec(&doc)?,
                true,
                None,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(
            json!({"followers":number(&r,"followers")?,"targets":count,"queued":count>0,"activity":(count>0).then_some(fid)}),
        )
    }
    pub async fn find_user(&self, input: &str) -> Result<Actor> {
        let mut c = self.pool.acquire().await?;
        if input.starts_with("http://") || input.starts_with("https://") {
            return self
                .actor_on(&mut c, input)
                .await?
                .context("actor is not cached");
        }
        let handle = input.trim_start_matches('@');
        let result=rows(self.backend,&mut c,"select * from piyowa_actors where lower(handle)=lower(?) and confirmed>0 order by id limit 2",&[handle.into()]).await?;
        ensure!(result.len() <= 1, "ambiguous handle; use the actor URI");
        Actor::read(
            result
                .first()
                .context("handle is unconfirmed or unknown; use the actor URI")?,
        )
    }
    pub async fn follows_for(&self, user: &Actor) -> Result<Value> {
        let mut c = self.pool.acquire().await?;
        Ok(
            json!({"actor":user.uri,"groups":rows(self.backend,&mut c,"select g.name from piyowa_follows f join piyowa_groups g on f.group_id=g.id where f.actor_id=? order by g.lookup_name",&[user.id.into()]).await?.iter().map(|r|string(r,"name")).collect::<Result<Vec<_>>>()?}),
        )
    }
    pub async fn adjust_follow(
        &self,
        cfg: &Config,
        actor: &str,
        group: &str,
        add: bool,
    ) -> Result<Value> {
        let g = self
            .group(cfg, group, false)
            .await?
            .context("unknown group")?;
        let user = self.find_user(actor).await?;
        let b = self.backend;
        let mut tx = self.write().await?;
        ensure!(
            !g.name.eq_ignore_ascii_case(&cfg.groups.system_name),
            "expected a public group"
        );
        if add {
            self.lock_sequence(&mut tx, "follows").await?;
            ensure!(
                self.banned(&mut tx, &user, Some(&g.name)).await?.is_none(),
                "user is banned"
            );
            let fid = next_id(b, &mut tx, "follows").await?;
            execute(
                b,
                &mut tx,
                &b.insert_ignore(
                    "piyowa_follows",
                    "id,group_id,actor_id,created",
                    "?,?,?,?",
                    "group_id",
                ),
                &[fid.into(), g.id.into(), user.id.into(), now().into()],
            )
            .await?;
        } else {
            execute(
                b,
                &mut tx,
                "delete from piyowa_follows where group_id=? and actor_id=?",
                &[g.id.into(), user.id.into()],
            )
            .await?;
        }
        tx.commit().await?;
        Ok(json!({"actor":user.uri,"club":g.name,"following":add}))
    }
    pub async fn remove_users(
        &self,
        host: Option<&str>,
        user: Option<i64>,
        unused: bool,
        apply: bool,
    ) -> Result<Value> {
        let mut after = 0;
        let mut matched = 0;
        let mut deleted = 0;
        let mut dependent = [0_i64; 4];
        let b = self.backend;
        let host = host.map(normalize_host).transpose()?;
        let origin = if apply && !unused {
            let mut c = self.pool.acquire().await?;
            Some(string(
                &one(
                    b,
                    &mut c,
                    "select data from piyowa_meta where name='origin'",
                    &[],
                )
                .await?
                .context("missing origin")?,
                "data",
            )?)
        } else {
            None
        };
        let high = self
            .count("select coalesce(max(id),0) as n from piyowa_actors", &[])
            .await?;
        let unused_filter = if unused {
            " and not exists(select 1 from piyowa_follows f where f.actor_id=a.id) and not exists(select 1 from piyowa_activities x where x.author_id=a.id) and not exists(select 1 from piyowa_notices n where n.actor_id=a.id)"
        } else {
            ""
        };
        loop {
            let mut args = vec![after.into(), high.into()];
            let mut filter = String::from(unused_filter);
            if let Some(id) = user {
                filter.push_str(" and a.id=?");
                args.push(id.into());
            }
            let batch = {
                let mut c = self.pool.acquire().await?;
                rows(b,&mut c,&format!("select a.id,a.uri from piyowa_actors a where a.id>? and a.id<=?{filter} order by a.id limit 256"),&args).await?
            };
            let mut candidates = Vec::new();
            for r in &batch {
                after = number(r, "id")?;
                let uri = string(r, "uri")?;
                if host.as_ref().is_none_or(|h| matches_host(&uri, h)) {
                    candidates.push(after.into());
                }
            }
            if candidates.is_empty() {
                if batch.len() < 256 {
                    break;
                }
                continue;
            }
            let mut tx = if apply {
                self.write().await?
            } else {
                self.pool.begin().await?
            };
            let slots = vec!["?"; candidates.len()].join(",");
            if apply {
                rows(
                    b,
                    &mut tx,
                    &format!(
                        "select id from piyowa_actors where id in ({slots}) order by id{}",
                        b.for_update()
                    ),
                    &candidates,
                )
                .await?;
            }
            let current = rows(b,&mut tx,&format!("select a.id,a.uri,a.shared_inbox from piyowa_actors a where a.id in ({slots}){unused_filter} order by a.id"),&candidates).await?;
            let mut ids = Vec::new();
            for r in current {
                let id = number(&r, "id")?;
                let uri = string(&r, "uri")?;
                if let Some(origin) = &origin {
                    let shared = string(&r, "shared_inbox")?;
                    self.retract_actor_announces(&mut tx, origin, id, &uri, Some(&shared))
                        .await?;
                }
                if apply {
                    if unused {
                        self.forget_actor_keys(&mut tx, id).await?;
                    } else {
                        self.record_actor_removal(&mut tx, &uri, id).await?;
                    }
                }
                matched += 1;
                ids.push(super::Param::Int(id));
            }
            if !ids.is_empty() {
                let slots = vec!["?"; ids.len()].join(",");
                for (total, (table, key)) in dependent.iter_mut().zip([
                    ("follows", "actor_id"),
                    ("activities", "author_id"),
                    ("boosts", "actor_id"),
                    ("notices", "actor_id"),
                ]) {
                    let row = one(
                        b,
                        &mut tx,
                        &format!(
                            "select count(*) as n from piyowa_{table} where {key} in ({slots})"
                        ),
                        &ids,
                    )
                    .await?
                    .context("missing reference count")?;
                    *total += number(&row, "n")?;
                }
                if apply {
                    deleted += execute(
                        b,
                        &mut tx,
                        &format!("delete from piyowa_actors where id in ({slots})"),
                        &ids,
                    )
                    .await?;
                }
            }
            tx.commit().await?;
            if batch.len() < 256 {
                break;
            }
        }
        let [followers, activities, announces, notices] = dependent;
        Ok(
            json!({"users":matched,"matched":matched,"deleted":deleted,"preview":!apply,"followers":followers,"activities":activities,"announces":announces,"notices":notices}),
        )
    }
    pub async fn ban_target(&self, input: &str) -> Result<(String, String)> {
        if input.starts_with("http://") || input.starts_with("https://") {
            let u = url::Url::parse(input)?;
            ensure!(
                u.has_host() && u.username().is_empty() && u.password().is_none(),
                "invalid actor URI"
            );
            return Ok((input.into(), "actor".into()));
        }
        if input.contains('@') {
            return Ok((self.find_user(input).await?.uri, "actor".into()));
        }
        Ok((normalize_host(input)?, "host".into()))
    }
    pub async fn ban_list(
        &self,
        limit: i64,
        filter: Option<&str>,
        club: Option<&str>,
        cursor: &str,
    ) -> Result<Vec<Ban>> {
        ensure!((1..=500).contains(&limit), "limit must be 1..500");
        let mut after = cursor.to_owned();
        let mut result = Vec::new();
        let mut c = self.pool.acquire().await?;
        loop {
            let batch=rows(self.backend,&mut c,"select target,target_type,groups_json,reason from piyowa_bans where target>? order by target limit 256",&[(&after).into()]).await?;
            for r in &batch {
                let ban = Ban::read(r)?;
                after = ban.target.clone();
                if filter.is_none_or(|v| v == ban.target_type)
                    && club.is_none_or(|v| ban.clubs.iter().any(|c| c.eq_ignore_ascii_case(v)))
                {
                    result.push(ban);
                    if result.len() == limit as usize {
                        return Ok(result);
                    }
                }
            }
            if batch.len() < 256 {
                break;
            }
        }
        Ok(result)
    }
    pub async fn change_ban(&self, mut ban: Ban, remove: bool, apply: bool) -> Result<Value> {
        let b = self.backend;
        let mut tx = self.write().await?;
        if apply {
            self.lock_sequence(&mut tx, "follows").await?;
        }
        let mut requested = BTreeSet::new();
        for name in &ban.clubs {
            ensure!(valid_group(name), "invalid group");
            let group = self
                .group_on(&mut tx, name)
                .await?
                .context("unknown group")?;
            requested.insert(group.name);
        }
        let present = one(
            b,
            &mut tx,
            &format!(
                "select target,target_type,groups_json,reason from piyowa_bans where target=?{}",
                if apply { b.for_update() } else { "" }
            ),
            &[(&ban.target).into()],
        )
        .await?
        .as_ref()
        .map(Ban::read)
        .transpose()?;
        let mut scope = requested.clone();
        let mut delete = remove && scope.is_empty();
        if let Some(old) = present {
            if remove && !requested.is_empty() {
                ensure!(!old.clubs.is_empty(), "remove the site-wide ban explicitly");
                scope = old
                    .clubs
                    .into_iter()
                    .filter(|v| !requested.contains(v))
                    .collect();
                delete = scope.is_empty();
            } else if !remove {
                if old.clubs.is_empty() || scope.is_empty() {
                    scope.clear()
                } else {
                    scope.extend(old.clubs)
                }
            }
            if ban.reason.is_none() {
                ban.reason = old.reason;
            }
        } else if remove {
            delete = true;
        }
        ban.clubs = scope.into_iter().collect();
        let mut matched = 0_u64;
        let mut removed = 0;
        if apply {
            execute(
                b,
                &mut tx,
                "delete from piyowa_bans where target=?",
                &[(&ban.target).into()],
            )
            .await?;
            if !delete {
                let json = (!ban.clubs.is_empty())
                    .then(|| serde_json::to_string(&ban.clubs))
                    .transpose()?;
                execute(b,&mut tx,"insert into piyowa_bans(target,target_type,groups_json,reason,created) values(?,?,?,?,?)",&[(&ban.target).into(),(&ban.target_type).into(),json.as_deref().into(),ban.reason.as_deref().into(),now().into()]).await?;
            }
        }
        if !remove {
            let mut after = 0;
            loop {
                let batch=rows(b,&mut tx,"select f.id,a.uri,g.name from piyowa_follows f join piyowa_actors a on a.id=f.actor_id join piyowa_groups g on g.id=f.group_id where f.id>? order by f.id limit 256",&[after.into()]).await?;
                for r in &batch {
                    after = number(r, "id")?;
                    let uri = string(r, "uri")?;
                    if (uri == ban.target
                        || (ban.target_type == "host" && matches_host(&uri, &ban.target)))
                        && (ban.clubs.is_empty() || ban.clubs.contains(&string(r, "name")?))
                    {
                        matched += 1;
                        if apply {
                            removed += execute(
                                b,
                                &mut tx,
                                "delete from piyowa_follows where id=?",
                                &[after.into()],
                            )
                            .await?;
                        }
                    }
                }
                if batch.len() < 256 {
                    break;
                }
            }
        }
        tx.commit().await?;
        Ok(
            json!({"ban":ban,"removed":delete,"would_unfollow":matched,"unfollowed":removed,"preview":!apply}),
        )
    }
    pub(crate) async fn banned(
        &self,
        c: &mut AnyConnection,
        user: &Actor,
        name: Option<&str>,
    ) -> Result<Option<String>> {
        let u = url::Url::parse(&user.uri)?;
        let host = u
            .host_str()
            .unwrap_or("")
            .trim_end_matches('.')
            .to_ascii_lowercase();
        for r in rows(self.backend,c,"select target_type,groups_json from piyowa_bans where target=? or target=? order by target_type",&[(&user.uri).into(),(&host).into()]).await?{
            let Some(scope)=optional(&r,"groups_json")? else{return Ok(Some(format!("banned-{}",string(&r,"target_type")?)))};
            if let Some(name)=name && serde_json::from_str::<Vec<String>>(&scope)?.iter().any(|n|n.eq_ignore_ascii_case(name)){return Ok(Some("banned-club".into()))}
        }
        Ok(None)
    }
}
