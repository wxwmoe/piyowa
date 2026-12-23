use super::{Db, Param, execute, next_id, now, number, one, optional, rows, string};
use crate::config::{Config, valid_group};
use anyhow::{Context, Result, ensure};
use openssl::{pkey::PKey, rsa::Rsa};
use serde::Serialize;
use sqlx::{AnyConnection, any::AnyRow};

#[derive(Clone, Serialize)]
pub struct Group {
    pub id: i64,
    pub name: String,
    pub nickname: Option<String>,
    pub terms: Option<String>,
    pub summary: Option<String>,
    pub avatar: Option<String>,
    pub banner: Option<String>,
    pub public_key: String,
    #[serde(skip_serializing)]
    pub private_key: String,
    pub created: i64,
}
impl Group {
    pub fn read(r: &AnyRow) -> Result<Self> {
        Ok(Self {
            id: number(r, "id")?,
            name: string(r, "name")?,
            nickname: optional(r, "nickname")?,
            terms: optional(r, "terms")?,
            summary: optional(r, "summary")?,
            avatar: optional(r, "avatar")?,
            banner: optional(r, "banner")?,
            public_key: string(r, "public_key")?,
            private_key: string(r, "private_key")?,
            created: number(r, "created")?,
        })
    }
    pub fn display(&self, cfg: &Config) -> (String, String) {
        let mut map = cfg.profiles.substitutions.clone();
        if let Some(s) = &self.terms
            && let Ok(m) = serde_json::from_str::<std::collections::BTreeMap<String, String>>(s)
        {
            map.extend(m);
        }
        let render = |s: &str| {
            let mut v = s.to_owned();
            for (name, value) in &map {
                v = v.replace(name, value);
            }
            v.replace(":club_name:", &self.name)
                .replace(":local_domain:", cfg.authority())
        };
        let nick = self
            .nickname
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                if cfg.profiles.nickname.is_empty() {
                    self.name.clone()
                } else {
                    render(&cfg.profiles.nickname)
                }
            });
        let summary = self
            .summary
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| render(&cfg.profiles.summary));
        (nick, summary)
    }
}
pub fn keypair() -> Result<(String, String)> {
    let key = PKey::from_rsa(Rsa::generate(2048)?)?;
    Ok((
        String::from_utf8(key.public_key_to_pem()?)?,
        String::from_utf8(key.private_key_to_pem_pkcs8()?)?,
    ))
}
#[derive(Serialize)]
pub struct Entry {
    pub id: i64,
    pub name: String,
    pub actor: String,
    pub object: String,
    pub public_id: String,
    pub created: i64,
    pub published: i64,
    pub summary: Option<String>,
    pub content: String,
}
#[derive(Default, Clone, Copy)]
pub enum Page {
    #[default]
    First,
    Last,
    Before(i64, i64),
    After(i64, i64),
}
pub struct Entries {
    pub items: Vec<Entry>,
    pub newer: bool,
    pub older: bool,
}
impl Db {
    pub(super) async fn bind_identity(&self, cfg: &Config) -> Result<()> {
        let mut tx = self.write().await?;
        for (field, value) in [
            ("origin", cfg.server.origin.as_str()),
            ("system", cfg.groups.system_name.as_str()),
        ] {
            execute(
                self.backend,
                &mut tx,
                &self
                    .backend
                    .insert_ignore("piyowa_meta", "name,data", "?,?", "name"),
                &[field.into(), value.into()],
            )
            .await?;
            let r = one(
                self.backend,
                &mut tx,
                "select data from piyowa_meta where name=?",
                &[field.into()],
            )
            .await?
            .context("missing identity")?;
            ensure!(
                string(&r, "data")? == value,
                "configured {field} differs from the database identity"
            );
        }
        tx.commit().await?;
        Ok(())
    }
    pub async fn group_on(&self, c: &mut AnyConnection, name: &str) -> Result<Option<Group>> {
        if !valid_group(name) {
            return Ok(None);
        }
        one(
            self.backend,
            c,
            "select * from piyowa_groups where lookup_name=?",
            &[name.to_ascii_lowercase().as_str().into()],
        )
        .await?
        .as_ref()
        .map(Group::read)
        .transpose()
    }
    pub async fn group(&self, cfg: &Config, name: &str, create: bool) -> Result<Option<Group>> {
        if !valid_group(name) {
            return Ok(None);
        }
        {
            let mut c = self.pool.acquire().await?;
            if let Some(g) = self.group_on(&mut c, name).await? {
                return Ok(Some(g));
            }
        }
        let system = name.eq_ignore_ascii_case(&cfg.groups.system_name);
        if !create
            || (!system
                && (!cfg.groups.open_registration
                    || cfg
                        .groups
                        .reserved_names
                        .iter()
                        .any(|s| s.eq_ignore_ascii_case(name))))
        {
            return Ok(None);
        }
        static KEY_GENERATORS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
        let _slot = KEY_GENERATORS.acquire().await?;
        if !system
            && cfg.groups.create_limit_per_hour > 0
            && self
                .count(
                    "select count(*) as n from piyowa_groups where created>=?",
                    &[(now() - 3600).into()],
                )
                .await?
                >= i64::from(cfg.groups.create_limit_per_hour)
        {
            let mut c = self.pool.acquire().await?;
            return self.group_on(&mut c, name).await;
        }
        let (public, private) = tokio::task::spawn_blocking(keypair).await??;
        let mut tx = self.write().await?;
        let b = self.backend;
        let id = next_id(b, &mut tx, "groups").await?;
        if let Some(g) = self.group_on(&mut tx, name).await? {
            tx.rollback().await?;
            return Ok(Some(g));
        }
        if !system && cfg.groups.create_limit_per_hour > 0 {
            let total = one(
                b,
                &mut tx,
                "select count(*) as n from piyowa_groups where created>=?",
                &[(now() - 3600).into()],
            )
            .await?
            .context("group count missing")?;
            if number(&total, "n")? >= i64::from(cfg.groups.create_limit_per_hour) {
                tx.rollback().await?;
                return Ok(None);
            }
        }
        let name = if system {
            cfg.groups.system_name.as_str()
        } else {
            name
        };
        execute(b,&mut tx,"insert into piyowa_groups (id,name,lookup_name,public_key,private_key,created) values (?,?,?,?,?,?)",&[id.into(),name.into(),name.to_ascii_lowercase().as_str().into(),public.as_str().into(),private.as_str().into(),now().into()]).await?;
        let result = self.group_on(&mut tx, name).await?;
        tx.commit().await?;
        Ok(result)
    }
    pub async fn recent(&self, system: &str) -> Result<Vec<(String, Option<String>)>> {
        let mut c = self.pool.acquire().await?;
        rows(self.backend,&mut c,"select g.name,g.nickname,max(a.created) as latest from piyowa_boosts a join piyowa_groups g on g.id=a.group_id where a.created>=? and g.lookup_name<>? group by g.id,g.name,g.nickname order by latest desc,g.name limit 20",&[(now()-30*86400).into(),system.to_ascii_lowercase().as_str().into()]).await?.iter().map(|r|Ok((string(r,"name")?,optional(r,"nickname")?))).collect()
    }
    pub async fn entries(&self, group: i64, page: Page) -> Result<Entries> {
        let mut c = self.pool.acquire().await?;
        let mut args = vec![group.into()];
        let (filter, order) = match page {
            Page::First => ("", "desc"),
            Page::Last => ("", "asc"),
            Page::Before(t, id) => {
                args.extend([t.into(), t.into(), id.into()]);
                (" and (b.created<? or (b.created=? and b.id<?))", "desc")
            }
            Page::After(t, id) => {
                args.extend([t.into(), t.into(), id.into()]);
                (" and (b.created>? or (b.created=? and b.id>?))", "asc")
            }
        };
        let sql = format!(
            "select b.id,b.created,b.content,b.summary,a.created as published,a.public_id,a.object_uri,u.uri,
             case when u.confirmed>0 then u.handle else u.uri end as handle
             from piyowa_boosts b join piyowa_activities a on a.id=b.activity_id join piyowa_actors u on u.id=b.actor_id
             where b.group_id=?{filter} order by b.created {order},b.id {order} limit 21"
        );
        let mut items = rows(self.backend, &mut c, &sql, &args)
            .await?
            .iter()
            .map(|r| {
                Ok(Entry {
                    id: number(r, "id")?,
                    created: number(r, "created")?,
                    published: number(r, "published")?,
                    public_id: string(r, "public_id")?,
                    object: string(r, "object_uri")?,
                    actor: string(r, "uri")?,
                    name: string(r, "handle")?,
                    content: string(r, "content")?,
                    summary: optional(r, "summary")?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let more = items.len() > 20;
        items.truncate(20);
        let mut reverse = false;
        if matches!(page, Page::Before(..) | Page::After(..))
            && let Some(e) = items.first()
        {
            let op = if order == "asc" { "<" } else { ">" };
            let sql = format!(
                "select id from piyowa_boosts where group_id=? and (created{op}? or (created=? and id{op}?)) limit 1"
            );
            reverse = one(
                self.backend,
                &mut c,
                &sql,
                &[
                    group.into(),
                    e.created.into(),
                    e.created.into(),
                    e.id.into(),
                ],
            )
            .await?
            .is_some();
        }
        let (older, newer) = if order == "asc" {
            items.reverse();
            (reverse, more)
        } else {
            (more, reverse)
        };
        Ok(Entries {
            items,
            older,
            newer,
        })
    }
    pub async fn count(&self, sql: &str, args: &[Param<'_>]) -> Result<i64> {
        let mut c = self.pool.acquire().await?;
        number(
            &one(self.backend, &mut c, sql, args)
                .await?
                .context("missing count")?,
            "n",
        )
    }
    pub async fn status(&self) -> Result<serde_json::Value> {
        let mut v = serde_json::json!({"schema":super::backend::SCHEMA});
        for (key, table) in [
            ("clubs", "groups"),
            ("users", "actors"),
            ("followers", "follows"),
            ("tasks", "jobs"),
            ("queues", "deliveries"),
            ("endpoints", "peers"),
            ("blacklist", "blocked"),
            ("dns", "dns"),
        ] {
            v[key] = self
                .count(&format!("select count(*) as n from piyowa_{table}"), &[])
                .await?
                .into();
        }
        Ok(v)
    }
}
