use super::{Backend, Db, Param, execute, next_id, now, number, one, rows, string};
use crate::{
    activitypub::{id, undo},
    config::Config,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use sqlx::AnyConnection;
use std::collections::BTreeSet;
pub(crate) struct Audience<'a> {
    pub groups: &'a [i64],
    pub direct: Option<&'a str>,
    pub exclude: Option<&'a str>,
}
impl Db {
    pub(crate) async fn lock_queue_for_worker(&self, c: &mut AnyConnection) -> Result<()> {
        let lock = match self.backend {
            Backend::Mysql => " lock in share mode",
            Backend::Postgres => " for share",
            Backend::Sqlite => return Ok(()),
        };
        one(
            self.backend,
            c,
            &format!("select value from piyowa_sequences where name='jobs'{lock}"),
            &[],
        )
        .await?
        .context("missing jobs sequence")?;
        Ok(())
    }
    pub(crate) async fn retract_announce(
        &self,
        c: &mut AnyConnection,
        group: i64,
        undo: &Value,
        direct: Option<&str>,
    ) -> Result<()> {
        self.lock_sequence(c, "jobs").await?;
        let original = id(&undo["object"]).context("missing original identity")?;
        let object = id(&undo["object"]["object"]).context("missing announced object")?;
        execute(self.backend,c,"delete from piyowa_jobs where group_id=? and category='announce' and activity_uri=? and object_uri=?",&[group.into(),original.into(),object.into()]).await?;
        self.enqueue(
            c,
            group,
            "announce",
            &serde_json::to_vec(undo)?,
            true,
            direct,
        )
        .await?;
        Ok(())
    }
    pub(crate) async fn retract_actor_announces(
        &self,
        c: &mut AnyConnection,
        origin: &str,
        actor: i64,
        uri: &str,
        direct: Option<&str>,
    ) -> Result<Vec<i64>> {
        let mut after = 0;
        let mut groups = BTreeSet::new();
        loop {
            let batch = rows(self.backend,c,"select s.id,s.group_id,g.name,a.public_id,a.created,a.object_uri from piyowa_boosts s join piyowa_activities a on a.id=s.activity_id join piyowa_groups g on g.id=s.group_id where s.actor_id=? and s.id>? order by s.id limit 128",&[actor.into(),after.into()]).await?;
            for row in &batch {
                after = number(row, "id")?;
                let gid = number(row, "group_id")?;
                groups.insert(gid);
                let message = undo(
                    &crate::config::group_uri(origin, &string(row, "name")?),
                    &string(row, "public_id")?,
                    number(row, "created")?,
                    uri,
                    &string(row, "object_uri")?,
                );
                self.retract_announce(c, gid, &message, direct).await?;
            }
            if batch.len() < 128 {
                break;
            }
        }
        Ok(groups.into_iter().collect())
    }
    pub(crate) async fn refresh_schedule(
        &self,
        c: &mut AnyConnection,
        target: &str,
        t: i64,
        lease_until: i64,
    ) -> Result<()> {
        let mut sql = String::from(
            "update piyowa_peers set token=null,lease_until=?,
             next_at=(select min(due) from piyowa_deliveries where target=? and not exists(select 1 from piyowa_blocked where target=?))",
        );
        let mut params = vec![lease_until.into(), target.into(), target.into()];
        for category in ["follow", "notice", "announce", "relay"] {
            sql.push_str(&format!(",{category}_at=(select min(due) from piyowa_deliveries where target=? and category='{category}')"));
            params.push(target.into());
        }
        sql.push_str(",idle_since=case when exists(select 1 from piyowa_deliveries where target=?) then 0 when idle_since=0 then ? else idle_since end where url=?");
        params.extend([target.into(), t.into(), target.into()]);
        execute(self.backend, c, &sql, &params).await?;
        Ok(())
    }
    pub async fn enqueue(
        &self,
        c: &mut AnyConnection,
        group: i64,
        category: &str,
        raw: &[u8],
        fanout: bool,
        direct: Option<&str>,
    ) -> Result<u64> {
        let group_ids = [group];
        let (_, count) = self
            .enqueue_for(
                c,
                group,
                category,
                raw,
                Audience {
                    groups: if fanout { &group_ids } else { &[] },
                    direct,
                    exclude: None,
                },
            )
            .await?;
        Ok(count)
    }
    pub(crate) async fn enqueue_attested(
        &self,
        c: &mut AnyConnection,
        signer: i64,
        raw: &[u8],
        groups: &[i64],
        author: &super::actors::Actor,
    ) -> Result<()> {
        use sha2::{Digest, Sha256};
        let (job, count) = self
            .enqueue_for(
                c,
                signer,
                "relay",
                raw,
                Audience {
                    groups,
                    direct: None,
                    exclude: Some(&author.shared),
                },
            )
            .await?;
        if count > 0 {
            let digest = format!("{:x}", Sha256::digest(raw));
            execute(
                self.backend,
                c,
                "insert into piyowa_relay_proofs(job_id,digest) values(?,?)",
                &[job.into(), (&digest).into()],
            )
            .await?;
        }
        Ok(())
    }
    async fn enqueue_for(
        &self,
        c: &mut AnyConnection,
        group: i64,
        category: &str,
        raw: &[u8],
        audience: Audience<'_>,
    ) -> Result<(i64, u64)> {
        let b = self.backend;
        let t = now();
        let due_field = match category {
            "follow" => "follow_at",
            "notice" => "notice_at",
            "announce" => "announce_at",
            "relay" => "relay_at",
            _ => anyhow::bail!("unknown delivery category"),
        };
        let doc: Value = serde_json::from_slice(raw)?;
        let job = next_id(b, c, "jobs").await?;
        execute(b,c,"insert into piyowa_jobs(id,group_id,category,payload,activity_uri,object_uri,created) values(?,?,?,?,?,?,?)",&[job.into(),group.into(),category.into(),raw.into(),id(&doc).into(),id(&doc["object"]).into(),t.into()]).await?;
        let mut after = String::new();
        let mut queued = 0;
        let direct = audience
            .direct
            .filter(|s| !s.is_empty())
            .map(crate::activitypub::inbox_url)
            .transpose()?;
        let exclude = audience
            .exclude
            .map(crate::activitypub::inbox_url)
            .transpose()?;
        let mut extra = direct.as_deref();
        let placeholders = vec!["?"; audience.groups.len()].join(",");
        let followers = format!(
            "select distinct a.shared_inbox from piyowa_follows f join piyowa_actors a on a.id=f.actor_id where f.group_id in ({placeholders}) and a.shared_inbox>? order by a.shared_inbox limit 128"
        );
        loop {
            let mut targets = BTreeSet::new();
            if !audience.groups.is_empty() {
                let mut args: Vec<_> = audience.groups.iter().map(|id| Param::Int(*id)).collect();
                args.push((&after).into());
                for r in rows(b, c, &followers, &args).await? {
                    targets.insert(string(&r, "shared_inbox")?);
                }
            }
            let more = targets.len() == 128;
            if let Some(last) = targets.last() {
                after = last.clone();
            }
            if let Some(s) = extra
                && (!more || s <= after.as_str())
            {
                targets.insert(s.to_owned());
                extra = None;
            }
            for target in targets {
                if exclude.as_deref() == Some(target.as_str()) {
                    continue;
                }
                if one(
                    b,
                    c,
                    "select target from piyowa_blocked where target=?",
                    &[(&target).into()],
                )
                .await?
                .is_some()
                {
                    continue;
                }
                let row = next_id(b, c, "deliveries").await?;
                execute(b,c,"insert into piyowa_deliveries(id,job_id,category,target,due,retries) values(?,?,?,?,?,0)",&[row.into(),job.into(),category.into(),(&target).into(),t.into()]).await?;
                queued += 1;
                execute(
                    b,
                    c,
                    &b.insert_ignore(
                        "piyowa_peers",
                        "url,fails,fail_since,retry_at,idle_since,lease_until",
                        "?,0,0,0,0,0",
                        "url",
                    ),
                    &[(&target).into()],
                )
                .await?;
                let sql = format!(
                    "update piyowa_peers set idle_since=0,next_at=case when next_at is null or next_at>? then ? else next_at end,{due_field}=case when {due_field} is null or {due_field}>? then ? else {due_field} end where url=?"
                );
                execute(
                    b,
                    c,
                    &sql,
                    &[t.into(), t.into(), t.into(), t.into(), (&target).into()],
                )
                .await?;
            }
            if !more {
                break;
            }
        }
        if queued == 0 {
            execute(b, c, "delete from piyowa_jobs where id=?", &[job.into()]).await?;
        }
        Ok((job, queued))
    }
    pub async fn withdraw(
        &self,
        cfg: &Config,
        name: &str,
        object: &str,
        apply: bool,
    ) -> Result<Value> {
        let url = url::Url::parse(object)?;
        ensure!(
            matches!(url.scheme(), "http" | "https") && url.has_host(),
            "invalid object URL"
        );
        let g = self
            .group(cfg, name, false)
            .await?
            .context("unknown group")?;
        ensure!(
            !g.name.eq_ignore_ascii_case(&cfg.groups.system_name),
            "expected a public group"
        );
        let b = self.backend;
        let mut tx = if apply {
            self.write().await?
        } else {
            self.pool.begin().await?
        };
        let owner = !apply || one(b,&mut tx,&format!("select id from piyowa_actors where id=(select author_id from piyowa_activities where activity_type='Create' and object_uri=?){}", b.for_update()), &[object.into()]).await?.is_some();
        let select = format!(
            "select a.id,a.public_id,a.created,u.uri,u.shared_inbox from piyowa_activities a join piyowa_actors u on a.author_id=u.id join piyowa_boosts s on s.activity_id=a.id where a.activity_type='Create' and a.object_uri=? and s.group_id=?{}",
            if apply { b.for_update() } else { "" }
        );
        let a = if owner {
            one(b, &mut tx, &select, &[object.into(), g.id.into()]).await?
        } else {
            None
        };
        let mut result = json!({"club":g.name,"object":object,"preview":!apply,"matched":a.is_some(),"withdrawn":false});
        if let Some(a) = a
            && apply
        {
            let aid = number(&a, "id")?;
            let undo = undo(
                &cfg.group_uri(&g.name),
                &string(&a, "public_id")?,
                number(&a, "created")?,
                &string(&a, "uri")?,
                object,
            );
            let target = string(&a, "shared_inbox")?;
            self.retract_announce(&mut tx, g.id, &undo, Some(&target))
                .await?;
            execute(
                b,
                &mut tx,
                "delete from piyowa_boosts where activity_id=? and group_id=?",
                &[aid.into(), g.id.into()],
            )
            .await?;
            let remaining=rows(b,&mut tx,"select g.name from piyowa_boosts s join piyowa_groups g on g.id=s.group_id where s.activity_id=? order by s.id",&[aid.into()]).await?.iter().map(|r|string(r,"name")).collect::<Result<Vec<_>>>()?;
            execute(
                b,
                &mut tx,
                "update piyowa_activities set groups_json=? where id=?",
                &[(&serde_json::to_string(&remaining)?).into(), aid.into()],
            )
            .await?;
            result["withdrawn"] = true.into();
        }
        tx.commit().await?;
        Ok(result)
    }
    pub async fn check_identity(&self, cfg: &Config) -> Result<()> {
        let mut c = self.pool.acquire().await?;
        self.check_identity_on(&mut c, cfg, true).await
    }
    pub(super) async fn check_identity_on(
        &self,
        c: &mut AnyConnection,
        cfg: &Config,
        required: bool,
    ) -> Result<()> {
        for (name, val) in [
            ("origin", &cfg.server.origin),
            ("system", &cfg.groups.system_name),
        ] {
            let row = one(
                self.backend,
                c,
                "select data from piyowa_meta where name=?",
                &[name.into()],
            )
            .await?;
            if let Some(row) = row {
                ensure!(
                    string(&row, "data")? == *val,
                    "configured {name} differs from the database identity"
                );
            } else {
                ensure!(!required, "database identity is missing");
            }
        }
        Ok(())
    }
    pub async fn group_names(&self) -> Result<Vec<String>> {
        let mut c = self.pool.acquire().await?;
        rows(
            self.backend,
            &mut c,
            "select name from piyowa_groups order by lookup_name",
            &[],
        )
        .await?
        .iter()
        .map(|r| string(r, "name"))
        .collect()
    }
    pub async fn set_group(
        &self,
        cfg: &Config,
        name: &str,
        field: &str,
        value: Option<&str>,
    ) -> Result<Value> {
        let col = match field {
            "nickname" => "nickname",
            "infoname" => "terms",
            "summary" => "summary",
            "avatar" => "avatar",
            "banner" => "banner",
            _ => anyhow::bail!("unknown profile field"),
        };
        if let Some(value) = value {
            if field == "nickname" {
                ensure!(
                    value.chars().count() <= 30,
                    "nickname exceeds 30 characters"
                );
            }
            if field == "infoname" {
                serde_json::from_str::<std::collections::BTreeMap<String, String>>(value)?;
            }
            if matches!(field, "avatar" | "banner") {
                let u = url::Url::parse(value)?;
                ensure!(
                    value.len() <= 255
                        && matches!(u.scheme(), "https" | "http")
                        && u.has_host()
                        && u.username().is_empty()
                        && u.password().is_none(),
                    "invalid profile image URL"
                );
            }
        }
        let g = self
            .group(cfg, name, false)
            .await?
            .context("unknown group")?;
        let mut tx = self.write().await?;
        execute(
            self.backend,
            &mut tx,
            &format!("update piyowa_groups set {col}=? where id=?"),
            &[Param::from(value), g.id.into()],
        )
        .await?;
        tx.commit().await?;
        Ok(json!({"club":g.name,"field":field,"value":value}))
    }
}
