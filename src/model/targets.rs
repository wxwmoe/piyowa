use super::{
    Db,
    admin::{matches_host, normalize_host, record},
    execute, now, number, one, rows, string,
};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::collections::BTreeSet;

impl Db {
    async fn targets(&self, selector: &str, source: &str) -> Result<Vec<String>> {
        if selector.contains("://") {
            return Ok(vec![crate::activitypub::inbox_url(selector)?]);
        }
        let host = normalize_host(selector)?;
        let (table, column) = match source {
            "queue" => ("deliveries", "target"),
            "endpoint" => ("peers", "url"),
            "blacklist" => ("blocked", "target"),
            "actors" => ("actors", "shared_inbox"),
            _ => bail!("unknown target source"),
        };
        let mut cursor = String::new();
        let mut results = BTreeSet::new();
        let mut c = self.pool.acquire().await?;
        loop {
            let batch=rows(self.backend,&mut c,&format!("select distinct {column} as url from piyowa_{table} where {column}>? order by {column} limit 256"),&[(&cursor).into()]).await?;
            for r in &batch {
                cursor = string(r, "url")?;
                if matches_host(&cursor, &host) {
                    results.insert(cursor.clone());
                }
            }
            if batch.len() < 256 {
                break;
            }
        }
        Ok(results.into_iter().collect())
    }
    pub async fn host_report(&self, host: &str) -> Result<Value> {
        let host = normalize_host(host)?;
        let mut report = self.remove_users(Some(&host), None, false, false).await?;
        let mut queued = 0;
        for target in self.targets(&host, "queue").await? {
            queued += self
                .count(
                    "select count(*) as n from piyowa_deliveries where target=?",
                    &[(&target).into()],
                )
                .await?;
        }
        report["host"] = host.clone().into();
        report["queues"] = queued.into();
        report["endpoints"] = self.targets(&host, "endpoint").await?.len().into();
        report["blacklisted"] = self.targets(&host, "blacklist").await?.len().into();
        let mut c = self.pool.acquire().await?;
        report["banned"] = match one(
            self.backend,
            &mut c,
            "select groups_json from piyowa_bans where target=?",
            &[(&host).into()],
        )
        .await?
        {
            None => Value::Null,
            Some(r) => match super::optional(&r, "groups_json")? {
                None => "*".into(),
                Some(groups) => serde_json::from_str(&groups)?,
            },
        };
        if let Some(fields) = report.as_object_mut() {
            for field in ["matched", "deleted", "preview"] {
                fields.remove(field);
            }
        }
        Ok(report)
    }
    pub async fn target_report(&self, source: &str, target: &str) -> Result<Value> {
        let targets = self.targets(target, source).await?;
        let mut c = self.pool.acquire().await?;
        let mut out = Vec::new();
        for t in targets {
            let query = match source {
                "queue" => {
                    "select category,count(*) as total,min(due) as due from piyowa_deliveries where target=? group by category order by category"
                }
                "endpoint" => {
                    "select url,fails,fail_since,retry_at,next_at,follow_at,notice_at,announce_at,relay_at,idle_since,lease_until from piyowa_peers where url=?"
                }
                "blacklist" => {
                    "select target,created,check_at,checks,restore_pending,lease_until from piyowa_blocked where target=?"
                }
                _ => bail!("invalid target report"),
            };
            for r in rows(self.backend, &mut c, query, &[(&t).into()]).await? {
                let mut v = record(&r)?;
                v["target"] = t.clone().into();
                out.push(v);
            }
        }
        Ok(json!({"items":out}))
    }
    pub async fn purge(&self, target: &str, apply: bool) -> Result<Value> {
        let targets = self.targets(target, "queue").await?;
        let mut total = 0;
        let mut deleted = 0;
        let b = self.backend;
        for t in &targets {
            total += self
                .count(
                    "select count(*) as n from piyowa_deliveries where target=?",
                    &[t.into()],
                )
                .await?;
            if apply {
                loop {
                    let mut tx = self.write().await?;
                    self.lock_sequence(&mut tx, "jobs").await?;
                    let batch=rows(b,&mut tx,&format!("select id,job_id from piyowa_deliveries where target=? order by id limit 256{}",b.for_update()),&[t.into()]).await?;
                    for r in &batch {
                        let id = number(r, "id")?;
                        let job = number(r, "job_id")?;
                        deleted += execute(
                            b,
                            &mut tx,
                            "delete from piyowa_deliveries where id=?",
                            &[id.into()],
                        )
                        .await?;
                        execute(b,&mut tx,"delete from piyowa_jobs where id=? and not exists(select 1 from piyowa_deliveries where job_id=?)",&[job.into(),job.into()]).await?;
                    }
                    if batch.len() < 256 {
                        execute(b,&mut tx,"update piyowa_peers set next_at=null,follow_at=null,notice_at=null,announce_at=null,relay_at=null,idle_since=?,lease_until=0,token=null where url=? and not exists(select 1 from piyowa_deliveries where target=?)",&[now().into(),t.into(),t.into()]).await?;
                    }
                    tx.commit().await?;
                    if batch.len() < 256 {
                        break;
                    }
                }
            }
        }
        Ok(json!({"targets":targets,"matched":total,"deleted":deleted,"preview":!apply}))
    }
    pub async fn block_target(&self, target: &str, permanent: bool) -> Result<Value> {
        let targets = self
            .targets(target, if permanent { "actors" } else { "blacklist" })
            .await?;
        let mut changed = 0;
        let b = self.backend;
        for t in &targets {
            let mut tx = self.write().await?;
            if permanent {
                self.lock_sequence(&mut tx, "jobs").await?;
                execute(
                    b,
                    &mut tx,
                    &b.insert_ignore(
                        "piyowa_blocked",
                        "target,created,check_at,checks,lease_until",
                        "?,?,4111110000,0,0",
                        "target",
                    ),
                    &[t.into(), now().into()],
                )
                .await?;
                execute(b,&mut tx,"update piyowa_blocked set check_at=4111110000,restore_pending=null,token=null,lease_until=0 where target=?",&[t.into()]).await?;
                execute(
                    b,
                    &mut tx,
                    "update piyowa_peers set next_at=null,lease_until=0,token=null where url=?",
                    &[t.into()],
                )
                .await?;
                changed += 1;
            } else {
                changed += execute(
                    b,
                    &mut tx,
                    "update piyowa_blocked set check_at=?,token=null,lease_until=0 where target=?",
                    &[now().into(), t.into()],
                )
                .await?;
            }
            tx.commit().await?;
        }
        Ok(json!({"targets":targets,"updated":changed}))
    }
    pub async fn dns_report(&self, host: &str) -> Result<Value> {
        let host = normalize_host(host)?;
        let mut c = self.pool.acquire().await?;
        record(
            &one(
                self.backend,
                &mut c,
                "select host,ips,checked_at,lock_until from piyowa_dns where host=?",
                &[(&host).into()],
            )
            .await?
            .context("DNS entry is not cached")?,
        )
    }
}
