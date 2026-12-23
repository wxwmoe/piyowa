use super::{Temporary, client::Failure, notices, proof, transport::AddressError};
use crate::{
    activitypub::{AS, activity_type, id},
    http::App,
    model::{Db, execute, groups::Group, now, number, one, optional, rows, string},
};
use anyhow::{Context, Result, ensure};
use axum::http::StatusCode;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Row;
use tokio::{
    sync::watch,
    time::{Duration, sleep},
};

pub(super) struct Lease {
    db: Db,
    target: String,
    token: String,
    row: Option<i64>,
}
impl Lease {
    pub(super) async fn check(&self) -> Result<()> {
        let mut c = self.db.pool.acquire().await?;
        let t = now();
        let found = if let Some(row) = self.row {
            one(self.db.backend,&mut c,"select d.id from piyowa_deliveries d join piyowa_peers p on p.url=d.target where d.id=? and p.url=? and p.token=? and p.lease_until>? and not exists(select 1 from piyowa_blocked x where x.target=d.target)",&[row.into(),(&self.target).into(),(&self.token).into(),t.into()]).await?
        } else {
            one(self.db.backend,&mut c,"select target from piyowa_blocked where target=? and token=? and lease_until>? and restore_pending is null",&[(&self.target).into(),(&self.token).into(),t.into()]).await?
        };
        ensure!(found.is_some(), Temporary("outgoing lease expired"));
        Ok(())
    }
}

struct Delivery {
    lease: Lease,
    row: i64,
    job: i64,
    category: String,
    body: Vec<u8>,
    group: Group,
    retries: i64,
    proof: Option<String>,
}

async fn take(app: &App, category: &str) -> Result<Option<Delivery>> {
    let db = &app.db;
    let b = db.backend;
    let t = now();
    let previous = match category {
        "follow" => "",
        "notice" => "'follow'",
        "announce" => "'follow','notice'",
        "relay" => "'follow','notice','announce'",
        _ => anyhow::bail!("unknown delivery category"),
    };
    let mut select = String::from(
        "select d.id,d.job_id,d.target,d.retries from piyowa_deliveries d join piyowa_peers p on p.url=d.target where d.category=? and d.due<=? and p.retry_at<=? and p.lease_until<=? and not exists(select 1 from piyowa_blocked x where x.target=d.target)",
    );
    let mut params = vec![category.into(), t.into(), t.into(), t.into()];
    if !previous.is_empty() {
        select.push_str(&format!(" and not exists(select 1 from piyowa_deliveries h where h.target=d.target and h.category in ({previous}) and h.due<=?)"));
        params.push(t.into());
    }
    select.push_str(" order by d.due,d.id limit 1");
    let candidate = {
        let mut c = db.pool.acquire().await?;
        one(b, &mut c, &select, &params).await?
    };
    let Some(candidate) = candidate else {
        return Ok(None);
    };
    let target = string(&candidate, "target")?;
    let job = number(&candidate, "job_id")?;
    let row = number(&candidate, "id")?;
    let token = uuid::Uuid::new_v4().to_string();
    let mut tx = db.write().await?;
    db.lock_queue_for_worker(&mut tx).await?;
    let network = &app.cfg.network;
    let duration = 120.max(network.timeout_budget(network.doh.len() + 1));
    if execute(b,&mut tx,"update piyowa_peers set token=?,lease_until=? where url=? and lease_until<=? and retry_at<=? and not exists(select 1 from piyowa_blocked where target=?)",
        &[(&token).into(),t.saturating_add(duration).into(),(&target).into(),t.into(),t.into(),(&target).into()]).await?!=1 {
        tx.rollback().await?;return Ok(None)
    }
    let select = select
        .replace(" order by d.due,d.id limit 1", " and d.id=?")
        .replace("p.lease_until<=?", "p.token=?");
    params[3] = (&token).into();
    params.push(row.into());
    if one(b, &mut tx, &select, &params).await?.is_none() {
        tx.rollback().await?;
        return Ok(None);
    }
    let Some(job_row)=one(b,&mut tx,"select j.payload,j.group_id,r.digest from piyowa_jobs j left join piyowa_relay_proofs r on r.job_id=j.id where j.id=?",&[job.into()]).await? else {tx.rollback().await?;return Ok(None)};
    let group = Group::read(
        &one(
            b,
            &mut tx,
            "select * from piyowa_groups where id=?",
            &[number(&job_row, "group_id")?.into()],
        )
        .await?
        .context("missing delivery signer")?,
    )?;
    let item = Delivery {
        lease: Lease {
            db: db.clone(),
            target,
            token,
            row: Some(row),
        },
        row,
        job,
        category: category.to_owned(),
        body: job_row.try_get("payload")?,
        group,
        retries: number(&candidate, "retries")?,
        proof: optional(&job_row, "digest")?,
    };
    tx.commit().await?;
    Ok(Some(item))
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Outcome {
    Complete,
    Discard,
    Local,
    Failed,
    Unresolved,
    Blocked,
}
impl Outcome {
    fn status(code: StatusCode) -> Self {
        let n = code.as_u16();
        if code.is_success()
            || n == 501
            || (code.is_client_error() && !matches!(n, 401 | 404 | 405 | 408 | 410 | 429))
        {
            Self::Complete
        } else {
            Self::Failed
        }
    }
    fn error(e: &anyhow::Error) -> Self {
        if let Some(v) = e.downcast_ref::<AddressError>() {
            return match v {
                AddressError::Blocked => Self::Blocked,
                AddressError::Unresolved => Self::Unresolved,
            };
        }
        if e.is::<Temporary>()
            || e.is::<sqlx::Error>()
            || e.downcast_ref::<Failure>().is_some_and(|v| v.local)
        {
            Self::Local
        } else {
            Self::Failed
        }
    }
    fn backoff(self, age: i64, fails: i64) -> (i64, bool) {
        match self {
            Self::Blocked => (3600, age > 7200 && fails >= 3),
            Self::Unresolved => (
                if age < 172800 {
                    300
                } else if age < 604800 {
                    3600
                } else {
                    21600
                },
                age > 2592000 && fails >= 7,
            ),
            _ => (
                if age < 300 {
                    60
                } else if age < 1800 {
                    300
                } else if age < 7200 {
                    600
                } else {
                    900
                },
                age > 604800 && fails >= 7,
            ),
        }
    }
}
fn jitter(wait: i64) -> i64 {
    let n = uuid::Uuid::new_v4().as_u128();
    wait + i64::try_from(n % (1 + wait / 4) as u128).unwrap_or(0)
}
async fn relay_allowed(app: &App, item: &Delivery) -> Result<bool> {
    if item.category != "relay" {
        return Ok(true);
    }
    let hash = format!("{:x}", Sha256::digest(&item.body));
    if let Some(proven) = &item.proof {
        return Ok(proven == &hash);
    }
    let Ok(doc) = serde_json::from_slice::<Value>(&item.body) else {
        return Ok(false);
    };
    let local = app.cfg.group_uri(&item.group.name);
    if id(&doc["actor"]) == Some(&local) {
        return Ok(activity_type(&doc) == Some("Update") && id(&doc["object"]) == Some(&local));
    }
    if item.body.len() > app.cfg.federation.relay_limit_bytes
        || doc["signature"]["type"] != "RsaSignature2017"
    {
        return Ok(false);
    }
    let interpreted = proof::read(app, &doc, true).await?;
    let normalized = &interpreted.activity;
    if !matches!(activity_type(normalized), Some("Update" | "Delete")) {
        return Ok(false);
    }
    let Some(uri) = id(&normalized["actor"]) else {
        return Ok(false);
    };
    let Some(author) = app.db.actor(uri).await? else {
        return Ok(false);
    };
    if !interpreted
        .hashes
        .as_deref()
        .is_some_and(|h| proof::valid(&doc["signature"], h, &author))
    {
        return Ok(false);
    }
    let mut tx = app.db.write().await?;
    let b = app.db.backend;
    let present = one(
        b,
        &mut tx,
        &format!("select id from piyowa_jobs where id=?{}", b.for_update()),
        &[item.job.into()],
    )
    .await?;
    if present.is_some() {
        execute(
            b,
            &mut tx,
            &b.insert_ignore("piyowa_relay_proofs", "job_id,digest", "?,?", "job_id"),
            &[item.job.into(), (&hash).into()],
        )
        .await?;
    }
    tx.commit().await?;
    Ok(present.is_some())
}

async fn finish(item: &Delivery, result: Outcome) -> Result<()> {
    let db = &item.lease.db;
    let b = db.backend;
    let target = item.lease.target.as_str();
    let mut tx = db.write().await?;
    db.lock_queue_for_worker(&mut tx).await?;
    let job = one(
        b,
        &mut tx,
        &format!("select id from piyowa_jobs where id=?{}", b.for_update()),
        &[item.job.into()],
    )
    .await?;
    let t = now();
    let guard = format!(
        "select fails,fail_since from piyowa_peers where url=? and token=? and lease_until>?{}",
        b.for_update()
    );
    let Some(peer) = one(
        b,
        &mut tx,
        &guard,
        &[target.into(), (&item.lease.token).into(), t.into()],
    )
    .await?
    else {
        tx.rollback().await?;
        return Ok(());
    };
    let prior_fails = number(&peer, "fails")?;
    let since = number(&peer, "fail_since")?;
    if job.is_none()
        || one(
            b,
            &mut tx,
            "select id from piyowa_deliveries where id=? and job_id=? and target=?",
            &[item.row.into(), item.job.into(), target.into()],
        )
        .await?
        .is_none()
    {
        db.refresh_schedule(&mut tx, target, t, 0).await?;
        tx.commit().await?;
        return Ok(());
    }
    let mut remove = matches!(result, Outcome::Complete | Outcome::Discard);
    match result {
        Outcome::Complete => {
            execute(
                b,
                &mut tx,
                "update piyowa_peers set fails=0,fail_since=0,retry_at=0 where url=?",
                &[target.into()],
            )
            .await?;
        }
        Outcome::Discard => {}
        Outcome::Local => {
            execute(
                b,
                &mut tx,
                "update piyowa_deliveries set due=? where id=?",
                &[(t + 300).into(), item.row.into()],
            )
            .await?;
            execute(
                b,
                &mut tx,
                "update piyowa_peers set retry_at=? where url=?",
                &[(t + 300).into(), target.into()],
            )
            .await?;
        }
        failure => {
            let fails = prior_fails + 1;
            let began = if since == 0 { t } else { since };
            let (delay, block) = failure.backoff(t - began, fails);
            let due = t + jitter(delay);
            let retries = item.retries + i64::from(since == 0);
            execute(
                b,
                &mut tx,
                "update piyowa_peers set fails=?,fail_since=?,retry_at=? where url=?",
                &[fails.into(), began.into(), due.into(), target.into()],
            )
            .await?;
            if block {
                execute(
                    b,
                    &mut tx,
                    &b.insert_ignore(
                        "piyowa_blocked",
                        "target,created,check_at,checks,lease_until",
                        "?,?,?,0,0",
                        "target",
                    ),
                    &[target.into(), t.into(), (t + 86400).into()],
                )
                .await?;
            } else if retries >= 8 {
                remove = true
            } else {
                execute(
                    b,
                    &mut tx,
                    "update piyowa_deliveries set due=?,retries=? where id=?",
                    &[due.into(), retries.into(), item.row.into()],
                )
                .await?;
            }
        }
    }
    if remove {
        execute(
            b,
            &mut tx,
            "delete from piyowa_deliveries where id=?",
            &[item.row.into()],
        )
        .await?;
        execute(b,&mut tx,"delete from piyowa_jobs where id=? and not exists(select 1 from piyowa_deliveries where job_id=?)",&[item.job.into(),item.job.into()]).await?;
    }
    db.refresh_schedule(&mut tx, target, t, 0).await?;
    tx.commit().await?;
    tracing::debug!(job=item.job,delivery=item.row,result=?result,"delivery settled");
    Ok(())
}
async fn deliver(app: &App, item: Delivery) -> Result<()> {
    let result = match relay_allowed(app, &item).await {
        Ok(true) => match app
            .gateway
            .net
            .post(
                &item.lease.target,
                &item.group,
                &app.cfg,
                &item.body,
                &item.lease,
            )
            .await
        {
            Ok(s) => Outcome::status(s),
            Err(e) => Outcome::error(&e),
        },
        Ok(false) => Outcome::Discard,
        Err(e) if e.is::<Temporary>() || e.is::<sqlx::Error>() || e.is::<Failure>() => {
            Outcome::Local
        }
        Err(_) => Outcome::Discard,
    };
    for attempt in 0..4 {
        match finish(&item, result).await {
            Ok(()) => return Ok(()),
            Err(e) if attempt == 3 => return Err(e),
            Err(_) => sleep(Duration::from_millis(100 << attempt)).await,
        }
    }
    Ok(())
}

async fn lane(app: App, category: &'static str, mut stop: watch::Receiver<bool>) {
    while !*stop.borrow() {
        match take(&app, category).await {
            Ok(Some(item)) => {
                if let Err(error) = deliver(&app, item).await {
                    tracing::warn!(%error,category,"delivery could not finish");
                }
                continue;
            }
            Ok(None) => {}
            Err(error) => tracing::warn!(%error,category,"delivery claim failed"),
        }
        tokio::select! {_=sleep(Duration::from_secs(2))=>{},_=stop.changed()=>break}
    }
}
async fn claim_probe(app: &App) -> Result<Option<(Lease, i64)>> {
    let db = &app.db;
    let b = db.backend;
    let t = now();
    let mut tx = db.write().await?;
    let Some(r)=one(b,&mut tx,&format!("select target,checks from piyowa_blocked where restore_pending is null and check_at<=? and lease_until<=? order by check_at limit 1{}",b.for_update()),&[t.into(),t.into()]).await? else{tx.rollback().await?;return Ok(None)};
    let target = string(&r, "target")?;
    let token = uuid::Uuid::new_v4().to_string();
    execute(
        b,
        &mut tx,
        "update piyowa_blocked set token=?,lease_until=? where target=?",
        &[(&token).into(), (t + 300).into(), (&target).into()],
    )
    .await?;
    tx.commit().await?;
    Ok(Some((
        Lease {
            db: db.clone(),
            target,
            token,
            row: None,
        },
        number(&r, "checks")?,
    )))
}
async fn probe(app: &App, system: &Group) -> Result<()> {
    let Some((lease, checks)) = claim_probe(app).await? else {
        return Ok(());
    };
    let body = serde_json::to_vec(
        &json!({"@context":AS,"type":"Activity","actor":app.cfg.group_uri(&system.name)}),
    )?;
    let result = app
        .gateway
        .net
        .post(&lease.target, system, &app.cfg, &body, &lease)
        .await;
    let t = now();
    let b = app.db.backend;
    let mut tx = app.db.write().await?;
    let target = lease.target.as_str();
    let token = lease.token.as_str();
    match result {
        Ok(s)
            if s.is_success()
                || (s.is_client_error() && !matches!(s.as_u16(), 404 | 405 | 410)) =>
        {
            execute(b,&mut tx,"update piyowa_blocked set restore_pending=?,token=null,lease_until=0 where target=? and token=? and lease_until>?",&[t.into(),target.into(),token.into(),t.into()]).await?;
        }
        Err(e) if Outcome::error(&e) == Outcome::Local => {
            execute(b,&mut tx,"update piyowa_blocked set check_at=?,token=null,lease_until=0 where target=? and token=? and lease_until>?",&[(t+jitter(300)).into(),target.into(),token.into(),t.into()]).await?;
        }
        _ => {
            let checks = checks + 1;
            execute(b,&mut tx,"update piyowa_blocked set check_at=?,checks=?,token=null,lease_until=0 where target=? and token=? and lease_until>?",&[(t+jitter(86400*checks.min(7))).into(),checks.into(),target.into(),token.into(),t.into()]).await?;
        }
    }
    tx.commit().await?;
    Ok(())
}
async fn drain(app: &App) -> Result<bool> {
    let db = &app.db;
    let b = db.backend;
    let mut tx = db.write().await?;
    db.lock_sequence(&mut tx, "jobs").await?;
    let sql = format!(
        "select target,restore_pending from piyowa_blocked x where restore_pending is not null or exists(select 1 from piyowa_deliveries d where d.target=x.target) or exists(select 1 from piyowa_peers p where p.url=x.target) order by case when restore_pending is null then 1 else 0 end,created limit 1{}",
        b.for_update()
    );
    let Some(item) = one(b, &mut tx, &sql, &[]).await? else {
        tx.rollback().await?;
        return Ok(false);
    };
    let target = string(&item, "target")?;
    let restoring = item.try_get::<Option<i64>, _>("restore_pending")?.is_some();
    let batch = rows(
        b,
        &mut tx,
        "select id,job_id from piyowa_deliveries where target=? order by id limit 128",
        &[(&target).into()],
    )
    .await?;
    for row in &batch {
        let job = number(row, "job_id")?;
        execute(
            b,
            &mut tx,
            "delete from piyowa_deliveries where id=?",
            &[number(row, "id")?.into()],
        )
        .await?;
        execute(b,&mut tx,"delete from piyowa_jobs where id=? and not exists(select 1 from piyowa_deliveries where job_id=?)",&[job.into(),job.into()]).await?;
    }
    if batch.len() < 128 {
        execute(
            b,
            &mut tx,
            "delete from piyowa_peers where url=?",
            &[(&target).into()],
        )
        .await?;
        if restoring {
            execute(
                b,
                &mut tx,
                "delete from piyowa_blocked where target=?",
                &[(&target).into()],
            )
            .await?;
        }
    }
    tx.commit().await?;
    Ok(true)
}

async fn own_maintenance(db: &Db, owner: &str, now: i64) -> Result<bool> {
    let b = db.backend;
    let mut tx = db.write().await?;
    execute(
        b,
        &mut tx,
        &b.insert_ignore("piyowa_meta", "name,data", "'maintenance',''", "name"),
        &[],
    )
    .await?;
    let row = one(
        b,
        &mut tx,
        &format!(
            "select data from piyowa_meta where name='maintenance'{}",
            b.for_update()
        ),
        &[],
    )
    .await?
    .context("missing maintenance lease")?;
    let previous = string(&row, "data")?;
    if previous
        .split_once(' ')
        .is_some_and(|(token, until)| token != owner && until.parse::<i64>().is_ok_and(|t| t > now))
    {
        tx.commit().await?;
        return Ok(false);
    }
    let lease = format!("{owner} {}", now + 120);
    execute(
        b,
        &mut tx,
        "update piyowa_meta set data=? where name='maintenance'",
        &[(&lease).into()],
    )
    .await?;
    tx.commit().await?;
    Ok(true)
}
async fn maintenance(app: App, mut stop: watch::Receiver<bool>) {
    let mut cursor = 0;
    let mut next_notice = 0;
    let owner = uuid::Uuid::new_v4().to_string();
    while !*stop.borrow() {
        let result: Result<bool> = async {
            let t = now();
            if !own_maintenance(&app.db,&owner,t).await? {return Ok(false)}
            let system = app.system().await?;
            if t >= next_notice {
                app.db.expire_actor_lookups(t).await?;
                let more = notices::expire(&app, &system, &mut cursor).await?;
                next_notice = if more { t } else { t + 600 };
            }
            if app.cfg.delivery.probe > 0 {
                let due=app.db.count("select count(*) as n from piyowa_blocked where restore_pending is null and check_at<=? and lease_until<=?",&[t.into(),t.into()]).await?;
                let mut probes=tokio::task::JoinSet::new();
                for _ in 0..app.cfg.delivery.probe.min(due as usize){
                    let state=app.clone();let signer=system.clone();
                    probes.spawn(async move{probe(&state,&signer).await});
                }
                while let Some(result)=probes.join_next().await { result??; }
            }
            drain(&app).await
        }
        .await;
        let busy = match result {
            Ok(b) => b,
            Err(error) => {
                tracing::warn!(%error,"maintenance failed");
                false
            }
        };
        tokio::select! {_=sleep(Duration::from_secs(if busy{1}else{5}))=>{},_=stop.changed()=>break}
    }
    let release = async {
        let mut tx = app.db.write().await?;
        execute(
            app.db.backend,
            &mut tx,
            "delete from piyowa_meta where name='maintenance' and data like ?",
            &[format!("{owner} %").as_str().into()],
        )
        .await?;
        tx.commit().await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if let Err(error) = release {
        tracing::warn!(%error,"maintenance lease release failed");
    }
}

pub(crate) async fn run_worker(app: App, stop: watch::Receiver<bool>) -> Result<()> {
    let q = &app.cfg.delivery.concurrency;
    let mut set = tokio::task::JoinSet::new();
    set.spawn(maintenance(app.clone(), stop.clone()));
    for (category, count) in [
        ("follow", q.follow),
        ("notice", q.notice),
        ("announce", q.announce),
        ("relay", q.relay),
    ] {
        for _ in 0..count {
            set.spawn(lane(app.clone(), category, stop.clone()));
        }
    }
    while let Some(task) = set.join_next().await {
        task?
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn endpoint_outcomes_and_backoff() {
        for n in [202, 400, 403, 422, 501] {
            assert_eq!(
                Outcome::status(StatusCode::from_u16(n).unwrap()),
                Outcome::Complete
            );
        }
        for n in [301, 401, 404, 405, 408, 410, 429, 500] {
            assert_eq!(
                Outcome::status(StatusCode::from_u16(n).unwrap()),
                Outcome::Failed
            );
        }
        assert_eq!(Outcome::Failed.backoff(900, 2), (300, false));
        assert_eq!(Outcome::Unresolved.backoff(604801, 7), (21600, false));
        assert_eq!(Outcome::Blocked.backoff(7201, 3), (3600, true));
    }
}
