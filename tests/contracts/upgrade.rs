use super::support::{ORIGIN, Site, get};
use anyhow::{Context, Result};
use piyowa::model::groups::keypair;
use serde_json::{Value, json};

const SCHEMA_7: &str = include_str!("../fixtures/wxwclub/schema-7.sql");
const SCHEMA_8_CHANGES: &str = include_str!("../fixtures/wxwclub/schema-8-changes.sql");
const AUTHOR: &str = "https://remote.example/users/alice";
const ASCII_OBJECT_COLUMN: &str =
    "varchar(255) character set ascii collate ascii_general_ci not null";
const TARGET: &str = "https://remote.example/inbox";
const LEGACY_TARGET: &str = " \tHTTPS://REMOTE.example:443/inbox#old ";

async fn seed(
    site: &Site,
    public_key: &str,
    private_key: &str,
    object: &str,
    payload: &str,
) -> Result<()> {
    let pool = &site.db.pool;
    for (cid, name) in [(3, "Board"), (9, "birds")] {
        sqlx::query("insert into clubs(cid,name,public_key,private_key,timestamp) values(?,?,?,?,1700000000)")
            .bind(cid).bind(name).bind(public_key).bind(private_key).execute(pool).await?;
    }
    sqlx::query("alter table clubs auto_increment=181")
        .execute(pool)
        .await?;
    sqlx::query("insert into users(uid,name,actor,inbox,shared_inbox,public_key,timestamp) values(5,'alice@remote.example',?,?,?,?,1700000000)")
        .bind(AUTHOR).bind(TARGET).bind(LEGACY_TARGET).bind(public_key).execute(pool).await?;
    sqlx::query("insert into activities(id,uid,type,clubs,object,timestamp) values(42,5,'Create','[\"Board\",\"birds\"]',?,1700000000)")
        .bind(object).execute(pool).await?;
    sqlx::raw_sql("insert into followers(id,cid,uid,timestamp) values(12,3,5,1700000000),(19,9,5,1700000000);
        insert into announces(id,cid,uid,activity,content,timestamp) values(78,3,5,42,'旧帖',1700000000),(79,9,5,42,'旧帖',1700000000);").execute(pool).await?;
    sqlx::query(
        "insert into tasks(tid,cid,type,jsonld,timestamp) values(52,3,'announce',?,1700000000)",
    )
    .bind(payload)
    .execute(pool)
    .await?;
    sqlx::query("insert into queues(id,tid,type,target,due_at,retries) values(40,52,'announce',?,1800000000,3)").bind(TARGET).execute(pool).await?;
    sqlx::query("insert into queues(id,tid,type,target,due_at,retries) values(41,52,'announce',?,1700000000,1)").bind(LEGACY_TARGET).execute(pool).await?;
    sqlx::query("insert into endpoints(url,fails,fail_since,retry_at,lease_until,lease_token) values(?,2,1700000000,1800000000,1900000000,unhex('11223344556677889900aabbccddeeff'))")
        .bind(TARGET).execute(pool).await?;
    Ok(())
}

async fn source_version(site: &Site) -> Result<String> {
    Ok(
        sqlx::query_scalar("select value from meta where name='schema'")
            .fetch_one(&site.db.pool)
            .await?,
    )
}

async fn check_pending_deletion(site: &Site, version: u8) -> Result<()> {
    let gone = "https://remote.example/users/gone";
    let (actor, object) = if version == 7 {
        (json!({"id":gone}), json!(gone))
    } else {
        (json!(gone), json!({"type":"Tombstone","id":gone}))
    };
    let doc = json!({"type":"Delete","actor":actor,"object":object});
    let pool = &site.db.pool;
    sqlx::query("insert into tasks(tid,cid,type,jsonld,timestamp) values(70,3,'relay',?,100)")
        .bind(doc.to_string())
        .execute(pool)
        .await?;
    sqlx::query("insert into queues(id,tid,type,target,due_at) values(61,70,'relay',?,100),(62,70,'relay','https://second.example/inbox',100)")
        .bind(TARGET).execute(pool).await?;
    let preview = site.cli_output(&["migrate", "wxwclub", "--check"]).await?;
    assert!(!preview.status.success());
    let report: Value = serde_json::from_slice(&preview.stdout)?;
    assert_eq!(report["state"], "blocked");
    assert_eq!(
        report["unverifiable_actor_deletes"],
        json!({"jobs":1,"deliveries":2,"targets":2,"first_job":70})
    );
    let apply = site.cli_output(&["migrate", "wxwclub", "--apply"]).await?;
    assert!(!apply.status.success());
    assert!(String::from_utf8_lossy(&apply.stderr).contains("without author keys"));
    assert_eq!(source_version(site).await?, version.to_string());
    let mut c = pool.acquire().await?;
    assert!(!site.db.has_table(&mut c, "piyowa_meta").await?);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("select count(*) from queues where tid=70")
            .fetch_one(&mut *c)
            .await?,
        2
    );
    sqlx::query("delete from queues where tid=70")
        .execute(&mut *c)
        .await?;
    let checked = site.cli(&["migrate", "wxwclub", "--check"]).await?;
    assert_eq!(checked["unverifiable_actor_deletes"]["jobs"], 0);
    sqlx::query("delete from tasks where tid=70")
        .execute(&mut *c)
        .await?;
    Ok(())
}

pub async fn resume(site: Site) -> Result<()> {
    let pool = &site.db.pool;
    sqlx::raw_sql(SCHEMA_7).execute(pool).await?;
    sqlx::raw_sql(SCHEMA_8_CHANGES).execute(pool).await?;
    let (key, _) = keypair()?;
    let mut insert = sqlx::QueryBuilder::new(
        "insert into users(uid,name,actor,inbox,shared_inbox,public_key,timestamp) ",
    );
    insert.push_values(1..=300, |mut row, id| {
        row.push_bind(id)
            .push_bind(format!("user{id}@remote.example"))
            .push_bind(format!("https://remote.example/users/{id}"))
            .push_bind(TARGET)
            .push_bind(TARGET)
            .push_bind(&key)
            .push_bind(1700000000);
    });
    insert.build().execute(pool).await?;
    sqlx::query("update users set inbox='unusable' where uid=300")
        .execute(pool)
        .await?;
    let preflight = site.cli_output(&["migrate", "wxwclub", "--check"]).await?;
    assert!(!preflight.status.success());
    let report: Value = serde_json::from_slice(&preflight.stdout)?;
    assert_eq!(report["state"], "blocked");
    assert_eq!(
        report["invalid_endpoint"],
        json!({"table":"users","column":"inbox","key":"uid","value":"300"})
    );
    let apply = site.cli_output(&["migrate", "wxwclub", "--apply"]).await?;
    assert!(!apply.status.success());
    assert!(String::from_utf8_lossy(&apply.stderr).contains("invalid inbox address"));
    let mut c = pool.acquire().await?;
    assert!(!site.db.has_table(&mut c, "piyowa_meta").await?);
    drop(c);
    sqlx::query("update users set inbox=? where uid=300")
        .bind(TARGET)
        .execute(pool)
        .await?;
    sqlx::raw_sql("create trigger pause_activation before update on meta for each row signal sqlstate '45000' set message_text='pause at activation'")
        .execute(pool).await?;
    let paused = site.cli_output(&["migrate", "wxwclub", "--apply"]).await?;
    assert!(!paused.status.success());
    assert!(String::from_utf8_lossy(&paused.stderr).contains("pause at activation"));
    assert_eq!(source_version(&site).await?, "8");
    assert_eq!(
        site.db
            .count("select count(*) as n from piyowa_actors", &[])
            .await?,
        300
    );
    assert!(!site.db.ready().await?);
    sqlx::raw_sql("drop trigger pause_activation")
        .execute(pool)
        .await?;
    {
        let mut holder = pool.acquire().await?;
        let lock: i64 = sqlx::query_scalar("select cast(get_lock('wxwclub_migrate',0) as signed)")
            .fetch_one(&mut *holder)
            .await?;
        assert_eq!(lock, 1);
        let busy = site.cli_output(&["migrate", "wxwclub", "--apply"]).await?;
        assert!(!busy.status.success());
        assert!(String::from_utf8_lossy(&busy.stderr).contains("another migration"));
        sqlx::query("select release_lock('wxwclub_migrate')")
            .execute(&mut *holder)
            .await?;
    }
    assert_eq!(
        site.cli(&["migrate", "wxwclub", "--apply"]).await?["state"],
        "active"
    );
    assert_eq!(source_version(&site).await?, "9");
    assert_eq!(
        site.db
            .count("select count(*) as n from piyowa_actors", &[])
            .await?,
        300
    );
    Ok(())
}

async fn activity_column(site: &Site, definition: &str) -> Result<()> {
    let sql = format!("alter table activities modify object {definition}");
    sqlx::query(&sql).execute(&site.db.pool).await?;
    Ok(())
}

pub async fn legacy_activity(site: Site, interrupted: bool) -> Result<()> {
    sqlx::raw_sql(SCHEMA_7).execute(&site.db.pool).await?;
    activity_column(&site, ASCII_OBJECT_COLUMN).await?;
    if interrupted {
        sqlx::query("alter table users modify actor varchar(255) character set ascii collate ascii_bin not null")
            .execute(&site.db.pool).await?;
    }
    verify_takeover(site, 7, true, "https://remote.example/posts/A%2Fb").await
}

pub async fn invalid_activity_columns(site: Site) -> Result<()> {
    sqlx::raw_sql(SCHEMA_7).execute(&site.db.pool).await?;
    for (version, definition) in [
        ("7", "varchar(255) collate latin1_swedish_ci not null"),
        ("7", "varchar(256) character set ascii not null"),
        ("7", "varchar(255) character set ascii default null"),
        ("7", "varchar(255) character set ascii not null default ''"),
        ("8", ASCII_OBJECT_COLUMN),
    ] {
        if version == "8" {
            sqlx::raw_sql(SCHEMA_8_CHANGES)
                .execute(&site.db.pool)
                .await?;
        }
        activity_column(&site, definition).await?;
        for mode in ["--check", "--apply"] {
            let output = site.cli_output(&["migrate", "wxwclub", mode]).await?;
            assert!(!output.status.success(), "{version} {definition} {mode}");
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(
                error.contains("unexpected identity collation for activities.object"),
                "{error}"
            );
            assert_eq!(source_version(&site).await?, version);
            let mut conn = site.db.pool.acquire().await?;
            assert!(!site.db.has_table(&mut conn, "piyowa_meta").await?);
        }
    }
    Ok(())
}

pub async fn takeover(site: Site, version: u8, populated: bool) -> Result<()> {
    sqlx::raw_sql(SCHEMA_7).execute(&site.db.pool).await?;
    if version == 8 {
        sqlx::raw_sql(SCHEMA_8_CHANGES)
            .execute(&site.db.pool)
            .await?;
    }
    verify_takeover(site, version, populated, "https://remote.example/posts/雪").await
}

async fn verify_takeover(site: Site, version: u8, populated: bool, object: &str) -> Result<()> {
    let (public_key, private_key) = keypair()?;
    let expected_id = format!("{ORIGIN}/club/Board/activity#42/announce");
    let payload =
        serde_json::to_string_pretty(&json!({"type":"Announce","id":expected_id,"object":object}))?;
    if populated {
        seed(&site, &public_key, &private_key, object, &payload).await?;
    }

    let check = site.cli(&["migrate", "wxwclub", "--check"]).await?;
    assert_eq!(check["state"], "checked");
    assert_eq!(check["source_schema"], version.to_string());
    assert_eq!(check["rows"]["announces"], if populated { 2 } else { 0 });
    if populated {
        check_pending_deletion(&site, version).await?;
    }
    let automatic = site.cli_output(&["migrate"]).await?;
    assert!(!automatic.status.success());
    assert_eq!(source_version(&site).await?, version.to_string());
    {
        let mut conn = site.db.pool.acquire().await?;
        assert!(!site.db.has_table(&mut conn, "piyowa_meta").await?);
    }
    for _ in 0..2 {
        let active = site.cli(&["migrate", "wxwclub", "--apply"]).await?;
        assert_eq!(active["state"], "active");
        assert_eq!(active["source_schema"], version.to_string());
        assert_eq!(source_version(&site).await?, "9");
    }
    assert_eq!(site.cli(&["status"]).await?["schema"], 2);
    if populated {
        let db = &site.db;
        let group = db
            .group(&site.config, "board", false)
            .await?
            .context("missing legacy group")?;
        assert_eq!((group.id, group.name.as_str()), (3, "Board"));
        assert!(
            group.public_key == public_key && group.private_key == private_key,
            "group signing keys changed"
        );
        let raw: Vec<u8> = sqlx::query_scalar("select payload from piyowa_jobs where id=52")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(raw, payload.as_bytes());
        assert_eq!(
            db.actor(AUTHOR)
                .await?
                .context("missing legacy author")?
                .shared,
            TARGET
        );
        assert_eq!(
            db.count(
                "select count(*) as n from piyowa_deliveries where job_id=52",
                &[]
            )
            .await?,
            1
        );
        assert_eq!(db.count("select count(*) as n from piyowa_deliveries where id=40 and job_id=52 and retries=3 and due=1800000000 and target=?",&[TARGET.into()]).await?,1);
        assert_eq!(db.count("select count(*) as n from piyowa_peers where fails=2 and retry_at=1800000000 and lease_until=0 and token is null and url=?",&[TARGET.into()]).await?,1);
        sqlx::query("update piyowa_peers set lease_until=? where url=?")
            .bind(piyowa::model::now() + 3600)
            .bind(TARGET)
            .execute(&db.pool)
            .await?;
        let router = site.start().await?;
        assert_eq!(
            get(&router, "/club/board/followers").await?["totalItems"],
            1
        );
        let page = get(&router, "/club/board/outbox?page=true").await?;
        assert_eq!(page["orderedItems"][0]["id"], expected_id);
        assert_eq!(page["orderedItems"][0]["object"], object);
        let new = db
            .group(&site.config, "newgroup", true)
            .await?
            .context("missing new group")?;
        assert!(new.id >= 181);
        assert_eq!(
            site.cli(&["club", "unannounce", "Board", object, "--apply"])
                .await?["withdrawn"],
            true
        );
        let payloads: Vec<Vec<u8>> = sqlx::query_scalar(
            "select payload from piyowa_jobs where group_id=3 and category='announce'",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(payloads.len(), 1);
        let undo: Value = serde_json::from_slice(&payloads[0])?;
        assert_eq!(undo["type"], "Undo");
        assert_eq!(undo["object"]["id"], expected_id);
        assert_eq!(get(&router, "/club/birds/outbox").await?["totalItems"], 1);
    }
    Ok(())
}
