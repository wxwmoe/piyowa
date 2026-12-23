use super::support::{Author, Site};
use anyhow::{Context, Result};
use piyowa::model::{Backend, Db, execute, now, one, string};

pub async fn endpoint_identity(site: Site) -> Result<()> {
    let db = &site.db;
    db.migrate(&site.config).await?;
    let user = Author::register(db, "reader").await?;
    let mut actor = db.actor(&user.uri).await?.context("missing actor")?;
    let old = "https://READER.example:443/Shared%2Fbox?q=%2f&x=+";
    let key = "https://reader.example/Shared%2Fbox?q=%2f&x=+";
    actor.shared = old.into();
    assert_eq!(db.save_actor(&actor).await?.shared, key);
    let group = db
        .group(&site.config, "Board", true)
        .await?
        .context("missing group")?;
    site.cli(&["follow", "add", &user.uri, "Board"]).await?;
    let b = db.backend;
    let mut tx = db.write().await?;
    assert_eq!(
        db.enqueue(&mut tx, group.id, "announce", b"{}", true, Some(old))
            .await?,
        1
    );
    tx.commit().await?;
    assert_eq!(
        site.cli(&["queue", "show", old]).await?["items"][0]["target"],
        key
    );
    let lease = now() + 120;
    let imported = format!(" \t{old}#ignored\r\n");
    let padded = "https://separate.example/inbox ";
    {
        let mut c = db.pool.acquire().await?;
        execute(b, &mut c, "drop table piyowa_handle_candidates", &[]).await?;
        execute(
            b,
            &mut c,
            "update piyowa_meta set data='1' where name='schema'",
            &[],
        )
        .await?;
        execute(
            b,
            &mut c,
            "update piyowa_actors set shared_inbox=? where id=?",
            &[(&imported).into(), actor.id.into()],
        )
        .await?;
        execute(b,&mut c,"insert into piyowa_deliveries(id,job_id,category,target,due,retries) select 100,job_id,category,?,due+10,4 from piyowa_deliveries where target=?",&[old.into(),key.into()]).await?;
        execute(b,&mut c,"insert into piyowa_deliveries(id,job_id,category,target,due,retries) select 101,job_id,category,?,due,0 from piyowa_deliveries where id=100",&[padded.into()]).await?;
        execute(b,&mut c,"insert into piyowa_peers(url,fails,fail_since,retry_at,idle_since,lease_until,token) values(?,3,100,555,0,?,'old')",&[old.into(),lease.into()]).await?;
        execute(b,&mut c,"insert into piyowa_blocked(target,created,check_at,checks,restore_pending,lease_until) values(?,10,4111110000,0,null,0),(?,20,50,3,25,0)",&[old.into(),key.into()]).await?;
    }
    assert!(!db.ready().await?);
    let mut wrong = site.config.clone();
    wrong.server.origin = "https://wrong.example".into();
    assert!(
        db.migrate(&wrong)
            .await
            .unwrap_err()
            .to_string()
            .contains("origin")
    );
    wrong.server.origin.clone_from(&site.config.server.origin);
    wrong.groups.system_name = "unknown-system".into();
    assert!(
        db.migrate(&wrong)
            .await
            .unwrap_err()
            .to_string()
            .contains("system")
    );
    assert_eq!(
        db.count("select count(*) as n from piyowa_deliveries", &[])
            .await?,
        3
    );
    assert!(!db.ready().await?);
    let mut conn = db.pool.acquire().await?;
    assert!(!db.has_table(&mut conn, "piyowa_handle_candidates").await?);
    execute(
        b,
        &mut conn,
        "update piyowa_actors set inbox='no-address' where id=?",
        &[actor.id.into()],
    )
    .await?;
    drop(conn);
    assert!(
        db.migrate(&site.config)
            .await
            .unwrap_err()
            .to_string()
            .contains("piyowa_actors")
    );
    let mut conn = db.pool.acquire().await?;
    assert!(!db.has_table(&mut conn, "piyowa_handle_candidates").await?);
    execute(
        b,
        &mut conn,
        "update piyowa_actors set inbox=? where id=?",
        &[(&format!(" {} ", user.inbox)).into(), actor.id.into()],
    )
    .await?;
    drop(conn);
    let (interrupt, resume) = match b {
        Backend::Mysql => (
            "create trigger pause_schema before update on piyowa_meta for each row signal sqlstate '45000' set message_text='pause schema'",
            "drop trigger pause_schema",
        ),
        Backend::Postgres => (
            "create function pause_schema_fn() returns trigger language plpgsql as $$begin raise exception 'pause schema'; end;$$; create trigger pause_schema before update on piyowa_meta for each row execute function pause_schema_fn()",
            "drop trigger pause_schema on piyowa_meta",
        ),
        Backend::Sqlite => (
            "create trigger pause_schema before update on piyowa_meta begin select raise(abort,'pause schema'); end",
            "drop trigger pause_schema",
        ),
    };
    sqlx::raw_sql(interrupt).execute(&db.pool).await?;
    assert!(format!("{:#}", db.migrate(&site.config).await.unwrap_err()).contains("pause schema"));
    assert!(!db.ready().await?);
    assert_eq!(
        db.count("select count(*) as n from piyowa_deliveries", &[])
            .await?,
        3
    );
    assert_eq!(db.actor(&user.uri).await?.unwrap().shared, imported);
    sqlx::raw_sql(resume).execute(&db.pool).await?;
    db.migrate(&site.config).await?;
    db.migrate(&site.config).await?;
    assert!(db.ready().await?);
    let saved = db
        .actor(&user.uri)
        .await?
        .context("missing upgraded actor")?;
    assert_eq!(
        (saved.shared.as_str(), saved.uri.as_str()),
        (key, user.uri.as_str())
    );
    let state = site.cli(&["endpoint", "show", old]).await?;
    let peer = &state["items"][0];
    assert_eq!(peer["fails"], 3);
    assert_eq!(peer["retry_at"], 555);
    assert_eq!(peer["lease_until"], lease);
    assert!(peer["next_at"].is_null());
    let blocked = site.cli(&["blacklist", "show", key]).await?;
    assert_eq!(blocked["items"][0]["check_at"], 4111110000_i64);
    assert!(blocked["items"][0]["restore_pending"].is_null());
    assert_eq!(
        db.count("select count(*) as n from piyowa_deliveries", &[])
            .await?,
        2
    );
    assert_eq!(
        db.count(
            "select count(*) as n from piyowa_deliveries where target=? and retries=4",
            &[key.into()]
        )
        .await?,
        1
    );
    let mut c = db.pool.acquire().await?;
    let migrated = one(
        b,
        &mut c,
        "select target from piyowa_deliveries where id=101",
        &[],
    )
    .await?
    .context("lost padded delivery")?;
    assert_eq!(string(&migrated, "target")?, padded.trim_end());
    assert_eq!(saved.inbox, user.inbox);
    execute(
        b,
        &mut c,
        "update piyowa_actors set confirmed=1 where id=?",
        &[actor.id.into()],
    )
    .await?;
    drop(c);
    actor.handle = "雪@reader.example".into();
    assert_eq!(db.save_actor(&actor).await?.handle, saved.handle);
    assert_eq!(
        db.count(
            "select count(*) as n from piyowa_handle_candidates where actor_id=? and handle=?",
            &[actor.id.into(), (&actor.handle).into()]
        )
        .await?,
        1
    );
    Ok(())
}

pub async fn relay_storage(site: Site) -> Result<()> {
    let db = Db::connect(&site.config.database, 1).await?;
    sqlx::query("set session default_storage_engine=MyISAM")
        .execute(&db.pool)
        .await?;
    db.migrate(&site.config).await?;
    let engine = "select engine from information_schema.tables where table_schema=database() and table_name='piyowa_relay_proofs'";
    assert_eq!(
        sqlx::query_scalar::<_, String>(engine)
            .fetch_one(&db.pool)
            .await?,
        "InnoDB"
    );
    let group = db
        .group(&site.config, "Board", true)
        .await?
        .context("missing group")?;
    for version in ["1", "2"] {
        sqlx::raw_sql("drop table piyowa_relay_proofs; create table piyowa_relay_proofs(job_id bigint primary key,digest varchar(64) not null) engine=MyISAM").execute(&db.pool).await?;
        sqlx::query("insert into piyowa_jobs(id,group_id,category,payload,created) values(100,?,'relay','sample',1),(101,?,'relay','other',1)").bind(group.id).bind(group.id).execute(&db.pool).await?;
        sqlx::query("insert into piyowa_relay_proofs values(100,sha2('sample',256)),(101,sha2('stale',256)),(999,sha2('orphan',256))").execute(&db.pool).await?;
        sqlx::query("update piyowa_meta set data=? where name='schema'")
            .bind(version)
            .execute(&db.pool)
            .await?;
        db.migrate(&site.config).await?;
        assert_eq!(
            sqlx::query_scalar::<_, String>(engine)
                .fetch_one(&db.pool)
                .await?,
            "InnoDB"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select job_id from piyowa_relay_proofs order by job_id")
                .fetch_all(&db.pool)
                .await?,
            vec![100]
        );
        sqlx::query("delete from piyowa_jobs where id in (100,101)")
            .execute(&db.pool)
            .await?;
        assert_eq!(
            db.count("select count(*) as n from piyowa_relay_proofs", &[])
                .await?,
            0
        );
    }
    db.pool.close().await;
    Ok(())
}
