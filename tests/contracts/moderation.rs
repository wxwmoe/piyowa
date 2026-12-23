use super::{
    inbox::create,
    support::{Author, Site, get},
};
use anyhow::{Context, Result, ensure};
use serde_json::json;

pub async fn group_bans(site: Site) -> Result<()> {
    let server = site.start().await?;
    let author = Author::register(&site.db, "alice").await?;
    for group in ["Board", "birds"] {
        get(&server, &format!("/club/{group}")).await?;
        assert_eq!(
            site.cli(&["follow", "add", &author.uri, group]).await?["following"],
            true
        );
    }
    let reason = "Local rule, \"archive\"\nsecond line";
    let target = "alice.example";
    let args = ["ban", "add", target, "--club", "board", "--reason", reason];
    let preview = site.cli(&args).await?;
    assert_eq!(preview["preview"], true);
    assert_eq!(preview["would_unfollow"], 1);
    assert_eq!(preview["unfollowed"], 0);
    assert_eq!(preview["ban"]["clubs"], json!(["Board"]));
    assert_eq!(
        get(&server, "/club/Board/followers").await?["totalItems"],
        1
    );
    let mut apply = args.to_vec();
    apply.push("--apply");
    assert_eq!(site.cli(&apply).await?["unfollowed"], 1);
    assert_eq!(
        get(&server, "/club/Board/followers").await?["totalItems"],
        0
    );
    assert_eq!(
        get(&server, "/club/birds/followers").await?["totalItems"],
        1
    );
    let post = create(&author, "one", &["Board", "birds"]);
    author.post(&server, "/inbox", &post).await?;
    assert_eq!(get(&server, "/club/Board/outbox").await?["totalItems"], 0);
    assert_eq!(get(&server, "/club/birds/outbox").await?["totalItems"], 1);

    let csv = site.cli_output(&["ban", "export"]).await?;
    ensure!(csv.status.success(), "ban export failed");
    let mut reader = csv::Reader::from_reader(csv.stdout.as_slice());
    let rows = reader
        .records()
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].iter().collect::<Vec<_>>(),
        [target, "host", "Board", reason]
    );
    let path = site.config_path.with_file_name("bans.csv");
    std::fs::write(&path, &csv.stdout)?;
    let path = path.to_str().context("non-UTF8 test path")?;
    site.cli(&["ban", "remove", target, "--club", "Board"])
        .await?;
    let preview = site.cli(&["ban", "import", path]).await?;
    assert_eq!(preview, json!({"rows":1,"preview":true,"imported":0}));
    let post = create(&author, "two", &["Board", "birds"]);
    author.post(&server, "/inbox", &post).await?;
    assert_eq!(get(&server, "/club/Board/outbox").await?["totalItems"], 1);
    let apply = site.cli(&["ban", "import", path, "--apply"]).await?;
    assert_eq!(apply["imported"], 1);
    let exported = site.cli_output(&["ban", "export"]).await?;
    assert!(exported.status.success());
    assert_eq!(exported.stdout, csv.stdout);
    Ok(())
}

pub async fn follow_during_ban(site: Site) -> Result<()> {
    let server = site.start().await?;
    let user = Author::register(&site.db, "reader").await?;
    get(&server, "/club/Board").await?;
    get(&server, "/club/birds").await?;
    site.cli(&["follow", "add", &user.uri, "birds"]).await?;
    let follow = json!({"@context":piyowa::activitypub::AS,"type":"Follow","id":format!("{}/follow", user.uri),"actor":user.uri,"object":format!("{}/club/Board",super::support::ORIGIN)});
    let add = ["follow", "add", &user.uri, "Board"];
    let ban = ["ban", "add", &user.uri, "--club", "Board", "--apply"];
    let (applied, local, remote) = tokio::join!(
        site.cli(&ban),
        site.cli_output(&add),
        user.post(&server, "/inbox", &follow)
    );
    applied?;
    let local = local?;
    assert!(
        local.status.success() || String::from_utf8_lossy(&local.stderr).contains("user is banned")
    );
    remote?;
    assert_eq!(
        get(&server, "/club/Board/followers").await?["totalItems"],
        0
    );
    assert_eq!(
        get(&server, "/club/birds/followers").await?["totalItems"],
        1
    );
    let before = site
        .db
        .count(
            "select count(*) as n from piyowa_jobs where category='follow'",
            &[],
        )
        .await?;
    user.post(&server, "/inbox", &follow).await?;
    assert_eq!(
        site.db
            .count(
                "select count(*) as n from piyowa_jobs where category='follow'",
                &[]
            )
            .await?,
        before
    );
    let other = Author::register(&site.db, "other").await?;
    let own = create(&user, "before-ban", &["birds"]);
    let keep = create(&other, "keep", &["birds"]);
    user.post(&server, "/inbox", &own).await?;
    other.post(&server, "/inbox", &keep).await?;
    let mut claim = site.db.actor(&user.uri).await?.context("missing user")?;
    claim.handle = "elsewhere@other.example".into();
    site.db.save_actor(&claim).await?;
    assert!(site.db.find_user(&claim.handle).await.is_err());
    let birds = site.db.group(&site.config, "birds", false).await?.unwrap();
    assert!(
        site.db
            .entries(birds.id, piyowa::model::groups::Page::First)
            .await?
            .items
            .iter()
            .any(|e| e.actor == user.uri && e.name == user.uri)
    );
    site.cli(&["ban", "add", &user.uri, "--apply"]).await?;
    let delete = |post: &serde_json::Value| json!({"@context":piyowa::activitypub::AS,"type":"Delete","actor":user.uri,"object":{"type":"Tombstone","id":post["object"]["id"]}});
    user.post(&server, "/inbox", &delete(&keep)).await?;
    assert_eq!(get(&server, "/club/birds/outbox").await?["totalItems"], 2);
    user.post(&server, "/inbox", &delete(&own)).await?;
    user.post(&server, "/inbox", &create(&user, "after-ban", &["birds"]))
        .await?;
    let remaining = get(&server, "/club/birds/outbox?page=true").await?;
    assert_eq!(remaining["orderedItems"].as_array().unwrap().len(), 1);
    assert_eq!(remaining["orderedItems"][0]["object"], keep["object"]["id"]);
    Ok(())
}
pub async fn cleanup_during_submission(site: Site) -> Result<()> {
    use piyowa::model::{execute, next_id, now, one};
    let db = &site.db;
    db.migrate(&site.config).await?;
    let writer = Author::register(db, "writer").await?;
    let idle = Author::register(db, "idle").await?;
    let id = db.actor(&writer.uri).await?.unwrap().id;
    let b = db.backend;
    let mut tx = db.write().await?;
    one(
        b,
        &mut tx,
        &format!("select id from piyowa_actors where id=?{}", b.for_update()),
        &[id.into()],
    )
    .await?;
    let post = next_id(b, &mut tx, "activities").await?;
    execute(b,&mut tx,"insert into piyowa_activities(id,author_id,activity_type,object_uri,public_id,groups_json,created,updated,polled) values(?,?,'Create',?,'new','[]',?,0,0)",&[post.into(),id.into(),(&format!("{}/new",writer.uri)).into(),now().into()]).await?;
    let (report, ()) = tokio::try_join!(db.remove_users(None, None, true, true), async {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        tx.commit().await?;
        Ok::<_, anyhow::Error>(())
    })?;
    assert_eq!(report["deleted"], 1);
    assert!(db.actor(&idle.uri).await?.is_none());
    assert_eq!(db.actor(&writer.uri).await?.unwrap().id, id);
    assert_eq!(
        db.count(
            "select count(*) as n from piyowa_activities where author_id=?",
            &[id.into()]
        )
        .await?,
        1
    );
    Ok(())
}
