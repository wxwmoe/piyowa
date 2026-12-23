use super::support::{Author, ORIGIN, Site, get};
use anyhow::{Context, Result};
use piyowa::{
    activitypub::{AS, PUBLIC},
    model::{groups::Page, rows, string},
};
use serde_json::{Value, json};
use sqlx::Row;
use std::net::SocketAddr;

pub fn create(author: &Author, name: &str, groups: &[&str]) -> Value {
    let object = format!("{}/posts/{name}", author.uri);
    let cc = groups
        .iter()
        .map(|group| format!("{ORIGIN}/club/{group}"))
        .collect::<Vec<_>>();
    json!({"@context": AS, "type":"Create", "id":format!("{object}/create"), "actor":author.uri,
        "to":[PUBLIC], "cc":cc, "object":{"id":object,"type":"Note","attributedTo":author.uri,
        "to":[PUBLIC],"cc":cc,"content":"<p>A group post</p>","contentMap":{"zh-HK":"<p>A group post</p>"}}})
}

async fn jobs(site: &Site, category: &str) -> Result<Vec<(String, Value)>> {
    let mut conn = site.db.pool.acquire().await?;
    rows(site.db.backend, &mut conn,
        "select d.target,j.payload from piyowa_deliveries d join piyowa_jobs j on j.id=d.job_id where j.category=? order by j.id,d.target",
        &[category.into()]).await?.iter().map(|r| Ok((string(r,"target")?, serde_json::from_slice(&r.try_get::<Vec<u8>,_>("payload")?)?))).collect()
}

async fn items(server: &SocketAddr, group: &str) -> Result<Vec<Value>> {
    let page = get(server, &format!("/club/{group}/outbox?page=true")).await?;
    Ok(page["orderedItems"]
        .as_array()
        .context("missing outbox items")?
        .clone())
}

pub async fn withdrawal(site: Site) -> Result<()> {
    let server = site.start().await?;
    let writer = Author::register(&site.db, "writer").await?;
    let reader = Author::register(&site.db, "reader").await?;
    let board = format!("{ORIGIN}/club/Board");
    let birds = format!("{ORIGIN}/club/birds");
    for group in ["Board", "birds"] {
        get(&server, &format!("/club/{group}")).await?;
    }
    let follow = json!({"@context":AS,"id":format!("{}/follows/1",reader.uri),"type":"Follow","actor":reader.uri,"object":board});
    reader.post(&server, "/club/birds/inbox", &follow).await?;
    assert_eq!(
        get(&server, "/club/Board/followers").await?["totalItems"],
        0
    );
    reader.post(&server, "/club/Board/inbox", &follow).await?;
    reader.post(&server, "/inbox", &follow).await?;
    assert_eq!(
        get(&server, "/club/Board/followers").await?["totalItems"],
        1
    );
    let accepts = jobs(&site, "follow").await?;
    let (target, accept) = accepts.first().context("missing Accept")?;
    assert_eq!(target, &reader.inbox);
    assert_eq!(accept["object"]["id"], follow["id"]);
    assert_eq!(accept["actor"], board);
    assert!(
        accepts
            .iter()
            .all(|(to, a)| to == &reader.inbox && a["id"] == accept["id"])
    );

    let post = create(&writer, "one", &["Board", "birds"]);
    let object = post["object"]["id"].as_str().unwrap();
    let (a, b) = tokio::join!(
        writer.post(&server, "/inbox", &post),
        writer.post(&server, "/inbox", &post)
    );
    a?;
    b?;
    let board_items = items(&server, "Board").await?;
    let other = items(&server, "birds").await?;
    assert_eq!((board_items.len(), other.len()), (1, 1));
    let first = &board_items[0];
    assert_eq!(first["actor"], board);
    assert_eq!(first["object"], object);
    assert_eq!(first["to"], json!([format!("{board}/followers")]));
    assert_eq!(first["cc"], json!([writer.uri, PUBLIC]));
    assert_eq!(other[0]["actor"], birds);
    assert_ne!(other[0]["id"], first["id"]);
    let pending = jobs(&site, "announce").await?;
    assert_eq!(pending.len(), 3);
    for (target, id) in [
        (&reader.shared, &first["id"]),
        (&writer.shared, &first["id"]),
        (&writer.shared, &other[0]["id"]),
    ] {
        assert!(pending.iter().any(|(to, a)| to == target && &a["id"] == id));
    }

    let preview = site.cli(&["club", "unannounce", "Board", object]).await?;
    assert_eq!(
        preview,
        json!({"club":"Board","object":object,"preview":true,"matched":true,"withdrawn":false})
    );
    assert_eq!(jobs(&site, "announce").await?, pending);
    let apply = site
        .cli(&["club", "unannounce", "Board", object, "--apply"])
        .await?;
    assert_eq!(apply["withdrawn"], true);
    assert_eq!(
        site.cli(&["club", "unannounce", "Board", object, "--apply"])
            .await?["matched"],
        false
    );
    site.stop().await?;
    let server = site.start().await?;
    writer.post(&server, "/inbox", &post).await?;
    assert!(items(&server, "Board").await?.is_empty());
    assert_eq!(items(&server, "birds").await?, other);
    let pending = jobs(&site, "announce").await?;
    assert_eq!(pending.len(), 3);
    let mut original = first.clone();
    original.as_object_mut().unwrap().remove("@context");
    let undos: Vec<_> = pending
        .iter()
        .filter(|(_, a)| a["type"] == "Undo")
        .collect();
    assert_eq!(undos.len(), 2);
    for target in [&writer.shared, &reader.shared] {
        assert!(
            undos
                .iter()
                .any(|(to, a)| to == target && a["actor"] == board && a["object"] == original)
        );
    }
    assert!(
        pending
            .iter()
            .any(|(to, a)| to == &writer.shared && a == &other[0])
    );

    let delete = json!({"@context":AS,"id":format!("{object}/delete"),"type":"Delete","actor":writer.uri,"object":{"type":"Tombstone","id":object}});
    writer.post(&server, "/inbox", &delete).await?;
    writer.post(&server, "/inbox", &post).await?;
    assert!(items(&server, "birds").await?.is_empty());
    assert!(items(&server, "Board").await?.is_empty());
    let undo_follow = json!({"@context":AS,"id":format!("{}/undo-follow",reader.uri),"type":"Undo","actor":reader.uri,"object":follow});
    reader.post(&server, "/inbox", &undo_follow).await?;
    reader.post(&server, "/inbox", &undo_follow).await?;
    assert_eq!(
        get(&server, "/club/Board/followers").await?["totalItems"],
        0
    );
    Ok(())
}

pub async fn stopped_delivery(site: Site) -> Result<()> {
    let server = site.start().await?;
    let writer = Author::register(&site.db, "writer").await?;
    let alias = "https://WRITER.example:443/inbox";
    site.cli(&["blacklist", "add", alias]).await?;
    for name in ["Board", "birds"] {
        get(&server, &format!("/club/{name}")).await?;
        site.cli(&["follow", "add", &writer.uri, name]).await?;
    }
    let post = create(&writer, "no-target", &["Board", "birds"]);
    writer.post(&server, "/inbox", &post).await?;
    writer.post(&server, "/inbox", &post).await?;
    assert_eq!(items(&server, "Board").await?.len(), 1);
    assert_eq!(items(&server, "birds").await?.len(), 1);
    assert!(jobs(&site, "announce").await?.is_empty());
    assert_eq!(
        site.db
            .count(
                "select count(*) as n from piyowa_jobs where category='announce'",
                &[]
            )
            .await?,
        0
    );
    let object = post["object"]["id"].as_str().unwrap();
    site.cli(&["club", "unannounce", "Board", object, "--apply"])
        .await?;
    writer.post(&server, "/inbox", &post).await?;
    assert!(items(&server, "Board").await?.is_empty());
    assert_eq!(items(&server, "birds").await?.len(), 1);
    Ok(())
}

pub async fn out_of_order_delete(site: Site) -> Result<()> {
    let server = site.start().await?;
    get(&server, "/club/Board").await?;
    let writer = Author::on_host(&site.db, "writer", "shared.example").await?;
    let neighbour = Author::on_host(&site.db, "reader", "shared.example").await?;
    let post = create(&writer, "early", &["Board"]);
    let delete = |author: &Author, post: &Value| {
        json!({"@context":AS,"type":"Delete","actor":author.uri,
        "id":format!("{}/delete",post["object"]["id"].as_str().unwrap()),"object":{"type":"Tombstone","id":post["object"]["id"]}})
    };
    let early = delete(&writer, &post);
    writer.post(&server, "/inbox", &early).await?;
    writer.post(&server, "/inbox", &early).await?;
    writer.post(&server, "/inbox", &post).await?;
    assert!(items(&server, "Board").await?.is_empty());
    assert!(jobs(&site, "announce").await?.is_empty());
    assert_eq!(
        site.db
            .count(
                "select count(*) as n from piyowa_activities where activity_type='Delete'",
                &[]
            )
            .await?,
        1
    );

    let late = create(&writer, "concurrent", &["Board"]);
    let retract = delete(&writer, &late);
    let (added, removed) = tokio::join!(
        writer.post(&server, "/inbox", &late),
        writer.post(&server, "/inbox", &retract)
    );
    added?;
    removed?;
    writer.post(&server, "/inbox", &late).await?;
    assert!(items(&server, "Board").await?.is_empty());
    let kept = create(&writer, "other-author", &["Board"]);
    neighbour
        .post(&server, "/inbox", &delete(&neighbour, &kept))
        .await?;
    writer.post(&server, "/inbox", &kept).await?;
    assert_eq!(
        items(&server, "Board").await?[0]["object"],
        kept["object"]["id"]
    );
    let embedded =
        json!({"@context":AS,"type":"Delete","actor":writer.uri,"object":kept["object"]});
    writer.post(&server, "/inbox", &embedded).await?;
    assert!(items(&server, "Board").await?.is_empty());
    Ok(())
}

pub async fn edits_and_notices(site: Site) -> Result<()> {
    let server = site.start().await?;
    let writer = Author::register(&site.db, "writer").await?;
    let reader = Author::register(&site.db, "reader").await?;
    get(&server, "/club/Board").await?;
    site.cli(&["follow", "add", &reader.uri, "Board"]).await?;
    let first = create(&writer, "first", &["slow"]);
    writer.post(&server, "/inbox", &first).await?;
    let second = create(&writer, "second", &["slow", "board"]);
    writer.post(&server, "/inbox", &second).await?;
    writer.post(&server, "/inbox", &second).await?;
    let object = second["object"]["id"].as_str().unwrap();
    assert_eq!(
        items(&server, "slow").await?[0]["object"],
        first["object"]["id"]
    );
    assert_eq!(items(&server, "board").await?[0]["object"], object);
    let notices = jobs(&site, "notice").await?;
    assert_eq!(notices.len(), 1);
    let (target, notice) = &notices[0];
    assert_eq!(target, &writer.inbox);
    assert_eq!(notice["object"]["to"], json!([writer.uri]));
    assert_eq!(notice["object"]["cc"], json!([]));
    assert_eq!(notice["object"]["inReplyTo"], object);
    assert!(notice["object"]["contentMap"]["zh-HK"].is_string());
    let mut edit = json!({"@context":AS,"type":"Update","id":format!("{object}/edit"),"actor":writer.uri,
        "object":{"id":object,"type":"Note","attributedTo":writer.uri,"content":"<p>Edited</p>","summary":"CW","updated":"2020-01-02T00:00:00Z"}});
    writer.post(&server, "/inbox", &edit).await?;
    edit["object"]["updated"] = "2020-01-01T00:00:00Z".into();
    edit["object"]["content"] = "Stale".into();
    writer.post(&server, "/inbox", &edit).await?;
    let group = site
        .db
        .group(&site.config, "board", false)
        .await?
        .context("missing board")?;
    let entries = site.db.entries(group.id, Page::First).await?;
    assert_eq!(entries.items.len(), 1);
    assert_eq!(entries.items[0].content, "Edited");
    assert_eq!(entries.items[0].summary.as_deref(), Some("CW"));

    let delete = json!({"@context":AS,"id":format!("{object}/delete"),"type":"Delete","actor":writer.uri,"object":object});
    edit["object"]["updated"] = "2020-01-03T00:00:00Z".into();
    writer.attest(&mut edit).await?;
    let (updated, removed) = tokio::join!(
        writer.post(&server, "/inbox", &edit),
        writer.post(&server, "/inbox", &delete)
    );
    updated?;
    removed?;
    writer.post(&server, "/inbox", &delete).await?;
    let revoked = jobs(&site, "notice")
        .await?
        .into_iter()
        .filter(|(_, a)| a["type"] == "Delete")
        .collect::<Vec<_>>();
    assert_eq!(revoked.len(), 1);
    assert_eq!(revoked[0].0, writer.inbox);
    assert_eq!(revoked[0].1["object"]["id"], notice["object"]["id"]);
    assert!(items(&server, "board").await?.is_empty());
    assert_eq!(items(&server, "slow").await?.len(), 1);
    Ok(())
}

pub async fn account_removal(site: Site) -> Result<()> {
    let server = site.start().await?;
    let reader = Author::register(&site.db, "reader").await?;
    let relay = Author::register(&site.db, "relay").await?;
    for group in ["Board", "birds"] {
        get(&server, &format!("/club/{group}")).await?;
        site.cli(&["follow", "add", &reader.uri, group]).await?;
    }
    for action in ["close", "admin"] {
        let writer = Author::register(&site.db, action).await?;
        let post = create(&writer, "first", &["Board", "birds"]);
        let other = create(&writer, "other", &["Board"]);
        writer.post(&server, "/inbox", &post).await?;
        writer.post(&server, "/inbox", &other).await?;
        let mut ids = std::collections::BTreeSet::new();
        for group in ["Board", "birds"] {
            for a in items(&server, group).await? {
                ids.insert(a["id"].as_str().unwrap().to_owned());
            }
        }
        assert_eq!(ids.len(), 3);
        if action == "close" {
            let remove = json!({"@context":AS,"type":"Delete","actor":writer.uri,"object":post["object"]["id"]});
            let mut close =
                json!({"@context":AS,"type":"Delete","actor":writer.uri,"object":writer.uri});
            writer.attest(&mut close).await?;
            let (removed, closed) = tokio::join!(
                writer.post(&server, "/inbox", &remove),
                relay.post(&server, "/inbox", &close)
            );
            removed?;
            closed?;
            assert!(
                jobs(&site, "relay")
                    .await?
                    .iter()
                    .any(|(target, event)| target == &reader.shared && event == &close)
            );
        } else {
            site.cli(&["user", "delete", &writer.uri, "--apply"])
                .await?;
        }
        assert!(site.db.actor(&writer.uri).await?.is_none());
        let pending = jobs(&site, "announce").await?;
        for original in ids {
            assert!(pending.iter().all(|(_, a)| a["id"] != original));
            if action == "admin" {
                assert_eq!(
                    pending
                        .iter()
                        .filter(|(target, a)| target == &writer.shared
                            && a["type"] == "Undo"
                            && a["object"]["id"] == original)
                        .count(),
                    1
                );
            }
            assert_eq!(
                pending
                    .iter()
                    .filter(|(target, a)| target == &reader.shared
                        && a["type"] == "Undo"
                        && a["object"]["id"] == original)
                    .count(),
                1
            );
        }
        for group in ["Board", "birds"] {
            assert!(items(&server, group).await?.is_empty());
        }
    }
    Ok(())
}

pub async fn notice_expiry(site: Site) -> Result<()> {
    use piyowa::model::{execute, now};
    site.db.migrate(&site.config).await?;
    let mut targets = Vec::new();
    let mut owners = Vec::new();
    for name in ["alice", "bob"] {
        let user = Author::register(&site.db, name).await?;
        owners.push(site.db.actor(&user.uri).await?.context("missing actor")?.id);
        targets.push(user);
    }
    let system = site.config.group_uri(&site.config.groups.system_name);
    let mut c = site.db.pool.acquire().await?;
    for (n, owner, age) in [(1, owners[0], 32), (2, owners[1], 32), (3, owners[1], 0)] {
        execute(site.db.backend,&mut c,"insert into piyowa_notices(id,actor_id,notice_type,note,created) values(?,?,'limit-user',?,?)",&[n.into(),owner.into(),(&format!("{system}/notice/{n}")).into(),(now()-age*86400).into()]).await?;
    }
    drop(c);
    let server = site.start().await?;
    targets[1]
        .post(&server, "/inbox", &create(&targets[1], "new", &["Board"]))
        .await?;
    tokio::time::timeout(std::time::Duration::from_secs(12), async {
        while site
            .db
            .count(
                "select count(*) as n from piyowa_notices where id in (1,2)",
                &[],
            )
            .await?
            > 0
        {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let revoked = jobs(&site, "notice").await?;
    for (i, user) in targets.iter().enumerate() {
        let note = format!("{system}/notice/{}", i + 1);
        assert!(revoked.iter().any(|(to, event)| to == &user.inbox
            && event["type"] == "Delete"
            && event["object"]["id"] == note));
    }
    assert_eq!(
        site.db
            .count(
                "select count(*) as n from piyowa_notices where id=3 and note is not null",
                &[]
            )
            .await?,
        1
    );
    Ok(())
}

pub async fn mixed_recipients(site: Site) -> Result<()> {
    let server = site.start().await?;
    for group in ["Board", "birds"] {
        get(&server, &format!("/club/{group}")).await?;
    }
    let writer = Author::register(&site.db, "writer").await?;
    let other = Author::register(&site.db, "other").await?;
    site.cli(&["ban", "add", &writer.uri, "--club", "birds", "--apply"])
        .await?;
    site.cli(&["ban", "add", &other.uri, "--apply"]).await?;
    let mixed = create(&writer, "mixed", &["Board", "birds"]);
    let restricted = create(&other, "restricted", &["Board"]);
    tokio::try_join!(
        writer.post(&server, "/inbox", &mixed),
        other.post(&server, "/inbox", &restricted)
    )?;
    assert_eq!(
        items(&server, "Board").await?[0]["object"],
        mixed["object"]["id"]
    );
    assert!(items(&server, "birds").await?.is_empty());
    let notifications = jobs(&site, "notice").await?;
    for actor in [writer, other] {
        assert!(
            notifications
                .iter()
                .any(|(target, _)| target == &actor.inbox)
        );
    }
    Ok(())
}
