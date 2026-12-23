use super::{
    inbox::create,
    peer,
    support::{Author, Site, get, response},
};
use anyhow::{Context, Result};
use axum::http::StatusCode;
use piyowa::activitypub::AS;
use serde_json::{Value, json};

pub async fn first_delete(site: Site) -> Result<()> {
    let listener = peer::listen(&site, "author.example").await?;
    let mut server = site.start().await?;
    get(&server, "/club/Board").await?;
    let relay = Author::register(&site.db, "relay").await?;
    let (writer, public_key) = Author::unregistered(
        "http://author.example/users/writer".into(),
        "http://author.example/inbox".into(),
    )?;
    let profile = json!({"id":writer.uri,"type":"Person","preferredUsername":"writer","inbox":writer.inbox,
        "publicKey":{"id":format!("{}#main-key",writer.uri),"owner":writer.uri,"publicKeyPem":public_key}}).to_string();
    let origin = tokio::spawn(async move {
        for status in ["503 Service Unavailable", "200 OK"] {
            let (socket, _) = peer::request(&listener, "GET /users/writer ").await?;
            peer::reply(socket, status, &profile).await?;
        }
        Ok::<_, anyhow::Error>(())
    });
    let post = create(&writer, "withdrawn", &["Board"]);
    let mut delete = json!({"@context":AS,"type":"Delete","actor":writer.uri,"id":format!("{}/delete",writer.uri),"object":post["object"]["id"]});
    writer.attest(&mut delete).await?;
    let request = relay.signed_request(
        "/inbox",
        "application/activity+json",
        serde_json::to_vec(&delete)?,
    )?;
    response(&server, request, StatusCode::SERVICE_UNAVAILABLE).await?;
    assert!(site.db.actor(&writer.uri).await?.is_none());
    site.stop().await?;
    server = site.start().await?;
    relay.post(&server, "/inbox", &delete).await?;
    origin.await??;
    site.db
        .actor(&writer.uri)
        .await?
        .context("verified author was not cached")?;
    writer.post(&server, "/inbox", &post).await?;
    assert_eq!(
        site.db
            .count(
                "select count(*) as n from piyowa_activities where activity_type='Delete'",
                &[]
            )
            .await?,
        1
    );
    assert_eq!(
        get(&server, "/club/Board/outbox?page=true").await?["orderedItems"],
        json!([])
    );
    let public = create(&writer, "published", &["Board"]);
    writer.post(&server, "/inbox", &public).await?;
    assert_eq!(
        get(&server, "/club/Board/outbox?page=true").await?["orderedItems"][0]["object"],
        public["object"]["id"]
    );
    let mut close = json!({"@context":AS,"type":"Delete","actor":writer.uri,"id":format!("{}/close",writer.uri),"object":{"type":"Tombstone","id":writer.uri}});
    writer.attest(&mut close).await?;
    relay.post(&server, "/inbox", &close).await?;
    relay.post(&server, "/inbox", &close).await?;
    assert!(site.db.actor(&writer.uri).await?.is_none());
    assert_eq!(
        get(&server, "/club/Board/outbox?page=true").await?["orderedItems"],
        json!([])
    );
    Ok(())
}

async fn rotating_author(site: &Site, host: &str, name: &str) -> Result<(Author, Author, Value)> {
    let (current, key) = Author::unregistered(
        format!("http://{host}/users/{name}"),
        format!("https://delivery.example/{name}/inbox"),
    )?;
    let (old, old_key) = Author::unregistered(current.uri.clone(), current.shared.clone())?;
    let key_id = format!("{}#main-key", current.uri);
    site.db
        .save_actor(&piyowa::model::actors::Actor {
            id: 0,
            uri: current.uri.clone(),
            handle: format!("{name}@{host}"),
            confirmed: false,
            inbox: current.inbox.clone(),
            shared: current.shared.clone(),
            key_id: Some(key_id.clone()),
            public_key: old_key,
        })
        .await?;
    current.hold_delivery(&site.db).await?;
    let profile = json!({"type":"Person","id":current.uri,"preferredUsername":name,
        "webfinger":format!("acct:{name}@accounts.example"),"inbox":current.inbox,
        "endpoints":{"sharedInbox":current.shared},
        "publicKey":{"id":key_id,"owner":current.uri,"publicKeyPem":key}});
    Ok((old, current, profile))
}

pub async fn relay_cleanup(site: Site) -> Result<()> {
    let listener = peer::listen(&site, "relay.example").await?;
    let server = site.start().await?;
    get(&server, "/club/Board").await?;
    let writer = Author::register(&site.db, "writer").await?;
    let post = create(&writer, "published", &["Board"]);
    writer.post(&server, "/inbox", &post).await?;
    let outbox = "/club/Board/outbox?page=true";
    assert_eq!(
        get(&server, outbox).await?["orderedItems"][0]["object"],
        post["object"]["id"]
    );

    let (_, relay, profile) = rotating_author(&site, "relay.example", "relay").await?;
    let mut delete =
        json!({"@context":AS,"type":"Delete","actor":writer.uri,"object":post["object"]["id"]});
    writer.attest(&mut delete).await?;
    tokio::try_join!(relay.post(&server, "/inbox", &delete), async {
        let (socket, _) = peer::request(&listener, "GET /users/relay ").await?;
        site.cli(&["user", "cleanup", "--apply"]).await?;
        assert!(site.db.actor(&relay.uri).await?.is_none());
        peer::reply(socket, "200 OK", &profile.to_string()).await
    })?;
    assert!(site.db.actor(&relay.uri).await?.is_none());
    assert!(site.db.actor(&writer.uri).await?.is_some());
    assert_eq!(get(&server, outbox).await?["orderedItems"], json!([]));
    Ok(())
}

pub async fn author_cleanup(site: Site) -> Result<()> {
    let listener = peer::listen(&site, "author.example").await?;
    let server = site.start().await?;
    let board = get(&server, "/club/Board").await?["id"].clone();
    for name in ["writer", "reader"] {
        let (_, author, profile) = rotating_author(&site, "author.example", name).await?;
        let activity = if name == "writer" {
            create(&author, "published", &["Board"])
        } else {
            json!({"@context":AS,"type":"Follow","id":format!("{}/follow",author.uri),"actor":author.uri,"object":board})
        };
        let path = format!("GET /users/{name} ");
        let request = author.signed_request(
            "/inbox",
            "application/activity+json",
            serde_json::to_vec(&activity)?,
        )?;
        tokio::try_join!(
            response(&server, request, StatusCode::SERVICE_UNAVAILABLE),
            async {
                let (socket, _) = peer::request(&listener, &path).await?;
                site.cli(&["user", "cleanup", "--apply"]).await?;
                peer::reply(socket, "200 OK", &profile.to_string()).await
            }
        )?;
        assert!(site.db.actor(&author.uri).await?.is_none());
        tokio::try_join!(author.post(&server, "/inbox", &activity), async {
            let (socket, _) = peer::request(&listener, &path).await?;
            peer::reply(socket, "200 OK", &profile.to_string()).await
        })?;
        if name == "writer" {
            assert_eq!(
                get(&server, "/club/Board/outbox?page=true").await?["orderedItems"][0]["object"],
                activity["object"]["id"]
            );
        } else {
            assert_eq!(
                site.cli(&["user", "groups", &author.uri]).await?["groups"],
                json!(["Board"])
            );
        }
    }
    Ok(())
}

pub async fn closing_keys(site: Site) -> Result<()> {
    let listener = peer::listen(&site, "author.example").await?;
    let server = site.start().await?;
    get(&server, "/club/Board").await?;
    let relay = Author::register(&site.db, "relay").await?;
    for name in ["direct", "forwarded", "gone", "stale"] {
        let (old, author, profile) = rotating_author(&site, "author.example", name).await?;
        site.cli(&["follow", "add", &author.uri, "Board"]).await?;
        let mut close =
            json!({"@context":AS,"type":"Delete","actor":author.uri,"object":author.uri});
        let path = format!("GET /users/{name} ");
        if matches!(name, "gone" | "stale") {
            let cached = site
                .db
                .actor(&author.uri)
                .await?
                .context("missing account before rotation")?;
            let mut old_profile = profile.clone();
            old_profile["publicKey"]["publicKeyPem"] = cached.public_key.into();
            let request = author.signed_request(
                "/inbox",
                "application/activity+json",
                serde_json::to_vec(&close)?,
            )?;
            let origin = || async {
                let (socket, _) = peer::request(&listener, &path).await?;
                if name == "gone" {
                    peer::reply(socket, "410 Gone", "").await
                } else {
                    peer::reply(socket, "200 OK", &old_profile.to_string()).await
                }
            };
            tokio::try_join!(
                response(&server, request, StatusCode::SERVICE_UNAVAILABLE),
                origin()
            )?;
            let late = json!({"@context":AS,"type":"Update","actor":old.uri,"object":old_profile});
            let request = old.signed_request(
                "/inbox",
                "application/activity+json",
                serde_json::to_vec(&late)?,
            )?;
            let mut document = profile.clone();
            document.as_object_mut().unwrap().remove("webfinger");
            let mut update = json!({"@context":[AS,"https://w3id.org/security/v1"],"type":"Update","actor":old.uri,"object":document});
            old.attest(&mut update).await?;
            let sender = if name == "gone" { &old } else { &relay };
            tokio::try_join!(
                response(&server, request, StatusCode::SERVICE_UNAVAILABLE),
                async {
                    let (stale, _) = peer::request(&listener, &path).await?;
                    tokio::try_join!(sender.post(&server, "/inbox", &update), origin())?;
                    peer::reply(stale, "200 OK", &old_profile.to_string()).await
                }
            )?;
            let args = ["user", "fetch", &author.uri];
            let (fetch, ()) = tokio::try_join!(site.cli_output(&args), async {
                let (socket, _) = peer::request(&listener, &path).await?;
                peer::reply(socket, "200 OK", &old_profile.to_string()).await
            })?;
            assert!(!fetch.status.success());
            assert!(String::from_utf8_lossy(&fetch.stderr).contains("superseded signing key"));
            assert_eq!(
                site.db
                    .actor(&author.uri)
                    .await?
                    .context("missing rotated actor")?
                    .public_key,
                profile["publicKey"]["publicKeyPem"]
            );
            author.post(&server, "/inbox", &close).await?;
        } else {
            let signer = if name == "forwarded" {
                author.attest(&mut close).await?;
                &relay
            } else {
                &author
            };
            tokio::try_join!(signer.post(&server, "/inbox", &close), async {
                let (socket, _) = peer::request(&listener, &path).await?;
                peer::reply(socket, "200 OK", &profile.to_string()).await
            })?;
        }
        assert!(site.db.actor(&author.uri).await?.is_none());
        assert_eq!(
            site.db
                .count(
                    "select count(*) as n from piyowa_meta where name like 'old-key:%'",
                    &[]
                )
                .await?,
            0
        );
        assert_eq!(
            site.db
                .count("select count(*) as n from piyowa_follows", &[])
                .await?,
            0
        );
    }
    Ok(())
}

pub async fn banned_rotation(site: Site) -> Result<()> {
    let listener = peer::listen(&site, "author.example").await?;
    let server = site.start().await?;
    let board = get(&server, "/club/Board").await?["id"].clone();
    let relay = Author::register(&site.db, "relay").await?;
    for name in ["gone", "published"] {
        let (old, current, mut profile) = rotating_author(&site, "author.example", name).await?;
        let existing = create(&old, "before-ban", &["Board"]);
        old.post(&server, "/inbox", &existing).await?;
        site.cli(&["ban", "add", &old.uri, "--apply"]).await?;
        let close = json!({"@context":AS,"type":"Delete","actor":current.uri,"object":current.uri});
        let path = format!("GET /users/{name} ");
        let cached = site
            .db
            .actor(&old.uri)
            .await?
            .context("missing banned actor")?;
        profile.as_object_mut().unwrap().remove("webfinger");
        profile["preferredUsername"] = "renamed".into();
        profile["inbox"] = "https://changed.example/inbox".into();
        profile["endpoints"]["sharedInbox"] = "https://changed.example/shared".into();
        let mut update = json!({"@context":[AS,"https://w3id.org/security/v1"],"type":"Update","actor":old.uri,"object":profile});
        if name == "gone" {
            let request = current.signed_request(
                "/inbox",
                "application/activity+json",
                serde_json::to_vec(&close)?,
            )?;
            tokio::try_join!(
                response(&server, request, StatusCode::SERVICE_UNAVAILABLE),
                async {
                    let (socket, _) = peer::request(&listener, &path).await?;
                    peer::reply(socket, "410 Gone", "").await
                }
            )?;
            old.attest(&mut update).await?;
            relay.post(&server, "/inbox", &update).await?;
        } else {
            tokio::try_join!(current.post(&server, "/inbox", &update), async {
                let (socket, _) = peer::request(&listener, &path).await?;
                peer::reply(socket, "200 OK", &profile.to_string()).await
            })?;
        }
        let after = site
            .db
            .actor(&old.uri)
            .await?
            .context("lost banned actor")?;
        assert_eq!(after.public_key, profile["publicKey"]["publicKeyPem"]);
        assert_eq!(
            (after.handle, after.inbox, after.shared),
            (cached.handle, cached.inbox, cached.shared)
        );
        current
            .post(&server, "/inbox", &create(&current, "blocked", &["Board"]))
            .await?;
        let follow = json!({"@context":AS,"type":"Follow","id":format!("{}/follow",current.uri),"actor":current.uri,"object":board});
        current.post(&server, "/inbox", &follow).await?;
        assert_eq!(
            get(&server, "/club/Board/followers").await?["totalItems"],
            0
        );
        let entries = get(&server, "/club/Board/outbox?page=true").await?;
        assert_eq!(entries["orderedItems"].as_array().unwrap().len(), 1);
        assert_eq!(
            entries["orderedItems"][0]["object"],
            existing["object"]["id"]
        );
        current.post(&server, "/inbox", &close).await?;
        assert!(site.db.actor(&old.uri).await?.is_none());
        assert_eq!(get(&server, "/club/Board/outbox").await?["totalItems"], 0);
    }
    Ok(())
}

pub async fn concurrent_rotation(site: Site) -> Result<()> {
    let listener = peer::listen(&site, "author.example").await?;
    let server = site.start().await?;
    get(&server, "/club/Board").await?;
    for name in ["rotation", "request"] {
        let (old, current, profile) = rotating_author(&site, "author.example", name).await?;
        let cached = site.db.actor(&old.uri).await?.context("missing actor")?;
        let mut previous = profile.clone();
        previous["publicKey"]["publicKeyPem"] = cached.public_key.into();
        let path = format!("GET /users/{name} ");
        let args = ["user", "fetch", &old.uri];
        let (sender, activity) = if name == "rotation" {
            let mut doc = profile.clone();
            doc.as_object_mut().unwrap().remove("webfinger");
            let mut update = json!({"@context":[AS,"https://w3id.org/security/v1"],"type":"Update","actor":old.uri,"object":doc});
            old.attest(&mut update).await?;
            (&old, update)
        } else {
            (&current, create(&current, "published", &["Board"]))
        };
        tokio::try_join!(sender.post(&server, "/inbox", &activity), async {
            let (pending, _) = peer::request(&listener, &path).await?;
            tokio::try_join!(site.cli(&args), async {
                let (passive, _) = peer::request(&listener, &path).await?;
                peer::reply(passive, "200 OK", &profile.to_string()).await
            })?;
            assert_eq!(
                site.db.actor(&old.uri).await?.unwrap().public_key,
                profile["publicKey"]["publicKeyPem"]
            );
            peer::reply(pending, "200 OK", &profile.to_string()).await
        })?;
        let (stale, ()) = tokio::try_join!(site.cli_output(&args), async {
            let (socket, _) = peer::request(&listener, &path).await?;
            peer::reply(socket, "200 OK", &previous.to_string()).await
        })?;
        assert!(!stale.status.success());
        assert!(String::from_utf8_lossy(&stale.stderr).contains("superseded signing key"));
        assert_eq!(
            site.db.actor(&old.uri).await?.unwrap().public_key,
            profile["publicKey"]["publicKeyPem"]
        );
        if name == "request" {
            assert_eq!(
                get(&server, "/club/Board/outbox?page=true").await?["orderedItems"][0]["object"],
                activity["object"]["id"]
            );
        }
        let close = json!({"@context":AS,"type":"Delete","actor":current.uri,"object":current.uri});
        current.post(&server, "/inbox", &close).await?;
        assert!(site.db.actor(&old.uri).await?.is_none());
    }
    Ok(())
}

pub async fn returning_key(site: Site) -> Result<()> {
    let listener = peer::listen(&site, "author.example").await?;
    let mut server = site.start().await?;
    get(&server, "/club/Board").await?;
    let (old, current, profile) = rotating_author(&site, "author.example", "writer").await?;
    let cached = site.db.actor(&old.uri).await?.context("missing actor")?;
    let mut previous = profile.clone();
    previous["publicKey"]["publicKeyPem"] = cached.public_key.clone().into();
    let serve = |doc: Value| {
        let listener = &listener;
        async move {
            let (socket, _) = peer::request(listener, "GET /users/writer ").await?;
            peer::reply(socket, "200 OK", &doc.to_string()).await
        }
    };
    let update = json!({"@context":AS,"type":"Update","actor":old.uri,"object":profile});
    tokio::try_join!(old.post(&server, "/inbox", &update), serve(profile.clone()))?;
    let post = create(&old, "republished-key", &["Board"]);
    let request = old.signed_request(
        "/inbox",
        "application/activity+json",
        serde_json::to_vec(&post)?,
    )?;
    tokio::try_join!(
        response(&server, request, StatusCode::SERVICE_UNAVAILABLE),
        serve(previous.clone())
    )?;
    assert_eq!(get(&server, "/club/Board/outbox").await?["totalItems"], 0);
    {
        let mut c = site.db.pool.acquire().await?;
        assert_eq!(
            piyowa::model::execute(
                site.db.backend,
                &mut c,
                "update piyowa_meta set data='0' where name like ?",
                &[format!("old-key:{}:%", cached.id).as_str().into()]
            )
            .await?,
            1
        );
    }
    site.stop().await?;
    server = site.start().await?;
    tokio::try_join!(old.post(&server, "/inbox", &post), serve(previous))?;
    assert_eq!(
        get(&server, "/club/Board/outbox?page=true").await?["orderedItems"][0]["object"],
        post["object"]["id"]
    );
    tokio::try_join!(old.post(&server, "/inbox", &update), serve(profile))?;
    let close = json!({"@context":AS,"type":"Delete","actor":current.uri,"object":current.uri});
    current.post(&server, "/inbox", &close).await?;
    assert!(site.db.actor(&current.uri).await?.is_none());
    Ok(())
}

pub async fn evicted_close(site: Site) -> Result<()> {
    let listener = peer::listen(&site, "author.example").await?;
    let server = site.start().await?;
    get(&server, "/club/Board").await?;
    let (_, author, profile) = rotating_author(&site, "author.example", "writer").await?;
    let close = json!({"@context":AS,"type":"Delete","actor":author.uri,"object":author.uri});
    let post = create(&author, "late", &["Board"]);
    let (closed, finished) = tokio::sync::oneshot::channel();
    tokio::try_join!(
        async {
            author.post(&server, "/inbox", &close).await?;
            let _ = closed.send(());
            Ok::<_, anyhow::Error>(())
        },
        async {
            let (closing_key, _) = peer::request(&listener, "GET /users/writer ").await?;
            site.cli(&["user", "cleanup", "--apply"]).await?;
            assert!(site.db.actor(&author.uri).await?.is_none());
            tokio::try_join!(author.post(&server, "/inbox", &post), async {
                let (late_key, _) = peer::request(&listener, "GET /users/writer ").await?;
                peer::reply(closing_key, "200 OK", &profile.to_string()).await?;
                finished.await?;
                peer::reply(late_key, "200 OK", &profile.to_string()).await
            })?;
            Ok(())
        }
    )?;
    assert!(site.db.actor(&author.uri).await?.is_none());
    assert_eq!(
        get(&server, "/club/Board/outbox?page=true").await?["orderedItems"],
        json!([])
    );
    Ok(())
}

pub async fn in_flight(site: Site) -> Result<()> {
    let listener = peer::listen(&site, "reader.example").await?;
    let server = site.start().await?;
    get(&server, "/club/Board").await?;
    let writer = Author::register(&site.db, "writer").await?;
    let reader = Author::register(&site.db, "reader").await?;
    let mut remote = site
        .db
        .actor(&reader.uri)
        .await?
        .context("missing reader")?;
    remote.shared = "http://reader.example/inbox".into();
    site.db.save_actor(&remote).await?;
    site.cli(&["follow", "add", &reader.uri, "Board"]).await?;
    for action in ["withdraw", "delete", "close"] {
        let post = create(&writer, action, &["Board"]);
        let object = post["object"]["id"].as_str().unwrap();
        writer.post(&server, "/inbox", &post).await?;
        let (sending, bytes) = peer::request(&listener, "POST /inbox ").await?;
        let announce: Value = serde_json::from_slice(&bytes)?;
        assert_eq!(announce["type"], "Announce");
        assert_eq!(announce["object"], object);
        if action == "withdraw" {
            site.cli(&["club", "unannounce", "Board", object, "--apply"])
                .await?;
        } else {
            let deleted = if action == "close" {
                writer.uri.as_str()
            } else {
                object
            };
            writer
                .post(
                    &server,
                    "/inbox",
                    &json!({"@context":AS,"type":"Delete","actor":writer.uri,"object":deleted}),
                )
                .await?;
        }
        peer::reply(sending, "503 Service Unavailable", "").await?;
        let (sending, bytes) = peer::request(&listener, "POST /inbox ").await?;
        let undo: Value = serde_json::from_slice(&bytes)?;
        assert_eq!(undo["type"], "Undo");
        assert_eq!(undo["object"]["id"], announce["id"]);
        peer::reply(sending, "202 Accepted", "").await?;
        assert_eq!(
            get(&server, "/club/Board/outbox?page=true").await?["orderedItems"],
            json!([])
        );
    }
    assert!(site.db.actor(&writer.uri).await?.is_none());
    Ok(())
}

pub async fn late_refresh(site: Site) -> Result<()> {
    let listener = peer::listen(&site, "author.example").await?;
    let server = site.start().await?;
    let (user, key) = Author::unregistered(
        "http://author.example/users/writer".into(),
        "http://author.example/inbox".into(),
    )?;
    let key_id = format!("{}#main-key", user.uri);
    site.db
        .save_actor(&piyowa::model::actors::Actor {
            id: 0,
            uri: user.uri.clone(),
            handle: "writer@author.example".into(),
            confirmed: false,
            inbox: user.inbox.clone(),
            shared: user.shared.clone(),
            key_id: Some(key_id.clone()),
            public_key: key.clone(),
        })
        .await?;
    let profile = json!({"type":"Person","id":user.uri,"preferredUsername":"writer","inbox":user.inbox,"publicKey":{"id":key_id,"owner":user.uri,"publicKeyPem":key}});
    let update = json!({"@context":AS,"type":"Update","actor":user.uri,"object":profile});
    let close = json!({"@context":AS,"type":"Delete","actor":user.uri,"object":user.uri});
    tokio::try_join!(user.post(&server, "/inbox", &update), async {
        let (socket, _) = peer::request(&listener, "GET /users/writer ").await?;
        drop(listener);
        user.post(&server, "/inbox", &close).await?;
        peer::reply(socket, "200 OK", &profile.to_string()).await
    })?;
    assert!(site.db.actor(&user.uri).await?.is_none());
    Ok(())
}

pub async fn overlapping_discovery(site: Site) -> Result<()> {
    use piyowa::model::{execute, now};
    let listener = peer::listen(&site, "author.example").await?;
    let server = site.start().await?;
    get(&server, "/club/Board").await?;
    let (user, key) = Author::unregistered(
        "http://author.example/users/writer".into(),
        "https://delivery.example/inbox".into(),
    )?;
    let profile = json!({"type":"Person","id":user.uri,"preferredUsername":"writer","webfinger":"acct:writer@accounts.example","inbox":user.inbox,
        "endpoints":{"sharedInbox":user.shared},"publicKey":{"id":format!("{}#main-key",user.uri),"owner":user.uri,"publicKeyPem":key}});
    let mut c = site.db.pool.acquire().await?;
    execute(site.db.backend,&mut c,"insert into piyowa_peers(url,fails,fail_since,retry_at,idle_since,lease_until) values(?,0,0,0,0,?)",&[(&user.shared).into(),(now()+3600).into()]).await?;
    drop(c);
    let a = create(&user, "first", &["Board"]);
    let b = create(&user, "late", &["Board"]);
    let close = json!({"@context":AS,"type":"Delete","actor":user.uri,"object":user.uri});
    tokio::try_join!(
        user.post(&server, "/inbox", &a),
        user.post(&server, "/inbox", &b),
        async {
            let (first, _) = peer::request(&listener, "GET /users/writer ").await?;
            let (late, _) = peer::request(&listener, "GET /users/writer ").await?;
            drop(listener);
            assert!(site.db.actor(&user.uri).await?.is_none());
            let first_close = user.signed_request(
                "/inbox",
                "application/activity+json",
                serde_json::to_vec(&close)?,
            )?;
            response(&server, first_close, StatusCode::SERVICE_UNAVAILABLE).await?;
            peer::reply(first, "200 OK", &profile.to_string()).await?;
            tokio::time::timeout(std::time::Duration::from_secs(8), async {
                while site
                    .db
                    .count("select count(*) as n from piyowa_boosts", &[])
                    .await?
                    == 0
                {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            user.post(&server, "/inbox", &close).await?;
            peer::reply(late, "200 OK", &profile.to_string()).await
        }
    )?;
    assert!(site.db.actor(&user.uri).await?.is_none());
    assert_eq!(
        site.db
            .count(
                "select count(*) as n from piyowa_meta where name like 'actor-fetch:%'",
                &[]
            )
            .await?,
        0
    );
    assert_eq!(
        get(&server, "/club/Board/outbox?page=true").await?["orderedItems"],
        json!([])
    );
    Ok(())
}
