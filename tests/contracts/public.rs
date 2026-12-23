use super::{
    inbox::create,
    support::{Author, ORIGIN, Site, get, response},
};
use anyhow::{Context, Result, ensure};
use axum::{
    body::Body,
    http::{Request, StatusCode, header},
};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::net::SocketAddr;

pub async fn discovery(site: Site) -> Result<()> {
    let server = site.start().await?;
    get(&server, "/club/system").await?;
    for (path, code) in [
        ("/club/missing/followers", StatusCode::NOT_FOUND),
        ("/club/missing/outbox?page=wrong", StatusCode::BAD_REQUEST),
        ("/club/reserved", StatusCode::NOT_FOUND),
    ] {
        response(&server, Request::get(path).body(Body::empty())?, code).await?;
    }
    response(
        &server,
        Request::put("/club/board").body(Body::empty())?,
        StatusCode::METHOD_NOT_ALLOWED,
    )
    .await?;
    assert_eq!(
        get(&server, "/nodeinfo/2.0").await?["usage"]["users"]["total"],
        1
    );
    let path = "/.well-known/webfinger?resource=acct:Board@LOCAL.example";
    let (headers, body) = response(
        &server,
        Request::get(path).body(Body::empty())?,
        StatusCode::OK,
    )
    .await?;
    assert_eq!(headers[header::CONTENT_TYPE], "application/jrd+json");
    assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");
    let jrd: Value = serde_json::from_slice(&body)?;
    let actor = format!("{ORIGIN}/club/Board");
    assert_eq!(jrd["subject"], "acct:Board@local.example");
    assert!(
        jrd["links"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["rel"] == "self" && v["href"] == actor)
    );
    let (headers, _) = response(
        &server,
        Request::get("/.well-known/webfinger?resource=acct:Board@else.example")
            .body(Body::empty())?,
        StatusCode::NOT_FOUND,
    )
    .await?;
    assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");

    let profile = get(&server, "/club/board").await?;
    assert_eq!(profile["type"], "Group");
    assert_eq!(profile["id"], actor);
    assert_eq!(profile["publicKey"]["id"], format!("{actor}#main-key"));
    assert_eq!(
        profile["endpoints"]["sharedInbox"],
        format!("{ORIGIN}/inbox")
    );
    let (headers, body) = response(
        &server,
        Request::get("/club/board")
            .header("accept", "text/html, application/activity+json;q=0.2")
            .header("accept-language", "ja")
            .body(Body::empty())?,
        StatusCode::OK,
    )
    .await?;
    assert!(
        headers[header::CONTENT_TYPE]
            .to_str()?
            .starts_with("text/html")
    );
    assert_eq!(headers[header::CONTENT_LANGUAGE], "ja");
    assert_eq!(headers[header::VARY], "Accept, Accept-Language");
    assert!(std::str::from_utf8(&body)?.contains("<html lang=\"ja\">"));
    let (headers, body) = response(
        &server,
        Request::head("/club/Board")
            .header("accept", "application/activity+json, text/html;q=0.1")
            .body(Body::empty())?,
        StatusCode::OK,
    )
    .await?;
    assert_eq!(headers[header::CONTENT_TYPE], "application/activity+json");
    assert!(body.is_empty());
    for (part, t) in [
        ("inbox", "OrderedCollection"),
        ("followers", "OrderedCollection"),
        ("following", "OrderedCollection"),
        ("collections/featured", "OrderedCollection"),
        ("collections/tags", "Collection"),
        ("collections/devices", "Collection"),
    ] {
        let c = get(&server, &format!("/club/Board/{part}")).await?;
        assert_eq!(c["id"], format!("{actor}/{part}"));
        assert_eq!(c["type"], t);
        assert_eq!(c["totalItems"], 0);
        assert_eq!(
            c[if t == "Collection" {
                "items"
            } else {
                "orderedItems"
            }],
            json!([])
        );
    }
    assert_eq!(get(&server, "/club/system").await?["type"], "Service");
    let discovery = get(&server, "/.well-known/nodeinfo").await?;
    assert_eq!(
        discovery["links"][0]["href"],
        format!("{ORIGIN}/nodeinfo/2.0")
    );
    let node = get(&server, "/nodeinfo/2.0").await?;
    assert_eq!(
        node["software"],
        json!({"name":"piyowa","version":env!("CARGO_PKG_VERSION")})
    );
    assert_eq!(node["usage"]["users"]["total"], 2);
    Ok(())
}

async fn walk(server: &SocketAddr, start: &str, direction: &str) -> Result<Vec<String>> {
    let mut next = Some(start.to_string());
    let mut visited = HashSet::new();
    let mut result = Vec::new();
    while let Some(url) = next {
        ensure!(
            visited.insert(url.clone()) && visited.len() <= 4,
            "cyclic page link: {url}"
        );
        let page = get(
            server,
            url.strip_prefix(ORIGIN).context("foreign page link")?,
        )
        .await?;
        assert_eq!(page["id"], url);
        assert_eq!(page["partOf"], format!("{ORIGIN}/club/board/outbox"));
        let items = page["orderedItems"]
            .as_array()
            .context("missing orderedItems")?;
        ensure!(
            items.len() <= 20 && (visited.len() == 1 || !items.is_empty()),
            "invalid linked page"
        );
        let mut objects = items
            .iter()
            .map(|r| r["object"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        if direction == "prev" {
            objects.reverse();
        }
        result.extend(objects);
        next = page[direction].as_str().map(str::to_owned);
    }
    Ok(result)
}

pub async fn pagination(site: Site) -> Result<()> {
    let server = site.start().await?;
    let writer = Author::register(&site.db, "writer").await?;
    get(&server, "/club/board").await?;
    let mut objects = Vec::new();
    for n in 0..=41 {
        if n > 0 {
            let post = create(&writer, &n.to_string(), &["board"]);
            writer.post(&server, "/inbox", &post).await?;
            objects.push(post["object"]["id"].as_str().unwrap().to_owned());
        }
        if [0, 1, 20, 21, 40, 41].contains(&n) {
            sqlx::query("update piyowa_boosts set created=1700000000")
                .execute(&site.db.pool)
                .await?;
            let index = get(&server, "/club/board/outbox").await?;
            assert_eq!(index["totalItems"], n);
            assert_eq!(
                walk(&server, index["first"].as_str().unwrap(), "next").await?,
                objects.iter().rev().cloned().collect::<Vec<_>>()
            );
            assert_eq!(
                walk(&server, index["last"].as_str().unwrap(), "prev").await?,
                objects
            );
        }
    }
    for query in [
        "max=1.2",
        "page=last&min=2.1",
        "page=true&min=2.1&max=2.1",
        "page=true&min=2.x",
    ] {
        response(
            &server,
            Request::get(format!("/club/board/outbox?{query}")).body(Body::empty())?,
            StatusCode::BAD_REQUEST,
        )
        .await?;
    }
    Ok(())
}
