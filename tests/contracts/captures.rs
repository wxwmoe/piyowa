use super::support::{Author, ORIGIN, Site, fixture, get};
use anyhow::{Context, Result};
use piyowa::{activitypub::PUBLIC, model::groups::Page};
use serde_json::{Value, json};
use std::fs;

fn context(uri: &str) -> Option<&'static str> {
    match uri {
        "https://gotosocial.org/ns" => Some(include_str!(
            "../fixtures/activitypub/contexts/gotosocial.jsonld"
        )),
        "https://remote.example/schemas/litepub-0.1.jsonld" => Some(include_str!(
            "../fixtures/activitypub/contexts/litepub.jsonld"
        )),
        _ => None,
    }
}

fn offline_body(raw: Vec<u8>, doc: &mut Value) -> Result<Vec<u8>> {
    let Some(terms) = doc["@context"].as_array_mut() else {
        return Ok(raw);
    };
    if !terms.iter().any(|v| v.as_str().and_then(context).is_some()) {
        return Ok(raw);
    }
    let mut expanded = Vec::new();
    for term in std::mem::take(terms) {
        if let Some(text) = term.as_str().and_then(context) {
            let definition: Value = serde_json::from_str(text)?;
            expanded.extend(piyowa::activitypub::values(&definition["@context"]).cloned());
        } else {
            expanded.push(term);
        }
    }
    *terms = expanded;
    Ok(serde_json::to_vec(doc)?)
}

pub async fn submissions(site: Site) -> Result<()> {
    let server = site.start().await?;
    let alice = Author::on_host(&site.db, "alice", "remote.example").await?;
    let group_uri = format!("{ORIGIN}/club/test");
    get(&server, "/club/test").await?;
    let group = site
        .db
        .group(&site.config, "test", false)
        .await?
        .context("missing group")?;
    let cases = [
        ("mastodon/note", "@test test", None),
        ("mastodon/question", "@test test", None),
        ("misskey/note", "@test@local.example test", None),
        (
            "misskey/note-hashtag",
            "@test@local.example test #test",
            None,
        ),
        (
            "misskey/note-cw",
            "@test@local.example test",
            Some("CW TEST"),
        ),
        ("misskey/question", "@test@local.example test", None),
        ("gotosocial/note", "@test test", None),
        ("gotosocial/note-cw", "@test test", Some("CW TEST")),
        ("gotosocial/note-markdown", "@test **test**```test```", None),
        ("gotosocial/question", "@test test", None),
        ("pleroma/note", "@test test", Some("")),
        ("pleroma/note-cw", "@test test", Some("CW TEST")),
        ("pleroma/note-html", "@test test test", Some("")),
    ];
    for (index, (name, content, summary)) in cases.into_iter().enumerate() {
        let raw = fs::read(fixture(&format!("activitypub/{name}.json")))?;
        let mut doc: Value = serde_json::from_slice(&raw)?;
        let bytes = offline_body(raw, &mut doc)?;
        let media = if name.starts_with("gotosocial/") {
            "application/ld+json; profile=\"https://www.w3.org/ns/activitystreams\""
        } else {
            "application/activity+json"
        };
        alice
            .post_bytes(&server, "/inbox", media, bytes)
            .await
            .with_context(|| name)?;
        let entries = site.db.entries(group.id, Page::First).await?;
        assert_eq!(entries.items.len(), index + 1, "{name}");
        let entry = &entries.items[0];
        assert_eq!(entry.object, doc["object"]["id"], "{name}");
        assert_eq!(entry.actor, alice.uri, "{name}");
        assert_eq!(entry.content, content, "{name}");
        assert_eq!(entry.summary.as_deref(), summary, "{name}");
        let page = get(&server, "/club/test/outbox?page=true").await?;
        let announce = &page["orderedItems"][0];
        assert_eq!(announce["type"], "Announce", "{name}");
        assert_eq!(announce["object"], entry.object, "{name}");
        assert_eq!(
            announce["to"],
            json!([format!("{group_uri}/followers")]),
            "{name}"
        );
        assert_eq!(announce["cc"], json!([alice.uri, PUBLIC]), "{name}");
        assert_eq!(site.db.count("select count(*) as n from piyowa_jobs j join piyowa_deliveries d on d.job_id=j.id where j.activity_uri=? and d.target=?", &[announce["id"].as_str().unwrap().into(), (&alice.shared).into()]).await?,1,"{name}");
    }
    Ok(())
}
