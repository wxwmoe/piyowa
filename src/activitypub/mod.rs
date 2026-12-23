use crate::{
    config::{Config, valid_group},
    model::groups::Group,
};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
pub mod linked_data;
pub const AS: &str = "https://www.w3.org/ns/activitystreams";
pub const PUBLIC: &str = "https://www.w3.org/ns/activitystreams#Public";
pub fn id(v: &Value) -> Option<&str> {
    v.as_str().or_else(|| v.get("id").and_then(Value::as_str))
}
pub fn values(v: &Value) -> std::slice::Iter<'_, Value> {
    match v {
        Value::Array(a) => a.iter(),
        Value::Null => [].iter(),
        _ => std::slice::from_ref(v).iter(),
    }
}
pub fn activity_type(v: &Value) -> Option<&str> {
    values(&v["type"]).find_map(Value::as_str)
}
pub fn text_field<'a>(object: &'a Value, key: &str, map: &str) -> Option<&'a str> {
    let translations = object[map]
        .as_object()
        .into_iter()
        .flat_map(|languages| languages.values())
        .flat_map(values);
    values(&object[key])
        .chain(translations)
        .find_map(|v| v.as_str().or_else(|| v["@value"].as_str()))
}
pub fn instant(t: i64) -> String {
    DateTime::<Utc>::from_timestamp(t, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}
pub fn group_name<'a>(cfg: &Config, uri: &'a str) -> Option<&'a str> {
    let name = uri
        .strip_prefix(&cfg.server.origin)?
        .strip_prefix("/club/")?;
    valid_group(name).then_some(name)
}
pub fn actor(cfg: &Config, g: &Group) -> Value {
    let uri = cfg.group_uri(&g.name);
    let system = g.name.eq_ignore_ascii_case(&cfg.groups.system_name);
    let (name, summary) = g.display(cfg);
    let mut v = json!({
        "@context": [AS, "https://w3id.org/security/v1", {
            "toot": "http://joinmastodon.org/ns#",
            "featured": {"@id": "toot:featured", "@type": "@id"},
            "featuredTags": {"@id": "toot:featuredTags", "@type": "@id"},
            "devices": {"@id": "toot:devices", "@type": "@id"},
            "manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
            "discoverable": "toot:discoverable"
        }],
        "id": uri,
        "type": if system { "Service" } else { "Group" },
        "url": uri,
        "preferredUsername": g.name,
        "name": name,
        "summary": summary,
        "published": instant(g.created),
        "manuallyApprovesFollowers": system,
        "discoverable": false,
        "inbox": format!("{uri}/inbox"),
        "outbox": format!("{uri}/outbox"),
        "followers": format!("{uri}/followers"),
        "following": format!("{uri}/following"),
        "featured": format!("{uri}/collections/featured"),
        "featuredTags": format!("{uri}/collections/tags"),
        "devices": format!("{uri}/collections/devices"),
        "endpoints": {"sharedInbox": format!("{}/inbox", cfg.server.origin)},
        "publicKey": {"id": format!("{uri}#main-key"), "owner": uri, "publicKeyPem": g.public_key},
        "tag": [],
        "attachment": []
    });
    for (field, src) in [
        ("icon", g.avatar.as_deref().unwrap_or(&cfg.profiles.avatar)),
        ("image", g.banner.as_deref().unwrap_or(&cfg.profiles.banner)),
    ] {
        if !src.is_empty() {
            v[field] = json!({"type":"Image","url":src});
        }
    }
    v
}
pub fn announce(group: &str, identity: &str, published: i64, author: &str, object: &str) -> Value {
    json!({"@context":AS,"id":format!("{group}/activity#{identity}/announce"),"type":"Announce","actor":group,"published":instant(published),"to":[format!("{group}/followers")],"cc":[author,PUBLIC],"object":object})
}
pub fn undo(group: &str, identity: &str, published: i64, author: &str, object: &str) -> Value {
    let mut original = announce(group, identity, published, author, object);
    original.as_object_mut().unwrap().remove("@context");
    json!({"@context":AS,"id":format!("{group}/activity#{identity}/undo"),"type":"Undo","actor":group,"to":[PUBLIC],"object":original})
}
pub(crate) fn inbox_url(raw: &str) -> anyhow::Result<String> {
    let url = url::Url::parse(raw)?;
    let authority = raw
        .split_once("://")
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case(url.scheme()))
        .and_then(|(_, rest)| rest.split(['/', '?', '#']).next())
        .unwrap_or_default();
    anyhow::ensure!(
        !authority.is_empty()
            && !authority.contains('@')
            && !raw
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || c == '\\')
            && matches!(url.scheme(), "https" | "http")
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
            && url.as_str().len() <= 255,
        "invalid inbox URL"
    );
    Ok(url.into())
}

#[cfg(test)]
mod tests {
    use super::inbox_url;

    #[test]
    fn inbox_keys_preserve_distinct_request_targets() {
        assert_eq!(
            inbox_url("HTTPS://PEER.example:443?").unwrap(),
            "https://peer.example/?"
        );
        assert_eq!(
            inbox_url("http://Peer.example:8080/Case/%2f?Q=+").unwrap(),
            "http://peer.example:8080/Case/%2f?Q=+"
        );
        for raw in [
            "https://peer.example/inbox#part",
            "https://@peer.example/inbox",
            "https:////peer.example",
        ] {
            assert!(inbox_url(raw).is_err());
        }
    }
}
