use piyowa::{activitypub, config::Config, model::groups::Group};
use serde_json::json;
use std::fs;
use tempfile::TempDir;

fn load(dir: &TempDir, body: &str) -> anyhow::Result<Config> {
    let path = dir.path().join("config.toml");
    fs::write(&path, body)?;
    Config::load(&path)
}

#[test]
fn configuration_and_federated_identity() {
    let fixture = TempDir::new().unwrap();
    let profile = Group {
        id: 4,
        name: "board".into(),
        nickname: None,
        terms: None,
        summary: None,
        avatar: None,
        banner: None,
        public_key: "public-pem".into(),
        private_key: "private-pem".into(),
        created: 0,
    };
    for (origin, name) in [
        ("https://ovo.st", "board"),
        ("https://Clubs.Example:443", "Board"),
        ("https://clubs.example:8443", "Board"),
    ] {
        let input = format!(
            "[server]\norigin='{origin}/'\nname='Test groups'\ndescription='Group directory'\ndefault_locale='zh-HK'\n[instance]\ntimezone='Asia/Hong_Kong'\n[database]\ntype='sqlite'"
        );
        let cfg = load(&fixture, &input).unwrap();
        let uri = format!("{origin}/club/{name}");
        assert_eq!(cfg.group_uri(name), uri);
        assert_eq!(cfg.server.name, "Test groups");
        assert_eq!(cfg.server.default_locale, "zh-HK");
        assert_eq!(cfg.instance.timezone, chrono_tz::Asia::Hong_Kong);
        let group = Group {
            name: name.into(),
            ..profile.clone()
        };
        let actor = activitypub::actor(&cfg, &group);
        assert_eq!(actor["id"], uri);
        assert_eq!(actor["url"], uri);
        assert_eq!(actor["publicKey"]["id"], format!("{uri}#main-key"));
        assert_eq!(actor["publicKey"]["owner"], uri);
        assert_eq!(actor["endpoints"]["sharedInbox"], format!("{origin}/inbox"));
        assert!(!actor.to_string().contains("private-pem"));
        let a = activitypub::announce(
            &uri,
            "42",
            0,
            "https://writer.example/u",
            "https://writer.example/p",
        );
        let undo = activitypub::undo(
            &uri,
            "42",
            0,
            "https://writer.example/u",
            "https://writer.example/p",
        );
        assert_eq!(a["id"], format!("{uri}/activity#42/announce"));
        assert_eq!(undo["object"]["id"], a["id"]);
        assert_eq!(undo["id"], format!("{uri}/activity#42/undo"));
        assert_eq!(a["to"], json!([format!("{uri}/followers")]));
    }
}
#[test]
fn password_file_is_relative_to_configuration() {
    let fixture = TempDir::new().unwrap();
    fs::create_dir(fixture.path().join("secrets")).unwrap();
    fs::write(fixture.path().join("secrets/db"), "p%@ /茅\r\n").unwrap();
    let cfg = "[server]\norigin='https://clubs.example'\n[database]\nhost='db'\nuser='user'\nname='clubs'\npassword_file='secrets/db'\n";
    assert!(load(&fixture, cfg).is_ok());
    assert!(load(&fixture, &cfg.replace("secrets/db", "secrets/missing")).is_err());
    assert!(load(&fixture, &(cfg.to_owned() + "password='second-value'")).is_err());
    for origin in [
        "http://example.org",
        "https://example.org/club",
        "https://user@example.org",
        "https://example.org?host=x",
    ] {
        assert!(load(&fixture, &cfg.replace("https://clubs.example", origin)).is_err());
    }
}
