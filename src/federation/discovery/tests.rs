use super::*;
use std::future::ready;

#[tokio::test]
async fn renamed_handle_requires_the_same_actor() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cfg: Config = serde_json::from_value(json!({"server":{"origin":"https://local.example"},
        "database":{"type":"sqlite","path":dir.path().join("identity.db")}}))?;
    let db = Db::connect(&cfg.database, 1).await?;
    db.migrate(&cfg).await?;
    let uri = "https://identity.example/people/1";
    let mut document = Actor {
        id: 0,
        uri: uri.into(),
        handle: "old@identity.example".into(),
        confirmed: false,
        inbox: format!("{uri}/inbox"),
        shared: format!("{uri}/inbox"),
        key_id: None,
        public_key: String::new(),
    };
    let original = db.save_actor(&document).await?;
    assert!(db.find_user(&original.handle).await.is_err());
    assert_eq!(db.find_user(uri).await?.id, original.id);
    let verified = |handle| ready(Ok((handle, uri.to_owned())));
    confirm_with(&db, &original, &original.handle, verified)
        .await?
        .context("initial confirmation failed")?;
    document.handle = advertised_handle(
        &json!({"webfinger":"acct:new@accounts.example","preferredUsername":"unchanged"}),
        "identity.example",
    )?;
    assert_eq!(document.handle, "new@accounts.example");
    let old = db.save_actor(&document).await?;
    assert_eq!(old.handle, original.handle);
    let canon = "new@canonical.example";
    let lookup = |handle: String| {
        let target = if handle == canon {
            "https://other.example/people/1"
        } else {
            uri
        };
        ready(Ok((canon.to_owned(), target.to_owned())))
    };
    assert_eq!(
        confirm_with(&db, &old, &document.handle, lookup).await?,
        None
    );
    assert_eq!(db.actor(uri).await?.unwrap().handle, original.handle);
    assert_eq!(
        db.count(
            "select count(*) as n from piyowa_handle_candidates where actor_id=? and handle=?",
            &[old.id.into(), (&document.handle).into()]
        )
        .await?,
        1
    );
    assert_eq!(
        confirm_with(&db, &old, &original.handle, verified).await?,
        None
    );
    let lookup = |handle: String| {
        assert!(handle == document.handle || handle == canon);
        ready(Ok((canon.to_owned(), uri.to_owned())))
    };
    assert_eq!(
        confirm_with(&db, &old, &document.handle, lookup)
            .await?
            .as_deref(),
        Some(canon)
    );
    let saved = db.actor(uri).await?.unwrap();
    assert_eq!((saved.id, saved.handle.as_str()), (original.id, canon));
    assert_eq!(db.find_user(canon).await?.id, original.id);
    let mut replacement = document.clone();
    replacement.uri = "https://identity.example/people/2".into();
    replacement.handle = canon.into();
    let second = db.save_actor(&replacement).await?;
    let replacement_uri = second.uri.clone();
    confirm_with(&db, &second, canon, |handle| {
        ready(Ok((handle, replacement_uri.clone())))
    })
    .await?
    .context("duplicate name was not transferred")?;
    assert!(second.id > original.id);
    assert!(!db.actor(uri).await?.unwrap().confirmed);
    assert_eq!(db.find_user(canon).await?.id, second.id);
    assert_eq!(
        db.count("select count(*) as n from piyowa_handle_candidates", &[])
            .await?,
        0
    );
    Ok(())
}
