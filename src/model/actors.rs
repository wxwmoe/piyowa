use super::{Backend, Db, execute, next_id, now, number, one, optional, string};
use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use sqlx::{AnyConnection, any::AnyRow};
#[derive(PartialEq, Clone, Copy)]
pub(crate) enum KeySource {
    Profile,
    VerifiedRequest,
    SignedRotation,
}
const KEY_PROPAGATION_SECONDS: i64 = 300;
pub(crate) enum ActorSnapshot {
    Existing {
        id: i64,
        key_id: Option<String>,
        public_key: String,
    },
    Missing {
        removal: Option<String>,
        expires: i64,
    },
}
#[derive(Debug)]
pub(crate) enum LookupInterrupted {
    Expired,
    Changed,
    StaleKey,
}
impl std::fmt::Display for LookupInterrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Expired => "actor lookup expired",
            Self::Changed => "actor cache changed during lookup",
            Self::StaleKey => "origin still serves a superseded signing key",
        })
    }
}
impl std::error::Error for LookupInterrupted {}
fn marker_key(prefix: &str, uri: &str) -> String {
    format!("{prefix}:{:x}", Sha256::digest(uri.as_bytes()))
}
fn fingerprint(pem: &str) -> Option<String> {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let key = openssl::pkey::PKey::public_key_from_pem(pem.as_bytes()).ok()?;
    Some(URL_SAFE_NO_PAD.encode(Sha256::digest(key.public_key_to_der().ok()?)))
}
pub(crate) fn same_key(left: &str, right: &str) -> bool {
    left == right || fingerprint(left).is_some_and(|key| Some(key) == fingerprint(right))
}
#[derive(Clone)]
pub struct Actor {
    pub id: i64,
    pub uri: String,
    pub handle: String,
    pub confirmed: bool,
    pub inbox: String,
    pub shared: String,
    pub key_id: Option<String>,
    pub public_key: String,
}
impl Actor {
    pub(crate) fn snapshot(&self) -> ActorSnapshot {
        ActorSnapshot::Existing {
            id: self.id,
            key_id: self.key_id.clone(),
            public_key: self.public_key.clone(),
        }
    }
    pub fn read(r: &AnyRow) -> Result<Self> {
        Ok(Self {
            id: number(r, "id")?,
            uri: string(r, "uri")?,
            handle: string(r, "handle")?,
            confirmed: number(r, "confirmed")? > 0,
            inbox: string(r, "inbox")?,
            shared: string(r, "shared_inbox")?,
            key_id: optional(r, "key_id")?,
            public_key: string(r, "public_key")?,
        })
    }
}
impl Db {
    async fn actor_marker(&self, c: &mut AnyConnection, key: &str) -> Result<Option<String>> {
        one(
            self.backend,
            c,
            "select data from piyowa_meta where name=?",
            &[key.into()],
        )
        .await?
        .map(|r| string(&r, "data"))
        .transpose()
    }
    pub(crate) async fn actor_snapshot(
        &self,
        uri: &str,
        known: Option<&Actor>,
        lifetime: i64,
    ) -> Result<ActorSnapshot> {
        if let Some(actor) = known {
            return Ok(actor.snapshot());
        }
        let mut tx = self.write().await?;
        self.lock_sequence(&mut tx, "actors").await?;
        let removal = self
            .actor_marker(&mut tx, &marker_key("actor-removed", uri))
            .await?;
        let expires = now().saturating_add(lifetime);
        let deadline = format!("{expires:020}");
        let key = marker_key("actor-fetch", uri);
        if self.actor_marker(&mut tx, &key).await?.as_deref() < Some(deadline.as_str()) {
            self.write_actor_marker(&mut tx, &key, &deadline).await?;
        }
        tx.commit().await?;
        Ok(ActorSnapshot::Missing { removal, expires })
    }
    pub(crate) async fn actor_lookup_pending(&self, uri: &str) -> Result<bool> {
        let mut c = self.pool.acquire().await?;
        let deadline = self
            .actor_marker(&mut c, &marker_key("actor-fetch", uri))
            .await?;
        Ok(deadline.is_some_and(|d| d > format!("{:020}", now())))
    }
    pub(crate) async fn expire_actor_lookups(&self, t: i64) -> Result<()> {
        let mut tx = self.write().await?;
        self.lock_sequence(&mut tx, "actors").await?;
        execute(
            self.backend,
            &mut tx,
            "delete from piyowa_meta where name like 'actor-fetch:%' and data<=?",
            &[format!("{t:020}").as_str().into()],
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }
    async fn write_actor_marker(
        &self,
        c: &mut AnyConnection,
        key: &str,
        value: &str,
    ) -> Result<()> {
        let conflict = if self.backend == Backend::Mysql {
            "on duplicate key update data=?"
        } else {
            "on conflict(name) do update set data=?"
        };
        execute(
            self.backend,
            c,
            &format!("insert into piyowa_meta(name,data) values(?,?) {conflict}"),
            &[key.into(), value.into(), value.into()],
        )
        .await?;
        Ok(())
    }
    pub(crate) async fn record_actor_removal(
        &self,
        c: &mut AnyConnection,
        uri: &str,
        id: i64,
    ) -> Result<()> {
        self.forget_actor_keys(c, id).await?;
        self.write_actor_marker(c, &marker_key("actor-removed", uri), &id.to_string())
            .await
    }
    pub(crate) async fn forget_actor_keys(&self, c: &mut AnyConnection, id: i64) -> Result<()> {
        execute(
            self.backend,
            c,
            "delete from piyowa_meta where name like ?",
            &[format!("old-key:{id}:%").as_str().into()],
        )
        .await?;
        Ok(())
    }
    pub(crate) async fn recently_superseded_key(&self, id: i64, pem: &str) -> Result<bool> {
        let Some(key) = fingerprint(pem) else {
            return Ok(false);
        };
        let mut c = self.pool.acquire().await?;
        Ok(self
            .actor_marker(&mut c, &format!("old-key:{id}:{key}"))
            .await?
            .map(|stamp| stamp.parse::<i64>())
            .transpose()?
            .is_some_and(|until| now() < until))
    }
    async fn replace_actor_key(
        &self,
        c: &mut AnyConnection,
        id: i64,
        from: &str,
        to: &str,
        source: KeySource,
    ) -> Result<()> {
        if same_key(from, to) {
            return Ok(());
        }
        if let Some(key) = fingerprint(to) {
            let name = format!("old-key:{id}:{key}");
            if let Some(stamp) = self.actor_marker(c, &name).await? {
                anyhow::ensure!(
                    source == KeySource::SignedRotation
                        || (source == KeySource::VerifiedRequest
                            && now() >= stamp.parse::<i64>()?),
                    LookupInterrupted::StaleKey
                );
                execute(
                    self.backend,
                    c,
                    "delete from piyowa_meta where name=?",
                    &[name.as_str().into()],
                )
                .await?;
            }
        }
        if source != KeySource::Profile
            && let Some(key) = fingerprint(from)
        {
            self.write_actor_marker(
                c,
                &format!("old-key:{id}:{key}"),
                &(now() + KEY_PROPAGATION_SECONDS).to_string(),
            )
            .await?;
        }
        Ok(())
    }
    async fn actor_was_removed(&self, c: &mut AnyConnection, uri: &str, id: i64) -> Result<bool> {
        let last = self
            .actor_marker(c, &marker_key("actor-removed", uri))
            .await?
            .map(|value| value.parse::<i64>())
            .transpose()?;
        Ok(last.is_some_and(|removed| removed >= id))
    }
    pub(crate) async fn close_evicted_actor(&self, actor: &Actor) -> Result<()> {
        let mut tx = self.write().await?;
        self.lock_sequence(&mut tx, "actors").await?;
        if !self
            .actor_was_removed(&mut tx, &actor.uri, actor.id)
            .await?
        {
            anyhow::ensure!(
                self.actor_on(&mut tx, &actor.uri).await?.is_none(),
                LookupInterrupted::Changed
            );
            self.record_actor_removal(&mut tx, &actor.uri, actor.id)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }
    pub(crate) async fn lock_inbox_author(
        &self,
        c: &mut AnyConnection,
        actor: &Actor,
    ) -> Result<bool> {
        if self.lock_actor(c, actor.id).await? {
            return Ok(true);
        }
        anyhow::ensure!(
            self.actor_was_removed(c, &actor.uri, actor.id).await?,
            LookupInterrupted::Changed
        );
        Ok(false)
    }
    pub(crate) async fn update_actor_key(
        &self,
        actor: &Actor,
        key_id: &str,
        pem: &str,
        source: KeySource,
    ) -> Result<Option<Actor>> {
        let mut tx = self.write().await?;
        if !self.lock_inbox_author(&mut tx, actor).await? {
            tx.rollback().await?;
            return Ok(None);
        }
        let mut current = self
            .actor_on(&mut tx, &actor.uri)
            .await?
            .context("missing locked actor")?;
        let already_current =
            current.key_id.as_deref() == Some(key_id) && same_key(&current.public_key, pem);
        anyhow::ensure!(
            already_current
                || (current.key_id == actor.key_id
                    && same_key(&current.public_key, &actor.public_key)),
            LookupInterrupted::Changed
        );
        self.replace_actor_key(&mut tx, actor.id, &actor.public_key, pem, source)
            .await?;
        if !already_current {
            execute(
                self.backend,
                &mut tx,
                "update piyowa_actors set key_id=?,public_key=? where id=?",
                &[key_id.into(), pem.into(), actor.id.into()],
            )
            .await?;
            current.key_id = Some(key_id.into());
            current.public_key = pem.into();
        }
        tx.commit().await?;
        Ok(Some(current))
    }
    pub(crate) async fn lock_actor(&self, c: &mut AnyConnection, id: i64) -> Result<bool> {
        Ok(one(
            self.backend,
            c,
            &format!(
                "select id from piyowa_actors where id=?{}",
                self.backend.for_update()
            ),
            &[id.into()],
        )
        .await?
        .is_some())
    }
    pub async fn actor_on(&self, c: &mut AnyConnection, uri: &str) -> Result<Option<Actor>> {
        one(
            self.backend,
            c,
            "select * from piyowa_actors where uri=?",
            &[uri.into()],
        )
        .await?
        .as_ref()
        .map(Actor::read)
        .transpose()
    }
    pub async fn actor(&self, uri: &str) -> Result<Option<Actor>> {
        let mut c = self.pool.acquire().await?;
        self.actor_on(&mut c, uri).await
    }
    pub async fn save_actor(&self, a: &Actor) -> Result<Actor> {
        self.store_actor(a, None, KeySource::Profile)
            .await?
            .context("missing saved actor")
    }
    pub(crate) async fn store_actor(
        &self,
        a: &Actor,
        expected: Option<ActorSnapshot>,
        source: KeySource,
    ) -> Result<Option<Actor>> {
        let inbox = crate::activitypub::inbox_url(&a.inbox)?;
        let shared = crate::activitypub::inbox_url(&a.shared).unwrap_or_else(|_| inbox.clone());
        let b = self.backend;
        let mut tx = self.write().await?;
        self.lock_sequence(&mut tx, "actors").await?;
        let row = one(
            b,
            &mut tx,
            &format!(
                "select id,key_id,public_key from piyowa_actors where uri=?{}",
                b.for_update()
            ),
            &[(&a.uri).into()],
        )
        .await?;
        let old = row.as_ref().map(|r| number(r, "id")).transpose()?;
        let current_key = row.as_ref().map(|r| string(r, "public_key")).transpose()?;
        let current_id = row
            .as_ref()
            .map(|r| optional(r, "key_id"))
            .transpose()?
            .flatten();
        let different_key = current_key
            .as_ref()
            .is_some_and(|key| current_id != a.key_id || !same_key(key, &a.public_key));
        let initial = matches!(expected, Some(ActorSnapshot::Missing { .. }));
        let stale = match &expected {
            Some(ActorSnapshot::Existing { id, .. }) if Some(*id) != old => {
                anyhow::ensure!(
                    self.actor_was_removed(&mut tx, &a.uri, *id).await?,
                    LookupInterrupted::Changed
                );
                true
            }
            Some(ActorSnapshot::Existing {
                public_key, key_id, ..
            }) => {
                anyhow::ensure!(
                    !different_key
                        || (&current_id == key_id
                            && current_key
                                .as_ref()
                                .is_some_and(|key| same_key(key, public_key))),
                    LookupInterrupted::Changed
                );
                false
            }
            Some(ActorSnapshot::Missing { removal, expires }) => {
                anyhow::ensure!(*expires > now(), LookupInterrupted::Expired);
                let retired = self
                    .actor_marker(&mut tx, &marker_key("actor-removed", &a.uri))
                    .await?
                    != *removal;
                anyhow::ensure!(retired || !different_key, LookupInterrupted::Changed);
                retired
            }
            None => false,
        };
        if stale {
            tx.rollback().await?;
            return Ok(None);
        }
        if let Some(id) = old {
            let previous = match &expected {
                Some(ActorSnapshot::Existing { public_key, .. })
                    if source == KeySource::VerifiedRequest =>
                {
                    Some(public_key)
                }
                _ => current_key.as_ref(),
            };
            if let Some(key) = previous {
                self.replace_actor_key(&mut tx, id, key, &a.public_key, source)
                    .await?;
            }
            execute(b,&mut tx,"update piyowa_actors set handle=case when confirmed=0 then ? else handle end,inbox=?,shared_inbox=?,key_id=?,public_key=?,refreshed=? where id=?",&[(&a.handle).into(),(&inbox).into(),(&shared).into(),a.key_id.as_deref().into(),(&a.public_key).into(),now().into(),id.into()]).await?;
            execute(
                b,
                &mut tx,
                "delete from piyowa_handle_candidates where actor_id=?",
                &[id.into()],
            )
            .await?;
        } else {
            let new = next_id(b, &mut tx, "actors").await?;
            execute(b,&mut tx,"insert into piyowa_actors(id,handle,uri,inbox,shared_inbox,key_id,public_key,created,refreshed,confirmed) values(?,?,?,?,?,?,?,?,?,0)",&[new.into(),(&a.handle).into(),(&a.uri).into(),(&inbox).into(),(&shared).into(),a.key_id.as_deref().into(),(&a.public_key).into(),now().into(),now().into()]).await?;
        }
        let result = self
            .actor_on(&mut tx, &a.uri)
            .await?
            .context("missing saved actor")?;
        if result.handle != a.handle {
            execute(
                b,
                &mut tx,
                "insert into piyowa_handle_candidates(actor_id,handle) values(?,?)",
                &[result.id.into(), (&a.handle).into()],
            )
            .await?;
        }
        if initial {
            execute(
                b,
                &mut tx,
                "delete from piyowa_meta where name=?",
                &[marker_key("actor-fetch", &a.uri).as_str().into()],
            )
            .await?;
        }
        tx.commit().await?;
        Ok(Some(result))
    }
}
