use crate::config::{Config, Database};
use anyhow::{Context, Result, bail, ensure};
use sqlx::{
    Any, AnyConnection, AnyPool, Row, Transaction,
    any::{AnyPoolOptions, AnyRow},
};
use sqlx::{ConnectOptions, Connection, TypeInfo, ValueRef};
use std::time::{SystemTime, UNIX_EPOCH};

pub use crate::config::DatabaseType as Backend;
pub(super) const SCHEMA: i64 = 2;
#[derive(Clone)]
pub struct Db {
    pub pool: AnyPool,
    pub backend: Backend,
}
pub enum Param<'a> {
    Text(&'a str),
    Int(i64),
    Bytes(&'a [u8]),
    Null,
}
impl<'a> From<&'a str> for Param<'a> {
    fn from(s: &'a str) -> Self {
        Self::Text(s)
    }
}
impl<'a> From<&'a String> for Param<'a> {
    fn from(s: &'a String) -> Self {
        Self::Text(s)
    }
}
impl From<i64> for Param<'_> {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}
impl<'a> From<Option<&'a str>> for Param<'a> {
    fn from(s: Option<&'a str>) -> Self {
        s.map(Self::Text).unwrap_or(Self::Null)
    }
}
impl<'a> From<&'a [u8]> for Param<'a> {
    fn from(v: &'a [u8]) -> Self {
        Self::Bytes(v)
    }
}
pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
pub fn number(r: &AnyRow, key: &str) -> Result<i64> {
    Ok(r.try_get(key)?)
}
pub fn string(r: &AnyRow, key: &str) -> Result<String> {
    if r.try_get_raw(key)?.type_info().name() == "BLOB" {
        return Ok(String::from_utf8(r.try_get(key)?)?);
    }
    Ok(r.try_get(key)?)
}
pub fn optional(r: &AnyRow, key: &str) -> Result<Option<String>> {
    if r.try_get_raw(key)?.is_null() {
        Ok(None)
    } else {
        string(r, key).map(Some)
    }
}
impl Backend {
    fn sql(self, sql: &str) -> String {
        if self != Self::Postgres {
            return sql.to_owned();
        }
        let mut n = 0;
        let mut out = String::with_capacity(sql.len());
        for ch in sql.chars() {
            if ch == '?' {
                n += 1;
                out.push('$');
                out.push_str(&n.to_string())
            } else {
                out.push(ch)
            }
        }
        out
    }
    pub fn for_update(self) -> &'static str {
        if self == Self::Sqlite {
            ""
        } else {
            " for update"
        }
    }
    pub fn insert_ignore(self, table: &str, cols: &str, values: &str, unique: &str) -> String {
        match self {
            Self::Mysql => format!(
                "insert into {table} ({cols}) values ({values}) on duplicate key update {unique}={unique}"
            ),
            _ => format!("insert into {table} ({cols}) values ({values}) on conflict do nothing"),
        }
    }
    pub(super) fn schema(self) -> &'static str {
        match self {
            Self::Mysql => include_str!("mysql/migrations/0001_piyowa.sql"),
            Self::Postgres => include_str!("postgres/migrations/0001_piyowa.sql"),
            Self::Sqlite => include_str!("sqlite/migrations/0001_piyowa.sql"),
        }
    }
}
fn query<'a>(
    sql: &'a str,
    params: &'a [Param<'a>],
) -> sqlx::query::Query<'a, Any, sqlx::any::AnyArguments<'a>> {
    let mut q = sqlx::query(sql);
    for p in params {
        q = match p {
            Param::Text(v) => q.bind(*v),
            Param::Int(v) => q.bind(*v),
            Param::Bytes(v) => q.bind(*v),
            Param::Null => q.bind(Option::<String>::None),
        }
    }
    q
}
pub async fn execute(
    b: Backend,
    c: &mut AnyConnection,
    sql: &str,
    params: &[Param<'_>],
) -> Result<u64> {
    let s = b.sql(sql);
    Ok(query(&s, params).execute(c).await?.rows_affected())
}
pub async fn rows(
    b: Backend,
    c: &mut AnyConnection,
    sql: &str,
    params: &[Param<'_>],
) -> Result<Vec<AnyRow>> {
    let s = b.sql(sql);
    Ok(query(&s, params).fetch_all(c).await?)
}
pub async fn one(
    b: Backend,
    c: &mut AnyConnection,
    sql: &str,
    params: &[Param<'_>],
) -> Result<Option<AnyRow>> {
    let s = b.sql(sql);
    Ok(query(&s, params).fetch_optional(c).await?)
}
pub async fn next_id(b: Backend, c: &mut AnyConnection, table: &str) -> Result<i64> {
    ensure!(
        execute(
            b,
            c,
            "update piyowa_sequences set value=value+1 where name=?",
            &[table.into()]
        )
        .await?
            == 1,
        "missing counter {table}"
    );
    number(
        &one(
            b,
            c,
            "select value from piyowa_sequences where name=?",
            &[table.into()],
        )
        .await?
        .context("counter removed")?,
        "value",
    )
}
impl Db {
    pub(crate) async fn lock_sequence(&self, c: &mut AnyConnection, name: &str) -> Result<()> {
        one(
            self.backend,
            c,
            &format!(
                "select value from piyowa_sequences where name=?{}",
                self.backend.for_update()
            ),
            &[name.into()],
        )
        .await?
        .with_context(|| format!("missing {name} sequence"))?;
        Ok(())
    }
    pub async fn connect(settings: &Database, max_connections: u32) -> Result<Self> {
        sqlx::any::install_default_drivers();
        let backend = settings.backend;
        let opts = sqlx::any::AnyConnectOptions::from_url(&settings.connection_url()?)?
            .disable_statement_logging();
        let pool = AnyPoolOptions::new()
            .max_connections(max_connections)
            .after_connect(move |c, _| {
                Box::pin(async move {
                    if backend == Backend::Sqlite {
                        for sql in [
                            "pragma busy_timeout=5000",
                            "pragma foreign_keys=on",
                            "pragma journal_mode=wal",
                        ] {
                            sqlx::query(sql).execute(&mut *c).await?;
                        }
                    }
                    Ok(())
                })
            })
            .connect_with(opts)
            .await
            .context("open database")?;
        Ok(Self { pool, backend })
    }
    pub async fn write(&self) -> Result<Transaction<'static, Any>> {
        Ok(if self.backend == Backend::Sqlite {
            self.pool.begin_with("BEGIN IMMEDIATE").await?
        } else {
            self.pool.begin().await?
        })
    }
    pub async fn has_table(&self, c: &mut AnyConnection, name: &str) -> Result<bool> {
        let sql = match self.backend {
            Backend::Mysql => {
                "select 1 from information_schema.tables where table_schema=database() and table_name=?"
            }
            Backend::Postgres => {
                "select 1 from information_schema.tables where table_schema=current_schema() and table_name=?"
            }
            Backend::Sqlite => "select name from sqlite_master where type='table' and name=?",
        };
        Ok(one(self.backend, c, sql, &[name.into()]).await?.is_some())
    }
    pub async fn ready(&self) -> Result<bool> {
        let mut c = self.pool.acquire().await?;
        self.ready_on(&mut c).await
    }
    pub async fn migrate(&self, cfg: &Config) -> Result<()> {
        let mut c = self.pool.acquire().await?;
        let legacy = self.backend == Backend::Mysql && self.has_table(&mut c, "meta").await?;
        let installed = self.schema_version(&mut c).await?.is_some();
        if legacy && !installed {
            bail!("existing wxwClub database requires migrate wxwclub --check or --apply")
        }
        if installed {
            self.check_identity_on(&mut c, cfg, false).await?;
        }
        self.initialize(&mut c, true).await?;
        drop(c);
        self.bind_identity(cfg).await
    }
    pub(super) async fn ready_on(&self, c: &mut AnyConnection) -> Result<bool> {
        Ok(self.schema_version(c).await? == Some(SCHEMA))
    }
    pub(super) async fn schema_version(&self, c: &mut AnyConnection) -> Result<Option<i64>> {
        if !self.has_table(c, "piyowa_meta").await? {
            return Ok(None);
        }
        Ok(one(
            self.backend,
            c,
            "select data from piyowa_meta where name='schema'",
            &[],
        )
        .await?
        .map(|r| string(&r, "data"))
        .transpose()?
        .map(|s| s.parse())
        .transpose()?)
    }
    pub(super) async fn initialize(&self, c: &mut AnyConnection, activate: bool) -> Result<()> {
        let b = self.backend;
        if let Some(version) = self.schema_version(c).await? {
            ensure!(
                matches!(version, 1 | SCHEMA),
                "unsupported Piyowa schema {version}"
            );
            if version == 1 {
                if let Some(issue) = self.invalid_endpoint(c, false).await? {
                    bail!("invalid inbox address at {issue}");
                }
                self.additional_tables(c).await?;
                let mut tx = if b == Backend::Sqlite {
                    c.begin_with("BEGIN IMMEDIATE").await?
                } else {
                    c.begin().await?
                };
                let version = one(
                    b,
                    &mut tx,
                    &format!(
                        "select data from piyowa_meta where name='schema'{}",
                        b.for_update()
                    ),
                    &[],
                )
                .await?
                .context("missing schema")?;
                if string(&version, "data")? == "1" {
                    self.normalize_endpoints(&mut tx).await?;
                    execute(
                        b,
                        &mut tx,
                        "update piyowa_meta set data=? where name='schema'",
                        &[(&SCHEMA.to_string()).into()],
                    )
                    .await?;
                }
                tx.commit().await?;
            } else if b == Backend::Mysql {
                self.ensure_mysql_relay_proofs(c).await?;
            }
            return Ok(());
        }
        for statement in b
            .schema()
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            execute(b, c, statement, &[]).await?;
        }
        self.additional_tables(c).await?;
        let insert = b.insert_ignore("piyowa_sequences", "name,value", "?,0", "name");
        for name in [
            "groups",
            "actors",
            "follows",
            "activities",
            "boosts",
            "jobs",
            "deliveries",
            "notices",
        ] {
            execute(b, c, &insert, &[name.into()]).await?;
        }
        if activate {
            execute(
                b,
                c,
                &b.insert_ignore("piyowa_meta", "name,data", "'schema',?", "name"),
                &[(&SCHEMA.to_string()).into()],
            )
            .await?;
        }
        Ok(())
    }
    async fn additional_tables(&self, c: &mut AnyConnection) -> Result<()> {
        let table_options = if self.backend == Backend::Mysql {
            " engine=InnoDB default charset=utf8mb4 collate=utf8mb4_bin"
        } else {
            ""
        };
        execute(self.backend,c,&format!("create table if not exists piyowa_relay_proofs(job_id bigint primary key, digest varchar(64) not null, foreign key(job_id) references piyowa_jobs(id) on delete cascade){table_options}"),&[]).await?;
        if self.backend == Backend::Mysql {
            self.ensure_mysql_relay_proofs(c).await?;
        }
        execute(self.backend, c, &format!("create table if not exists piyowa_handle_candidates(
                actor_id bigint primary key, handle varchar(255) not null,
                foreign key(actor_id) references piyowa_actors(id) on delete cascade){table_options}"), &[]).await?;
        Ok(())
    }
    async fn ensure_mysql_relay_proofs(&self, c: &mut AnyConnection) -> Result<()> {
        let b = Backend::Mysql;
        let engine = one(b,c,"select engine as engine from information_schema.tables where table_schema=database() and table_name='piyowa_relay_proofs'",&[]).await?.context("missing relay proof table")?;
        if !string(&engine, "engine")?.eq_ignore_ascii_case("InnoDB") {
            execute(b, c, "alter table piyowa_relay_proofs engine=InnoDB", &[]).await?;
        }
        let cascade = "select 1 from information_schema.key_column_usage k join information_schema.referential_constraints r on r.constraint_schema=k.constraint_schema and r.table_name=k.table_name and r.constraint_name=k.constraint_name where k.table_schema=database() and k.table_name='piyowa_relay_proofs' and k.column_name='job_id' and k.referenced_table_schema=database() and k.referenced_table_name='piyowa_jobs' and k.referenced_column_name='id' and r.delete_rule='CASCADE'";
        if one(b, c, cascade, &[]).await?.is_none() {
            execute(b,c,"delete p from piyowa_relay_proofs p left join piyowa_jobs j on j.id=p.job_id where j.id is null or j.category<>'relay' or binary p.digest<>binary sha2(j.payload,256)",&[]).await?;
            let added = execute(b,c,"alter table piyowa_relay_proofs add constraint piyowa_relay_proof_job foreign key(job_id) references piyowa_jobs(id) on delete cascade",&[]).await;
            if let Err(error) = added
                && one(b, c, cascade, &[]).await?.is_none()
            {
                return Err(error);
            }
        }
        Ok(())
    }
}
