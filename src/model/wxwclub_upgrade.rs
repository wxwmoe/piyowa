use crate::{
    config::Config,
    model::{Backend, Db, Param, execute, number, one, rows, string},
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use sqlx::{AnyConnection, Connection};

struct Table {
    source: &'static str,
    target: &'static str,
    key: &'static str,
    fields: &'static [(&'static str, &'static str)],
}
const TABLES: &[Table] = &[
    Table {
        source: "clubs",
        target: "groups",
        key: "cid",
        fields: &[
            ("id", "s.cid"),
            ("name", "s.name"),
            ("lookup_name", "lower(s.name)"),
            ("nickname", "s.nickname"),
            ("terms", "s.infoname"),
            ("summary", "s.summary"),
            ("avatar", "s.avatar"),
            ("banner", "s.banner"),
            ("public_key", "s.public_key"),
            ("private_key", "s.private_key"),
            ("created", "s.timestamp"),
        ],
    },
    Table {
        source: "users",
        target: "actors",
        key: "uid",
        fields: &[
            ("id", "s.uid"),
            ("handle", "s.name"),
            ("uri", "s.actor"),
            ("inbox", "s.inbox"),
            ("shared_inbox", "s.shared_inbox"),
            ("key_id", "null"),
            ("public_key", "s.public_key"),
            ("created", "s.timestamp"),
            ("refreshed", "s.refresh"),
            ("confirmed", "s.webfinger"),
        ],
    },
    Table {
        source: "followers",
        target: "follows",
        key: "id",
        fields: &[
            ("id", "s.id"),
            ("group_id", "s.cid"),
            ("actor_id", "s.uid"),
            ("created", "s.timestamp"),
        ],
    },
    Table {
        source: "activities",
        target: "activities",
        key: "id",
        fields: &[
            ("id", "s.id"),
            ("author_id", "s.uid"),
            ("activity_type", "s.type"),
            ("object_uri", "s.object"),
            ("public_id", "cast(s.id as char)"),
            ("groups_json", "s.clubs"),
            ("updated", "s.updated"),
            ("polled", "s.polled"),
            ("created", "s.timestamp"),
        ],
    },
    Table {
        source: "announces",
        target: "boosts",
        key: "id",
        fields: &[
            ("id", "s.id"),
            ("group_id", "s.cid"),
            ("actor_id", "s.uid"),
            ("activity_id", "s.activity"),
            ("summary", "s.summary"),
            ("content", "s.content"),
            ("created", "s.timestamp"),
        ],
    },
    Table {
        source: "tasks",
        target: "jobs",
        key: "tid",
        fields: &[
            ("id", "s.tid"),
            ("group_id", "s.cid"),
            ("category", "s.type"),
            ("payload", "cast(s.jsonld as binary)"),
            (
                "activity_uri",
                "if(json_valid(s.jsonld),json_unquote(json_extract(s.jsonld,'$.id')),null)",
            ),
            (
                "object_uri",
                "if(json_valid(s.jsonld),coalesce(json_unquote(json_extract(s.jsonld,'$.object.id')),if(json_type(json_extract(s.jsonld,'$.object'))='STRING',json_unquote(json_extract(s.jsonld,'$.object')),null)),null)",
            ),
            ("created", "s.timestamp"),
        ],
    },
    Table {
        source: "queues",
        target: "deliveries",
        key: "id",
        fields: &[
            ("id", "s.id"),
            ("job_id", "s.tid"),
            ("category", "s.type"),
            ("target", "s.target"),
            ("due", "s.due_at"),
            ("retries", "s.retries"),
        ],
    },
    Table {
        source: "endpoints",
        target: "peers",
        key: "url",
        fields: &[
            ("url", "s.url"),
            ("fails", "s.fails"),
            ("fail_since", "s.fail_since"),
            ("retry_at", "s.retry_at"),
            ("next_at", "s.next_at"),
            ("follow_at", "s.follow_at"),
            ("notice_at", "s.notice_at"),
            ("announce_at", "s.announce_at"),
            ("relay_at", "s.relay_at"),
            ("idle_since", "s.idle_since"),
            ("lease_until", "0"),
            ("token", "null"),
        ],
    },
    Table {
        source: "dns",
        target: "dns",
        key: "host",
        fields: &[
            ("host", "s.host"),
            ("ips", "s.ips"),
            ("checked_at", "s.checked_at"),
            ("lock_until", "0"),
            ("token", "null"),
        ],
    },
    Table {
        source: "notices",
        target: "notices",
        key: "id",
        fields: &[
            ("id", "s.id"),
            ("actor_id", "s.uid"),
            ("notice_type", "s.type"),
            ("note", "s.note"),
            ("object_uri", "s.object"),
            ("created", "s.timestamp"),
        ],
    },
    Table {
        source: "blacklist",
        target: "blocked",
        key: "target",
        fields: &[
            ("target", "s.target"),
            ("created", "s.created_at"),
            ("check_at", "s.check_at"),
            ("checks", "s.checks"),
            ("restore_pending", "s.restore_pending_at"),
            ("lease_until", "0"),
            ("token", "null"),
        ],
    },
    Table {
        source: "bans",
        target: "bans",
        key: "target",
        fields: &[
            ("target", "s.target"),
            ("target_type", "s.type"),
            ("groups_json", "s.clubs"),
            ("reason", "s.reason"),
            ("created", "s.timestamp"),
        ],
    },
];
const B: Backend = Backend::Mysql;
async fn scalar(c: &mut AnyConnection, sql: &str, args: &[Param<'_>]) -> Result<i64> {
    number(
        &one(B, c, sql, args).await?.context("missing aggregate")?,
        "n",
    )
}
async fn metadata(c: &mut AnyConnection, name: &str) -> Result<Option<String>> {
    one(
        B,
        c,
        "select data from piyowa_meta where name=?",
        &[name.into()],
    )
    .await?
    .as_ref()
    .map(|r| string(r, "data"))
    .transpose()
}
async fn unverifiable_actor_deletes(c: &mut AnyConnection) -> Result<Value> {
    let sql = "select count(distinct q.tid) as jobs, count(*) as deliveries,
               count(distinct q.target) as targets, min(q.tid) as first_job
        from (select tid, json_unquote(json_extract(doc,'$.type')) as activity_type,
                json_unquote(coalesce(json_extract(doc,'$.actor.id'),json_extract(doc,'$.actor'))) as actor_uri,
                json_unquote(coalesce(json_extract(doc,'$.object.id'),json_extract(doc,'$.object'))) as object_uri
              from (select tid,if(json_valid(jsonld),jsonld,'{}') as doc from tasks where type='relay') t) d
        join queues q on q.tid=d.tid
        left join users u on u.actor=cast(d.actor_uri as char character set ascii) and binary u.actor=binary d.actor_uri
        where binary d.activity_type=binary 'Delete' and binary d.actor_uri=binary d.object_uri
        and (u.uid is null or nullif(trim(u.public_key),'') is null)";
    let row = one(B, c, sql, &[]).await?.context("missing relay counts")?;
    let jobs = number(&row, "jobs")?;
    let first_job = (jobs > 0).then(|| number(&row, "first_job")).transpose()?;
    Ok(
        json!({"jobs":jobs,"deliveries":number(&row,"deliveries")?,"targets":number(&row,"targets")?,"first_job":first_job}),
    )
}
async fn store(c: &mut AnyConnection, name: &str, data: &str) -> Result<()> {
    execute(
        B,
        c,
        "insert into piyowa_meta(name,data) values(?,?) on duplicate key update data=?",
        &[name.into(), data.into(), data.into()],
    )
    .await?;
    Ok(())
}
impl Table {
    fn columns(&self) -> String {
        self.fields
            .iter()
            .map(|(k, _)| (*k).to_owned())
            .collect::<Vec<_>>()
            .join(",")
    }
    fn projection(&self) -> String {
        self.fields
            .iter()
            .map(|(_, v)| *v)
            .collect::<Vec<_>>()
            .join(",")
    }
    async fn verify(&self, c: &mut AnyConnection) -> Result<i64> {
        let src = self.source;
        let dst = self.target;
        let (key, source_key) = self.fields[0];
        let equal = self
            .fields
            .iter()
            .map(|(name, expr)| format!("(binary t.{name} <=> binary ({expr}))"))
            .collect::<Vec<_>>()
            .join(" and ");
        let mismatch = format!(
            "select 1 as n from {src} s left join piyowa_{dst} t on t.{key}={source_key} where t.{key} is null or not ({equal}) limit 1"
        );
        ensure!(
            one(B, c, &mismatch, &[]).await?.is_none(),
            "content mismatch importing {src}"
        );
        let count = scalar(c, &format!("select count(*) as n from {src}"), &[]).await?;
        ensure!(
            count == scalar(c, &format!("select count(*) as n from piyowa_{dst}"), &[]).await?,
            "row count mismatch importing {src}"
        );
        Ok(count)
    }
    async fn copy(&self, c: &mut AnyConnection) -> Result<()> {
        let src = self.source;
        let dst = self.target;
        let pk = self.key;
        let marker = format!("import:{src}");
        let mut cursor = metadata(c, &marker).await?;
        loop {
            let start = if cursor.is_some() {
                format!("where s.{pk}>?")
            } else {
                String::new()
            };
            let mut params = Vec::new();
            if let Some(value) = &cursor {
                params.push(value.into());
            }
            let mut tx = c.begin().await?;
            let end=one(B,&mut tx,&format!("select cast(x.k as char character set utf8mb4) as last_key from (select s.{pk} as k from {src} s {start} order by s.{pk} limit 256) x order by x.k desc limit 1"),&params).await?;
            let Some(end) = end else {
                tx.rollback().await?;
                return Ok(());
            };
            let end = string(&end, "last_key")?;
            let relation = if cursor.is_some() { "and" } else { "where" };
            params.push((&end).into());
            let sql = format!(
                "insert into piyowa_{dst} ({}) select {} from {src} s {start} {relation} s.{pk}<=? order by s.{pk}",
                self.columns(),
                self.projection()
            );
            execute(B, &mut tx, &sql, &params)
                .await
                .with_context(|| format!("import {src}"))?;
            store(&mut tx, &marker, &end).await?;
            tx.commit().await?;
            cursor = Some(end);
        }
    }
}
async fn source_constraints(c: &mut AnyConnection) -> Result<()> {
    use std::collections::BTreeSet;
    let tables = "'clubs','users','activities','followers','announces','tasks','queues','endpoints','dns','notices','blacklist','bans','meta'";
    let indexes=rows(B,c,&format!("select table_name as tbl,index_name as idx,group_concat(column_name order by seq_in_index separator ',') as cols from information_schema.statistics where table_schema=database() and table_name in ({tables}) and non_unique=0 and sub_part is null group by table_name,index_name"),&[]).await?;
    let mut keys = BTreeSet::new();
    let mut primary = BTreeSet::new();
    for row in indexes {
        let cols = (string(&row, "tbl")?, string(&row, "cols")?);
        if string(&row, "idx")? == "PRIMARY" {
            primary.insert(cols.clone());
        }
        keys.insert(cols);
    }
    for (table, key) in TABLES
        .iter()
        .map(|t| (t.source, t.key))
        .chain([("meta", "name")])
    {
        ensure!(
            primary.contains(&(table.to_owned(), key.to_owned())),
            "missing source primary key on {table}.{key}"
        );
    }
    for (table, cols) in [
        ("clubs", "name"),
        ("users", "actor"),
        ("activities", "object"),
        ("followers", "cid,uid"),
        ("announces", "cid,activity"),
        ("queues", "tid,target"),
    ] {
        ensure!(
            keys.contains(&(table.into(), cols.into())),
            "missing source unique key on {table} ({cols})"
        );
    }
    let relations=rows(B,c,&format!("select k.table_name as tbl,k.column_name as col,k.referenced_table_name as parent,k.referenced_column_name as pk from information_schema.key_column_usage k join information_schema.referential_constraints r on r.constraint_schema=k.constraint_schema and r.table_name=k.table_name and r.constraint_name=k.constraint_name where k.table_schema=database() and k.referenced_table_schema=database() and k.table_name in ({tables}) and r.delete_rule='CASCADE'"),&[]).await?;
    let mut refs = BTreeSet::new();
    for row in relations {
        refs.insert((
            string(&row, "tbl")?,
            string(&row, "col")?,
            string(&row, "parent")?,
            string(&row, "pk")?,
        ));
    }
    for (table, col, parent, pk) in [
        ("activities", "uid", "users", "uid"),
        ("followers", "uid", "users", "uid"),
        ("followers", "cid", "clubs", "cid"),
        ("announces", "uid", "users", "uid"),
        ("announces", "cid", "clubs", "cid"),
        ("announces", "activity", "activities", "id"),
        ("tasks", "cid", "clubs", "cid"),
        ("queues", "tid", "tasks", "tid"),
        ("notices", "uid", "users", "uid"),
    ] {
        ensure!(
            refs.contains(&(table.into(), col.into(), parent.into(), pk.into())),
            "missing source relation {table}.{col} to {parent}.{pk}"
        );
    }
    Ok(())
}
impl Db {
    pub async fn upgrade_wxwclub(&self, cfg: &Config, apply: bool) -> Result<Value> {
        ensure!(
            self.backend == B,
            "wxwClub upgrade requires database.type = mysql"
        );
        let mut c = self.pool.acquire().await?.detach();
        if apply {
            ensure!(
                scalar(
                    &mut c,
                    "select cast(get_lock('wxwclub_migrate',0) as signed) as n",
                    &[]
                )
                .await?
                    == 1,
                "another migration is running"
            );
        }
        let r = one(B, &mut c, "select value from meta where name='schema'", &[])
            .await?
            .context("missing wxwClub schema")?;
        let version = string(&r, "value")?;
        if version == "9"
            && matches!(
                self.schema_version(&mut c).await?,
                Some(1 | super::backend::SCHEMA)
            )
            && metadata(&mut c, "wxwclub:source").await?.is_some()
        {
            ensure!(
                metadata(&mut c, "origin").await?.as_deref() == Some(&cfg.server.origin)
                    && metadata(&mut c, "system").await?.as_deref()
                        == Some(&cfg.groups.system_name),
                "configured identity differs from this upgrade"
            );
            if apply {
                self.initialize(&mut c, true).await?;
            }
            return Ok(
                json!({"state":"active","origin":cfg.server.origin,"source_schema":metadata(&mut c,"wxwclub:source").await?}),
            );
        }
        ensure!(
            matches!(version.as_str(), "7" | "8"),
            "expected wxwClub schema 7 or 8"
        );
        let server = string(
            &one(B, &mut c, "select version() as v", &[])
                .await?
                .context("missing server version")?,
            "v",
        )?;
        ensure!(
            server.starts_with("5.7.") || server.starts_with("8.0.") || server.starts_with("8.4."),
            "unsupported source MySQL version"
        );
        if server.starts_with("8.") {
            execute(
                B,
                &mut c,
                "set session information_schema_stats_expiry=0",
                &[],
            )
            .await?;
        }
        source_constraints(&mut c).await?;
        let mut counts = serde_json::Map::new();
        for t in TABLES {
            let engine=one(B,&mut c,"select engine as engine from information_schema.tables where table_schema=database() and table_name=?",&[t.source.into()]).await?.context("missing source table")?;
            ensure!(
                string(&engine, "engine")?.eq_ignore_ascii_case("innodb"),
                "source {} must use InnoDB",
                t.source
            );
            rows(
                B,
                &mut c,
                &format!("select {} from {} s limit 0", t.projection(), t.source),
                &[],
            )
            .await?;
            counts.insert(
                t.source.into(),
                scalar(
                    &mut c,
                    &format!("select count(*) as n from {}", t.source),
                    &[],
                )
                .await?
                .into(),
            );
        }
        for (table, col, old, new) in [
            ("users", "actor", "ascii_general_ci", "ascii_bin"),
            ("activities", "object", "utf8mb4_general_ci", "utf8mb4_bin"),
            ("notices", "object", "ascii_general_ci", "utf8mb4_bin"),
        ] {
            let column = one(
                B,
                &mut c,
                "select collation_name as collation_name,
                        cast(column_type='varchar(255)' and is_nullable='NO'
                             and column_default is null and extra='' as signed) as legacy_definition
                 from information_schema.columns
                 where table_schema=database() and table_name=? and column_name=?",
                &[table.into(), col.into()],
            )
            .await?
            .context("missing identity column")?;
            let actual = string(&column, "collation_name")?;
            let legacy_ascii = (table, col, actual.as_str())
                == ("activities", "object", "ascii_general_ci")
                && number(&column, "legacy_definition")? == 1;
            ensure!(
                actual == new || (version == "7" && (actual == old || legacy_ascii)),
                "unexpected identity collation for {table}.{col}"
            );
        }
        let system = cfg.group_uri(&cfg.groups.system_name);
        ensure!(one(B,&mut c,"select id from notices where note is not null and binary note <> binary concat(cast(? as binary),_binary'/notice/',id) limit 1",&[(&system).into()]).await?.is_none(),"system identity differs from historical notice URLs");
        let mismatch = "select t.tid from tasks t join clubs g on g.cid=t.cid where t.type in ('follow','announce','notice') and binary json_unquote(json_extract(if(json_valid(t.jsonld),t.jsonld,'{}'),'$.actor')) <> binary concat(cast(? as binary),_binary'/club/',cast(g.name as binary)) limit 1";
        ensure!(
            one(B, &mut c, mismatch, &[(&cfg.server.origin).into()])
                .await?
                .is_none(),
            "public origin or group spelling differs from queued activities"
        );
        let existing = self.has_table(&mut c, "piyowa_meta").await?;
        let source = if existing {
            metadata(&mut c, "wxwclub:source").await?
        } else {
            None
        };
        if let Some(previous) = &source {
            ensure!(
                previous == &version
                    && metadata(&mut c, "origin").await?.as_deref() == Some(&cfg.server.origin)
                    && metadata(&mut c, "system").await?.as_deref()
                        == Some(&cfg.groups.system_name),
                "interrupted migration has different source or identity"
            );
        } else {
            let tables=scalar(&mut c,"select count(*) as n from information_schema.tables where table_schema=database() and left(table_name,7)='piyowa_'",&[]).await?;
            if existing && tables == 1 {
                let columns=rows(B,&mut c,"select column_name as col, data_type as datatype, column_key as keytype, cast(coalesce(character_maximum_length,0) as signed) as width from information_schema.columns where table_schema=database() and table_name='piyowa_meta' and is_nullable='NO' and collation_name='utf8mb4_bin' order by ordinal_position",&[]).await?;
                let own = columns.len() == 2
                    && string(&columns[0], "col")? == "name"
                    && string(&columns[0], "datatype")? == "varchar"
                    && number(&columns[0], "width")? == 96
                    && string(&columns[0], "keytype")? == "PRI"
                    && string(&columns[1], "col")? == "data"
                    && string(&columns[1], "datatype")? == "mediumtext";
                ensure!(
                    own && scalar(&mut c, "select count(*) as n from piyowa_meta", &[]).await? == 0,
                    "unrecognized migration metadata"
                );
            } else {
                ensure!(tables == 0, "unexpected existing Piyowa tables");
            }
        }
        let pending = unverifiable_actor_deletes(&mut c).await?;
        let endpoint = self.invalid_endpoint(&mut c, true).await?;
        let blocked = pending["jobs"] != 0 || endpoint.is_some();
        let mut report = json!({"state":if blocked {"blocked"} else {"checked"},"source_schema":version,"mysql":server,"origin":cfg.server.origin,"rows":counts,"unverifiable_actor_deletes":pending,"invalid_endpoint":endpoint});
        if !apply {
            return Ok(report);
        }
        ensure!(
            pending["jobs"] == 0,
            "cannot take over {} queued account deletion(s) without author keys ({} deliveries, first task {}); inspect migrate wxwclub --check",
            pending["jobs"],
            pending["deliveries"],
            pending["first_job"]
        );
        if let Some(issue) = endpoint {
            anyhow::bail!("invalid inbox address at {issue}; inspect migrate wxwclub --check");
        }
        if source.is_none() {
            let meta = B
                .schema()
                .split(';')
                .next()
                .context("missing metadata schema")?;
            execute(B, &mut c, meta, &[]).await?;
            let mut tx = c.begin().await?;
            store(&mut tx, "wxwclub:source", &version).await?;
            store(&mut tx, "origin", &cfg.server.origin).await?;
            store(&mut tx, "system", &cfg.groups.system_name).await?;
            tx.commit().await?;
        }
        self.initialize(&mut c, false).await?;
        for t in TABLES {
            t.copy(&mut c).await?;
        }
        let mut tx = c.begin().await?;
        let fence = one(
            B,
            &mut tx,
            "select value from meta where name='schema' for update",
            &[],
        )
        .await?
        .context("missing schema fence")?;
        ensure!(
            string(&fence, "value")? == version,
            "source version changed during import"
        );
        for t in TABLES {
            t.verify(&mut tx).await?;
            if t.fields[0].0 == "id" {
                let high=scalar(&mut tx,"select cast(coalesce(auto_increment,1)-1 as signed) as n from information_schema.tables where table_schema=database() and table_name=?",&[t.source.into()]).await?;
                execute(B,&mut tx,&format!("update piyowa_sequences set value=greatest(?,(select coalesce(max(id),0) from piyowa_{})) where name=?",t.target),&[high.into(),t.target.into()]).await?;
            }
        }
        self.normalize_endpoints(&mut tx).await?;
        execute(
            B,
            &mut tx,
            "insert into piyowa_meta(name,data) select concat('legacy:',name),value from meta",
            &[],
        )
        .await?;
        store(&mut tx, "schema", &super::backend::SCHEMA.to_string()).await?;
        ensure!(
            execute(
                B,
                &mut tx,
                "update meta set value='9' where name='schema' and value=?",
                &[(&version).into()]
            )
            .await?
                == 1,
            "could not activate Piyowa"
        );
        tx.commit().await?;
        report["state"] = "active".into();
        Ok(report)
    }
}
