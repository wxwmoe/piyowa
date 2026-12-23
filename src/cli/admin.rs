use anyhow::{Result, ensure};
use clap::Subcommand;
use piyowa::{
    config::Config,
    model::{Db, admin::Ban},
};
use serde_json::{Value, json};
use std::{io, path::PathBuf};

#[derive(Subcommand)]
pub enum User {
    Fetch {
        account: String,
    },
    Confirm {
        #[arg(long, default_value_t = 0)]
        after: i64,
        #[arg(long, default_value_t = 50)]
        limit: i64,
    },
    Groups {
        account: String,
    },
    Delete {
        account: String,
        #[arg(long, alias = "yes")]
        apply: bool,
    },
    Cleanup {
        #[arg(long, alias = "yes")]
        apply: bool,
    },
}
#[derive(Subcommand)]
pub enum Follow {
    Add { account: String, group: String },
    Remove { account: String, group: String },
}
#[derive(Subcommand)]
pub enum Bans {
    List {
        #[arg(long = "type")]
        target_type: Option<String>,
        #[arg(long)]
        club: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: i64,
    },
    Add {
        target: String,
        #[arg(long = "club", value_delimiter = ',')]
        clubs: Vec<String>,
        #[arg(long)]
        reason: Option<String>,
        #[arg(long, alias = "yes")]
        apply: bool,
    },
    Remove {
        target: String,
        #[arg(long = "club", value_delimiter = ',')]
        clubs: Vec<String>,
    },
    Export,
    Import {
        file: PathBuf,
        #[arg(long, alias = "yes")]
        apply: bool,
    },
}
#[derive(Subcommand)]
pub enum Host {
    Show {
        host: String,
    },
    Delete {
        host: String,
        #[arg(long, alias = "yes")]
        apply: bool,
    },
}
#[derive(Subcommand)]
pub enum Queue {
    Show {
        target: String,
    },
    Purge {
        target: String,
        #[arg(long, alias = "yes")]
        apply: bool,
    },
}
#[derive(Subcommand)]
pub enum Endpoint {
    Show { target: String },
}
#[derive(Subcommand)]
pub enum Blacklist {
    Show { target: String },
    Probe { target: String },
    Add { target: String },
}
#[derive(Subcommand)]
pub enum Dns {
    Show { host: String },
    Refresh { host: String },
}
pub async fn user(db: &Db, cfg: &Config, action: User) -> Result<Value> {
    match action {
        User::Groups { account } => db.follows_for(&db.find_user(&account).await?).await,
        User::Delete { account, apply } => {
            db.remove_users(None, Some(db.find_user(&account).await?.id), false, apply)
                .await
        }
        User::Cleanup { apply } => db.remove_users(None, None, true, apply).await,
        User::Fetch { account } => piyowa::federation::fetch_user(db, cfg, &account).await,
        User::Confirm { after, limit } => {
            piyowa::federation::confirm_users(db, cfg, after, limit).await
        }
    }
}
pub async fn follow(db: &Db, cfg: &Config, action: Follow) -> Result<Value> {
    match action {
        Follow::Add { account, group } => db.adjust_follow(cfg, &account, &group, true).await,
        Follow::Remove { account, group } => db.adjust_follow(cfg, &account, &group, false).await,
    }
}
pub async fn bans(db: &Db, cfg: &Config, action: Bans) -> Result<Option<Value>> {
    Ok(Some(match action {
        Bans::List {
            target_type,
            club,
            limit,
        } => json!(
            db.ban_list(limit, target_type.as_deref(), club.as_deref(), "")
                .await?
        ),
        Bans::Add {
            target,
            clubs,
            reason,
            apply,
        } => {
            let (target, target_type) = db.ban_target(&target).await?;
            db.change_ban(
                Ban {
                    target,
                    target_type,
                    clubs,
                    reason,
                },
                false,
                apply,
            )
            .await?
        }
        Bans::Remove { target, clubs } => {
            let (target, target_type) = db.ban_target(&target).await?;
            db.change_ban(
                Ban {
                    target,
                    target_type,
                    clubs,
                    reason: None,
                },
                true,
                true,
            )
            .await?
        }
        Bans::Export => {
            let mut csv = csv::Writer::from_writer(io::stdout().lock());
            csv.write_record(["target", "type", "clubs", "reason"])?;
            let mut after = String::new();
            loop {
                let batch = db.ban_list(256, None, None, &after).await?;
                for row in &batch {
                    csv.write_record([
                        row.target.as_str(),
                        &row.target_type,
                        &row.clubs.join(","),
                        row.reason.as_deref().unwrap_or(""),
                    ])?;
                    after = row.target.clone();
                }
                if batch.len() < 256 {
                    break;
                }
            }
            csv.flush()?;
            return Ok(None);
        }
        Bans::Import { file, apply } => {
            let input = std::fs::File::open(file)?;
            ensure!(
                input.metadata()?.len() <= 16 * 1024 * 1024,
                "CSV exceeds 16 MiB"
            );
            #[derive(serde::Deserialize)]
            struct Row {
                #[serde(alias = "domain")]
                target: String,
                #[serde(default, rename = "type")]
                target_type: String,
                #[serde(default)]
                clubs: String,
                #[serde(default)]
                reason: String,
            }
            let mut batch = Vec::new();
            let mut checked_groups = std::collections::BTreeSet::new();
            for value in csv::Reader::from_reader(input).deserialize::<Row>() {
                let row = value?;
                ensure!(batch.len() < 50000, "CSV exceeds 50000 bans");
                let (target, target_type) = db.ban_target(&row.target).await?;
                ensure!(
                    row.target_type.is_empty() || row.target_type == target_type,
                    "target type mismatch"
                );
                let ban = Ban {
                    target,
                    target_type,
                    clubs: row
                        .clubs
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .collect(),
                    reason: (!row.reason.is_empty()).then_some(row.reason),
                };
                for name in &ban.clubs {
                    if checked_groups.insert(name.to_ascii_lowercase()) {
                        ensure!(db.group(cfg, name, false).await?.is_some(), "unknown group");
                    }
                }
                batch.push(ban);
            }
            let total = batch.len();
            if apply {
                for ban in batch {
                    db.change_ban(ban, false, true).await?;
                }
            }
            json!({"rows":total,"preview":!apply,"imported":if apply{total}else{0}})
        }
    }))
}
