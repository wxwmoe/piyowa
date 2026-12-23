use anyhow::{Result, ensure};
use clap::{Parser, Subcommand};
use piyowa::{config::Config, model::Db};
use std::path::PathBuf;
#[path = "cli/admin.rs"]
mod admin;

#[derive(Parser)]
#[command(
    version,
    about,
    after_help = "Run without a command to start the server and delivery worker."
)]
struct Cli {
    #[arg(long, short, global = true, default_value = "config.toml")]
    config: PathBuf,
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Option<Command>,
}
#[derive(Subcommand)]
enum Command {
    Config {
        #[command(subcommand)]
        action: ConfigCommand,
    },
    Migrate {
        #[command(subcommand)]
        source: Option<Migration>,
    },
    Status,
    Club {
        #[command(subcommand)]
        action: ClubCommand,
    },
    User {
        #[command(subcommand)]
        action: admin::User,
    },
    Follow {
        #[command(subcommand)]
        action: admin::Follow,
    },
    Ban {
        #[command(subcommand)]
        action: admin::Bans,
    },
    Host {
        #[command(subcommand)]
        action: admin::Host,
    },
    Queue {
        #[command(subcommand)]
        action: admin::Queue,
    },
    Endpoint {
        #[command(subcommand)]
        action: admin::Endpoint,
    },
    Blacklist {
        #[command(subcommand)]
        action: admin::Blacklist,
    },
    Dns {
        #[command(subcommand)]
        action: admin::Dns,
    },
}
#[derive(Subcommand)]
enum ConfigCommand {
    Check,
}
#[derive(Subcommand)]
enum Migration {
    Wxwclub {
        #[arg(long, required_unless_present = "apply", conflicts_with = "apply")]
        check: bool,
        #[arg(long)]
        apply: bool,
    },
}
#[derive(Subcommand)]
enum ClubCommand {
    List {
        #[arg(long, conflicts_with = "before")]
        after: Option<i64>,
        #[arg(long)]
        before: Option<i64>,
        #[arg(long,default_value="asc",value_parser=["asc","desc"])]
        order: String,
        #[arg(long, default_value_t = 50)]
        limit: i64,
    },
    Publish {
        name: String,
    },
    Show {
        name: String,
    },
    Set {
        name: String,
        field: String,
        value: String,
    },
    Clear {
        name: String,
        field: String,
    },
    Unannounce {
        name: String,
        object: String,
        #[arg(long, alias = "yes")]
        apply: bool,
    },
}

fn main() -> Result<()> {
    if std::env::args_os()
        .nth(1)
        .is_some_and(|arg| arg == "__linked-data")
    {
        return tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(piyowa::activitypub::linked_data::child());
    }
    run()
}
#[tokio::main(worker_threads = 2)]
async fn run() -> Result<()> {
    let cli = Cli::parse();
    let cfg = Config::load(&cli.config)?;
    if matches!(cli.command, Some(Command::Config { .. })) {
        println!("Configuration OK");
        return Ok(());
    }
    piyowa::logging::init(&cfg, cli.command.is_none())?;
    let db = Db::connect(&cfg.database, cfg.instance.database_connections).await?;
    match cli.command {
        None => {
            db.migrate(&cfg).await?;
            return piyowa::http::serve(cfg, db).await;
        }
        Some(Command::Config { .. }) => unreachable!(),
        Some(Command::Migrate {
            source: Some(Migration::Wxwclub { apply, .. }),
        }) => {
            let report = db.upgrade_wxwclub(&cfg, apply).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            ensure!(
                report["state"] != "blocked",
                "unverifiable queued account deletions require review before takeover"
            );
        }
        Some(Command::Migrate { source: None }) => {
            db.migrate(&cfg).await?;
            println!("Schema ready");
        }
        Some(cmd) => {
            ensure!(
                db.ready().await?,
                "initialize the database with migrate first"
            );
            match cmd {
                Command::Status => {
                    let status = db.status().await?;
                    if cli.json {
                        println!("{}", serde_json::to_string_pretty(&status)?);
                    } else if let Some(fields) = status.as_object() {
                        for (name, value) in fields {
                            println!("{name:<14} {value}");
                        }
                    }
                }
                Command::Club { action } => {
                    db.check_identity(&cfg).await?;
                    let result = match action {
                        ClubCommand::List {
                            after,
                            before,
                            order,
                            limit,
                        } => {
                            db.list_groups(after, before, order == "desc", limit)
                                .await?
                        }
                        ClubCommand::Publish { name } => db.publish(&cfg, &name).await?,
                        ClubCommand::Show { name } => serde_json::to_value(
                            db.group(&cfg, &name, false)
                                .await?
                                .ok_or_else(|| anyhow::anyhow!("unknown group"))?,
                        )?,
                        ClubCommand::Set { name, field, value } => {
                            db.set_group(&cfg, &name, &field, Some(&value)).await?
                        }
                        ClubCommand::Clear { name, field } => {
                            db.set_group(&cfg, &name, &field, None).await?
                        }
                        ClubCommand::Unannounce {
                            name,
                            object,
                            apply,
                        } => db.withdraw(&cfg, &name, &object, apply).await?,
                    };
                    println!("{}", serde_json::to_string_pretty(&result)?);
                }
                cmd => {
                    db.check_identity(&cfg).await?;
                    let result = match cmd {
                        Command::User { action } => admin::user(&db, &cfg, action).await?,
                        Command::Follow { action } => admin::follow(&db, &cfg, action).await?,
                        Command::Ban { action } => {
                            if let Some(v) = admin::bans(&db, &cfg, action).await? {
                                v
                            } else {
                                return Ok(());
                            }
                        }
                        Command::Host { action } => match action {
                            admin::Host::Show { host } => db.host_report(&host).await?,
                            admin::Host::Delete { host, apply } => {
                                db.remove_users(Some(&host), None, false, apply).await?
                            }
                        },
                        Command::Queue { action } => match action {
                            admin::Queue::Show { target } => {
                                db.target_report("queue", &target).await?
                            }
                            admin::Queue::Purge { target, apply } => {
                                db.purge(&target, apply).await?
                            }
                        },
                        Command::Endpoint {
                            action: admin::Endpoint::Show { target },
                        } => db.target_report("endpoint", &target).await?,
                        Command::Blacklist { action } => match action {
                            admin::Blacklist::Show { target } => {
                                db.target_report("blacklist", &target).await?
                            }
                            admin::Blacklist::Probe { target } => {
                                db.block_target(&target, false).await?
                            }
                            admin::Blacklist::Add { target } => {
                                db.block_target(&target, true).await?
                            }
                        },
                        Command::Dns { action } => match action {
                            admin::Dns::Show { host } => db.dns_report(&host).await?,
                            admin::Dns::Refresh { host } => {
                                piyowa::federation::refresh_dns(&db, &cfg, &host).await?
                            }
                        },
                        _ => unreachable!(),
                    };
                    println!("{}", serde_json::to_string_pretty(&result)?);
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_invocation_starts_the_service() {
        let cli = Cli::try_parse_from(["piyowa"]).unwrap();
        assert!(cli.command.is_none());
        assert_eq!(cli.config, PathBuf::from("config.toml"));

        let cli = Cli::try_parse_from(["piyowa", "-c", "/data/custom.toml"]).unwrap();
        assert!(cli.command.is_none());
        assert_eq!(cli.config, PathBuf::from("/data/custom.toml"));

        let cli = Cli::try_parse_from(["piyowa", "status", "--json"]).unwrap();
        assert!(matches!(cli.command, Some(Command::Status)) && cli.json);
    }
}
