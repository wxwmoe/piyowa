use anyhow::{Context, Result, bail, ensure};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::Deserialize;
use std::{
    fs,
    net::Ipv6Addr,
    path::{Path, PathBuf},
};
use url::{Host, Url};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum DatabaseType {
    #[default]
    Postgres,
    Mysql,
    Sqlite,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Database {
    #[serde(rename = "type", default)]
    pub backend: DatabaseType,
    host: Option<String>,
    port: Option<u16>,
    name: Option<String>,
    user: Option<String>,
    password: Option<String>,
    password_file: Option<PathBuf>,
    ssl_mode: Option<String>,
    path: Option<PathBuf>,
}
fn encode(value: &str) -> String {
    utf8_percent_encode(value, NON_ALPHANUMERIC).to_string()
}

impl Database {
    pub(super) fn resolve(&mut self, base: &Path, data_path: &Path) -> Result<()> {
        if self.backend == DatabaseType::Sqlite {
            ensure!(
                self.host.is_none()
                    && self.port.is_none()
                    && self.name.is_none()
                    && self.user.is_none()
                    && self.password.is_none()
                    && self.password_file.is_none()
                    && self.ssl_mode.is_none(),
                "SQLite accepts only database.type and database.path"
            );
            self.path.get_or_insert_with(|| data_path.join("piyowa.db"));
        } else {
            ensure!(self.path.is_none(), "database.path requires SQLite");
            match (&self.password, &self.password_file) {
                (None, Some(file)) => {
                    ensure!(
                        !file.as_os_str().is_empty(),
                        "database.password_file is empty"
                    );
                    let value = fs::read_to_string(base.join(file))
                        .context("read database.password_file")?;
                    self.password = Some(value.trim_end_matches(['\r', '\n']).to_owned());
                    self.password_file = None;
                }
                (Some(_), None) => {}
                _ => bail!("configure exactly one of database.password or database.password_file"),
            }
            ensure!(
                self.password.as_ref().is_some_and(|v| !v.is_empty()),
                "database password is empty"
            );
        }
        self.connection_url()?;
        Ok(())
    }

    pub(crate) fn connection_url(&self) -> Result<Url> {
        if self.backend == DatabaseType::Sqlite {
            let path = self.path.as_deref().unwrap_or(Path::new("/data/piyowa.db"));
            let path = path
                .to_str()
                .filter(|s| !s.is_empty())
                .context("database.path must be a nonempty UTF-8 path")?;
            return Ok(Url::parse(&format!("sqlite:{}?mode=rwc", encode(path)))?);
        }
        let raw = self
            .host
            .as_deref()
            .filter(|v| {
                !v.is_empty()
                    && !v.contains(['/', '\\', '@', '?', '#', '%'])
                    && !v.chars().any(char::is_whitespace)
            })
            .context("invalid database.host")?;
        let host = if let Ok(ip) = raw.parse::<Ipv6Addr>() {
            Host::Ipv6(ip)
        } else {
            Host::parse(raw).context("invalid database.host")?
        };
        let name = self
            .name
            .as_deref()
            .filter(|s| !s.is_empty())
            .context("database.name is required")?;
        let user = self
            .user
            .as_deref()
            .filter(|s| !s.is_empty())
            .context("database.user is required")?;
        let password = self
            .password
            .as_deref()
            .context("database password is required")?;
        let mode = self.ssl_mode.as_deref().unwrap_or("prefer");
        let (scheme, port, ssl) = match self.backend {
            DatabaseType::Mysql => (
                "mysql",
                3306,
                match mode {
                    "disable" => "DISABLED",
                    "prefer" => "PREFERRED",
                    "require" => "REQUIRED",
                    "verify-ca" => "VERIFY_CA",
                    "verify-full" => "VERIFY_IDENTITY",
                    _ => bail!("invalid MySQL database.ssl_mode"),
                },
            ),
            DatabaseType::Postgres => {
                ensure!(
                    matches!(
                        mode,
                        "disable" | "allow" | "prefer" | "require" | "verify-ca" | "verify-full"
                    ),
                    "invalid PostgreSQL database.ssl_mode"
                );
                ("postgres", 5432, mode)
            }
            DatabaseType::Sqlite => unreachable!(),
        };
        let port = self.port.unwrap_or(port);
        ensure!(port > 0, "database.port must be positive");
        let mut url = Url::parse(&format!("{scheme}://{host}:{port}"))?;
        url.set_username(&encode(user))
            .map_err(|_| anyhow::anyhow!("invalid database.user"))?;
        url.set_password(Some(&encode(password)))
            .map_err(|_| anyhow::anyhow!("invalid database.password"))?;
        url.set_path(&encode(name));
        url.query_pairs_mut().append_pair("ssl-mode", ssl);
        Ok(url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use percent_encoding::percent_decode_str;
    fn parse(s: &str) -> Result<Database> {
        let mut db: Database = toml::from_str(s)?;
        db.resolve(Path::new("."), Path::new("/data"))?;
        Ok(db)
    }
    #[test]
    fn postgres_defaults_and_credentials() {
        let db =
            parse("host='postgres'\nname='db%2A 名'\nuser='a@b'\npassword='p%40%#/? :é'").unwrap();
        let url = db.connection_url().unwrap();
        assert_eq!(url.scheme(), "postgres");
        assert_eq!(url.port(), Some(5432));
        assert_eq!(url.query(), Some("ssl-mode=prefer"));
        for (part, value) in [
            (url.username(), "a@b"),
            (url.password().unwrap(), "p%40%#/? :é"),
            (&url.path()[1..], "db%2A 名"),
        ] {
            assert_eq!(percent_decode_str(part).decode_utf8().unwrap(), value);
        }
    }
    #[test]
    fn mysql_tls_and_ports() {
        let base = "type='mysql'\nhost='mysql'\nuser='u'\nname='n'\npassword='p'\n";
        for (mode, driver) in [
            ("disable", "DISABLED"),
            ("prefer", "PREFERRED"),
            ("require", "REQUIRED"),
            ("verify-ca", "VERIFY_CA"),
            ("verify-full", "VERIFY_IDENTITY"),
        ] {
            let url = parse(&format!("{base}ssl_mode='{mode}'"))
                .unwrap()
                .connection_url()
                .unwrap();
            assert_eq!(url.port(), Some(3306));
            assert_eq!(url.query_pairs().next().unwrap().1, driver);
        }
        assert!(parse(&format!("{base}port=0")).is_err());
        assert!(parse(&format!("{base}ssl_mode='allow'")).is_err());
        assert!(parse(&format!("{base}password_file='missing'")).is_err());
    }
    #[test]
    fn sqlite_path_and_invalid_fields() {
        let url = parse("type='sqlite'\npath='/data/a%20?#.db'")
            .unwrap()
            .connection_url()
            .unwrap();
        assert_eq!(
            percent_decode_str(url.path()).decode_utf8().unwrap(),
            "/data/a%20?#.db"
        );
        assert!(parse("type='sqlite'\npassword='x'").is_err());
        assert!(parse("url='sqlite://sample'").is_err());
        assert!(parse("host='db'\nuser='u'\nname='n'").is_err());
    }
}
