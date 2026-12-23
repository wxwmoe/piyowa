use anyhow::{Context, Result, ensure};
use axum::{
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use openssl::{hash::MessageDigest, pkey::PKey, sign::Signer};
use piyowa::{
    config::Config,
    model::{Backend, Db, actors::Actor, groups::keypair},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    future::Future,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Child,
    sync::Mutex,
};

pub const ORIGIN: &str = "https://local.example";

pub struct Site {
    pub config: Config,
    pub config_path: PathBuf,
    pub db: Db,
    process: Arc<Mutex<Option<Child>>>,
}

impl Site {
    pub async fn stop(&self) -> Result<()> {
        let mut child = self
            .process
            .lock()
            .await
            .take()
            .context("server is not running")?;
        child.kill().await?;
        Ok(())
    }

    pub async fn start(&self) -> Result<SocketAddr> {
        let mut process = self.process.lock().await;
        ensure!(process.is_none(), "server already started");
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_piyowa"))
            .arg("--config")
            .arg(&self.config_path)
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut output =
            BufReader::new(child.stdout.take().context("missing server output")?).lines();
        let addr = tokio::time::timeout(Duration::from_secs(20), async {
            while let Some(line) = output.next_line().await? {
                if let Some((_, address)) = line.rsplit_once(" listen=") {
                    return Ok::<_, anyhow::Error>(address.trim().parse::<SocketAddr>()?);
                }
            }
            anyhow::bail!("server exited before binding")
        })
        .await??;
        tokio::spawn(async move { while let Ok(Some(_)) = output.next_line().await {} });
        *process = Some(child);
        Ok(addr)
    }

    pub async fn cli_output(&self, args: &[&str]) -> Result<std::process::Output> {
        Ok(tokio::process::Command::new(env!("CARGO_BIN_EXE_piyowa"))
            .arg("--config")
            .arg(&self.config_path)
            .arg("--json")
            .args(args)
            .output()
            .await?)
    }

    pub async fn cli(&self, args: &[&str]) -> Result<Value> {
        let output = self.cli_output(args).await?;
        ensure!(
            output.status.success(),
            "piyowa {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(serde_json::from_slice(&output.stdout)?)
    }
}

pub async fn with_database<F, Fut>(backend: Backend, test: F) -> Result<()>
where
    F: FnOnce(Site) -> Fut,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let temp = TempDir::new()?;
    let name = format!("piyowa_test_{}", uuid::Uuid::new_v4().simple());
    let mut database = toml::Table::new();
    let admin = match backend {
        Backend::Sqlite => {
            database.insert("type".into(), "sqlite".into());
            None
        }
        Backend::Mysql | Backend::Postgres => {
            let var = if backend == Backend::Mysql {
                "PIYOWA_TEST_MYSQL_CONFIG"
            } else {
                "PIYOWA_TEST_POSTGRES_CONFIG"
            };
            let path =
                PathBuf::from(std::env::var_os(var).with_context(|| {
                    format!("set {var} to a disposable test server configuration")
                })?);
            let cfg = Config::load(&path)?;
            ensure!(
                cfg.database.backend == backend,
                "wrong database type in {var}"
            );
            let mut connection: toml::Table = toml::from_str(&fs::read_to_string(&path)?)?;
            database = connection
                .remove("database")
                .and_then(|v| v.as_table().cloned())
                .context("missing database table")?;
            if let Some(file) = database.get("password_file").and_then(|v| v.as_str()) {
                let absolute = path
                    .canonicalize()?
                    .parent()
                    .context("missing config parent")?
                    .join(file);
                database.insert("password_file".into(), toml::Value::try_from(absolute)?);
            }
            database.insert("name".into(), name.clone().into());
            Some(Db::connect(&cfg.database, 1).await?)
        }
    };
    let config_path = temp.path().join("config.toml");
    let mut settings: toml::Table = toml::from_str(
        "[server]\norigin='https://local.example'\nlisten='127.0.0.1:0'\n[logging]\noutput='stdout'\n[[network.doh]]\nurl='https://resolver.example:1/dns-query'\naddresses=['127.0.0.1']\n[instance]\n[groups]\nreserved_names=['reserved']\n[[groups.rules]]\ngroup='slow'\ntype='user'\nwindow_hours=1\nlimit=1",
    )?;
    settings["instance"]
        .as_table_mut()
        .unwrap()
        .insert("data_path".into(), toml::Value::try_from(temp.path())?);
    settings.insert("database".into(), database.into());
    fs::write(&config_path, toml::to_string(&settings)?)?;
    let config = Config::load(&config_path)?;

    if let Some(admin) = &admin {
        sqlx::query(&format!("CREATE DATABASE {name}"))
            .execute(&admin.pool)
            .await?;
    }
    let run = async {
        let db = Db::connect(&config.database, 6).await?;
        let process = Arc::new(Mutex::new(None));
        let result = tokio::spawn(test(Site {
            config,
            config_path,
            db: db.clone(),
            process: process.clone(),
        }))
        .await;
        if let Some(mut child) = process.lock().await.take() {
            child.kill().await?;
        }
        db.pool.close().await;
        Ok::<_, anyhow::Error>(result)
    }
    .await;
    if let Some(admin) = admin {
        sqlx::query(&format!("DROP DATABASE {name}"))
            .execute(&admin.pool)
            .await?;
    }
    match run? {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(error.into()),
    }
}

pub async fn response(
    server: &SocketAddr,
    mut request: Request<Body>,
    status: StatusCode,
) -> Result<(HeaderMap, Vec<u8>)> {
    let method = request.method().clone();
    let path = request.uri().clone();
    request
        .headers_mut()
        .entry("host")
        .or_insert("local.example".parse()?);
    tokio::time::timeout(Duration::from_secs(12), async {
        let socket = tokio::net::TcpStream::connect(server).await?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await?;
        tokio::spawn(connection);
        let (parts, body) = sender.send_request(request).await?.into_parts();
        let bytes = to_bytes(Body::new(body), 1024 * 1024).await?;
        ensure!(
            parts.status == status,
            "{method} {path}: expected {status}, got {}: {}",
            parts.status,
            String::from_utf8_lossy(&bytes)
        );
        Ok((parts.headers, bytes.to_vec()))
    })
    .await?
}

pub async fn get(server: &SocketAddr, path: &str) -> Result<Value> {
    let request = Request::get(path)
        .header("accept", "application/activity+json")
        .body(Body::empty())?;
    let (_, body) = response(server, request, StatusCode::OK).await?;
    Ok(serde_json::from_slice(&body)?)
}

pub struct Author {
    pub uri: String,
    pub inbox: String,
    pub shared: String,
    private_key: String,
}

impl Author {
    pub fn unregistered(uri: String, shared: String) -> Result<(Self, String)> {
        let (public_key, private_key) = keypair()?;
        Ok((
            Self {
                inbox: format!("{uri}/inbox"),
                uri,
                shared,
                private_key,
            },
            public_key,
        ))
    }
    pub async fn register(db: &Db, name: &str) -> Result<Self> {
        Self::on_host(db, name, &format!("{name}.example")).await
    }

    pub async fn on_host(db: &Db, name: &str, host: &str) -> Result<Self> {
        let (user, public_key) = Self::unregistered(
            format!("https://{host}/users/{name}"),
            format!("https://{host}/inbox"),
        )?;
        db.save_actor(&Actor {
            id: 0,
            uri: user.uri.clone(),
            handle: format!("{name}@{host}"),
            confirmed: false,
            inbox: user.inbox.clone(),
            shared: user.shared.clone(),
            key_id: Some(format!("{}#main-key", user.uri)),
            public_key,
        })
        .await?;
        user.hold_delivery(db).await?;
        Ok(user)
    }
    pub async fn hold_delivery(&self, db: &Db) -> Result<()> {
        let mut c = db.pool.acquire().await?;
        for target in [&self.inbox, &self.shared] {
            piyowa::model::execute(
                db.backend,
                &mut c,
                &db.backend.insert_ignore(
                    "piyowa_peers",
                    "url,fails,fail_since,retry_at,idle_since,lease_until",
                    "?,0,0,0,0,?",
                    "url",
                ),
                &[target.into(), (piyowa::model::now() + 3600).into()],
            )
            .await?;
        }
        Ok(())
    }

    pub async fn attest(&self, activity: &mut Value) -> Result<()> {
        activity["signature"] = json!({"type":"RsaSignature2017","creator":format!("{}#main-key",self.uri),"created":"2020-01-01T00:00:00Z"});
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_piyowa"))
            .arg("__linked-data")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let input = json!({"document":activity,"contexts":{},"proof":true});
        child
            .stdin
            .take()
            .context("missing JSON-LD input")?
            .write_all(&serde_json::to_vec(&input)?)
            .await?;
        let out = child.wait_with_output().await?;
        ensure!(out.status.success(), "could not canonicalize test activity");
        let parsed: Value = serde_json::from_slice(&out.stdout)?;
        let hashes = parsed["hashes"].as_str().context("missing proof hashes")?;
        let key = PKey::private_key_from_pem(self.private_key.as_bytes())?;
        let mut signer = Signer::new(MessageDigest::sha256(), &key)?;
        signer.update(hashes.as_bytes())?;
        activity["signature"]["signatureValue"] = STANDARD.encode(signer.sign_to_vec()?).into();
        Ok(())
    }

    pub async fn post(&self, server: &SocketAddr, path: &str, activity: &Value) -> Result<()> {
        self.post_bytes(
            server,
            path,
            "application/activity+json",
            serde_json::to_vec(activity)?,
        )
        .await
    }

    pub async fn post_bytes(
        &self,
        server: &SocketAddr,
        path: &str,
        content_type: &str,
        bytes: Vec<u8>,
    ) -> Result<()> {
        let request = self.signed_request(path, content_type, bytes)?;
        response(server, request, StatusCode::ACCEPTED).await?;
        Ok(())
    }

    pub fn signed_request(
        &self,
        path: &str,
        content_type: &str,
        bytes: Vec<u8>,
    ) -> Result<Request<Body>> {
        let date = httpdate::fmt_http_date(SystemTime::now());
        let digest = format!("SHA-256={}", STANDARD.encode(Sha256::digest(&bytes)));
        let signed = format!(
            "(request-target): post {path}\nhost: local.example\ndate: {date}\ndigest: {digest}"
        );
        let key = PKey::private_key_from_pem(self.private_key.as_bytes())?;
        let mut signer = Signer::new(MessageDigest::sha256(), &key)?;
        signer.update(signed.as_bytes())?;
        let sig = STANDARD.encode(signer.sign_to_vec()?);
        let signature = format!(
            "keyId=\"{}#main-key\",algorithm=\"rsa-sha256\",headers=\"(request-target) host date digest\",signature=\"{sig}\"",
            self.uri
        );
        Ok(Request::post(path)
            .header("host", "local.example")
            .header("content-type", content_type)
            .header("date", date)
            .header("digest", digest)
            .header("signature", signature)
            .body(Body::from(bytes))?)
    }
}

pub fn fixture(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(path)
}
