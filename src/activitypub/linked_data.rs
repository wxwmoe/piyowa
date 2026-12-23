use super::AS;
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use ssi_json_ld::{
    CompactJsonLd, ContextLoader,
    json_ld::{IriBuf, JsonLdProcessor, RemoteContextReference, RemoteDocument},
};
use ssi_rdf::{AnyLdEnvironment, LdEnvironment};
use std::{
    collections::HashMap,
    io::{Read, Write},
    process::{ExitStatus, Stdio},
    time::Duration,
};
use tokio::io::AsyncWriteExt;
pub const IDENTITY: &str = "https://w3id.org/identity/v1";
pub const SECURITY: &str = "https://w3id.org/security/v1";
const AS_DOCUMENT: &str = include_str!("contexts/activitystreams.jsonld");
const IDENTITY_DOCUMENT: &str = include_str!("contexts/identity-v1.jsonld");
const IPC_LIMIT: usize = 3 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub struct Input {
    pub document: Value,
    pub contexts: HashMap<String, String>,
    pub proof: bool,
}
#[derive(Serialize, Deserialize)]
pub struct Interpretation {
    pub activity: Value,
    pub hashes: Option<String>,
}
pub fn simple(doc: &Value) -> bool {
    let simple_context = match &doc["@context"] {
        Value::Null => true,
        Value::String(v) => v == AS,
        Value::Array(a) => a.iter().all(|v| matches!(v.as_str(), Some(AS | SECURITY))),
        _ => false,
    };
    fn ordinary(v: &Value, root: bool) -> bool {
        match v {
            Value::Array(a) => a.iter().all(|x| ordinary(x, false)),
            Value::Object(fields) => fields.iter().all(|(k, v)| {
                if k.starts_with('@') {
                    root && k == "@context"
                } else {
                    ordinary(v, false)
                }
            }),
            _ => true,
        }
    }
    simple_context && ordinary(doc, true)
}
pub fn context_urls(v: &Value, found: &mut Vec<String>) {
    fn context(v: &Value, out: &mut Vec<String>) {
        match v {
            Value::String(s) => out.push(s.clone()),
            Value::Array(a) => a.iter().for_each(|v| context(v, out)),
            Value::Object(o) => {
                if let Some(i) = o.get("@import").and_then(Value::as_str) {
                    out.push(i.to_owned())
                }
                for v in o.values() {
                    context_urls(v, out);
                }
            }
            _ => {}
        }
    }
    match v {
        Value::Object(fields) => {
            for (k, v) in fields {
                if k == "@context" {
                    context(v, found)
                } else {
                    context_urls(v, found)
                }
            }
        }
        Value::Array(a) => a.iter().for_each(|v| context_urls(v, found)),
        _ => {}
    }
}
fn count_nodes(value: &Value, budget: &mut usize) -> Result<()> {
    *budget = budget
        .checked_sub(1)
        .context("JSON-LD node limit exceeded")?;
    match value {
        Value::Object(m) => {
            for v in m.values() {
                count_nodes(v, budget)?
            }
        }
        Value::Array(a) => {
            for v in a {
                count_nodes(v, budget)?
            }
        }
        _ => {}
    }
    Ok(())
}
async fn canonical_hash(v: &Value, loader: &ContextLoader) -> Result<String> {
    let input: CompactJsonLd = serde_json::from_value(v.clone())?;
    let rdf = RemoteDocument::new(None, None, input.0)
        .expand(loader)
        .await
        .map_err(|_| anyhow::anyhow!("could not expand JSON-LD"))?;
    let q = LdEnvironment::default()
        .quads_of(&rdf)
        .map_err(|_| anyhow::anyhow!("could not convert JSON-LD to RDF"))?;
    ensure!(q.len() <= 4096, "expanded RDF exceeds limit");
    let bytes =
        ssi_rdf::urdna2015::normalize(q.iter().map(|q| q.as_lexical_quad_ref())).into_nquads();
    Ok(format!("{:x}", Sha256::digest(bytes)))
}
async fn interpret(input: Input) -> Result<Interpretation> {
    count_nodes(&input.document, &mut 4096)?;
    let mut contexts = input.contexts;
    ensure!(contexts.len() <= 8, "too many remote contexts");
    contexts.insert(AS.into(), AS_DOCUMENT.into());
    contexts.insert(IDENTITY.into(), IDENTITY_DOCUMENT.into());
    let loader = ContextLoader::default().with_context_map_from(contexts)?;
    let mut doc = input.document;
    let signature = doc
        .as_object_mut()
        .context("expected an activity object")?
        .remove("signature");
    let mut hashes = None;
    if input.proof {
        let mut options = signature.context("missing signature")?;
        let opts = options
            .as_object_mut()
            .context("invalid signature options")?;
        for k in ["type", "id", "signatureValue"] {
            opts.remove(k);
        }
        opts.insert("@context".into(), IDENTITY.into());
        hashes =
            Some(canonical_hash(&options, &loader).await? + &canonical_hash(&doc, &loader).await?);
    }
    let doc: CompactJsonLd = serde_json::from_value(doc)?;
    let compact = RemoteDocument::new(None, None, doc.0)
        .compact(
            RemoteContextReference::iri(IriBuf::new(AS.into())?),
            &loader,
        )
        .await
        .map_err(|_| anyhow::anyhow!("could not compact ActivityStreams"))?;
    let mut activity = serde_json::to_value(compact)?;
    for name in ["to", "cc", "bto", "bcc", "audience"] {
        if let Some(v) = activity.get_mut(name) {
            fn public(v: &mut Value) {
                match v {
                    Value::String(s) if s == "as:Public" || s == "Public" => {
                        *s = super::PUBLIC.into()
                    }
                    Value::Array(a) => a.iter_mut().for_each(public),
                    _ => {}
                }
            }
            public(v);
        }
    }
    Ok(Interpretation { activity, hashes })
}
pub async fn child() -> Result<()> {
    let mut buf = Vec::new();
    std::io::stdin()
        .lock()
        .take((IPC_LIMIT + 1) as u64)
        .read_to_end(&mut buf)?;
    ensure!(buf.len() <= IPC_LIMIT, "input too large");
    let result = interpret(serde_json::from_slice(&buf)?).await?;
    let buf = serde_json::to_vec(&result)?;
    ensure!(buf.len() <= IPC_LIMIT, "result too large");
    std::io::stdout().lock().write_all(&buf)?;
    Ok(())
}
pub async fn process(input: Input) -> Result<Interpretation> {
    let buf = serde_json::to_vec(&input)?;
    ensure!(buf.len() <= IPC_LIMIT, "input too large");
    let task = async move {
        #[cfg(target_os = "linux")]
        let executable = std::path::PathBuf::from("/proc/self/exe");
        #[cfg(not(target_os = "linux"))]
        let executable = std::env::current_exe()?;
        let mut child = tokio::process::Command::new(executable)
            .arg("__linked-data")
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut stdin = child.stdin.take().context("missing processor stdin")?;
        stdin.write_all(&buf).await?;
        drop(stdin);
        let result = child.wait_with_output().await?;
        let status: ExitStatus = result.status;
        if !status.success() {
            bail!("invalid or oversized JSON-LD document")
        }
        Ok::<_, anyhow::Error>(serde_json::from_slice(&result.stdout)?)
    };
    tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .context("JSON-LD processor timed out")?
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn aliases_use_the_same_rdf_and_activity_identity() {
        let standard = serde_json::json!({"@context":AS,"id":"https://a.example/event","type":"Create","actor":"https://a.example/u","object":"https://a.example/post"});
        let mut alias = standard.clone();
        alias["@context"] = serde_json::json!([AS,{"writer":"as:actor","named":"@id"}]);
        let o = alias.as_object_mut().unwrap();
        o.remove("id");
        o.remove("actor");
        o.insert("named".into(), "https://a.example/event".into());
        o.insert(
            "writer".into(),
            serde_json::json!({"@id":"https://a.example/u"}),
        );
        let loader = ContextLoader::default()
            .with_context_map_from([(AS.into(), AS_DOCUMENT.into())].into())
            .unwrap();
        assert_eq!(
            canonical_hash(&alias, &loader).await.unwrap(),
            canonical_hash(&standard, &loader).await.unwrap()
        );
        let r = interpret(Input {
            document: alias,
            contexts: HashMap::new(),
            proof: false,
        })
        .await
        .unwrap();
        assert_eq!(r.activity["actor"], standard["actor"]);
        assert_eq!(r.activity["id"], standard["id"]);
    }
}
