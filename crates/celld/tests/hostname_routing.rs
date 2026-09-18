//! Real ingress and live reload against celld's disposable local object store.
//! Run with esbuild on PATH: cargo test -p celld --test hostname_routing

use anyhow::{Context, Result};
use celld::{deploy, dev, ingress};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status();
        let _ = self.0.wait();
    }
}

fn free_port() -> Result<u16> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

fn start_dev(config: &Path, port: u16, log_path: &Path) -> Result<Server> {
    let log = std::fs::File::create(log_path)?;
    Ok(Server(
        Command::new(env!("CARGO_BIN_EXE_celld"))
            .args([
                "dev",
                config.to_str().unwrap(),
                "--no-watch",
                "--logs",
                "--port",
                &port.to_string(),
            ])
            .env("CELLD_DEPLOY_POLL_S", "1")
            .env("CELLD_DEPLOY_MAX_AGE_S", "1")
            .env("CELLD_READY_FLEET_GATE_MS", "0")
            .env("CELLD_TOKIO_THREADS", "2")
            .env("CELLD_MAX_RSS_MB", "256")
            .env("CELLD_V8_HEAP_LIMIT_MB", "64")
            .stdout(log.try_clone()?)
            .stderr(log)
            .stdin(Stdio::null())
            .spawn()?,
    ))
}

fn start_peer(root: &Path, port: u16, log_path: &Path) -> Result<Server> {
    let peer_log = std::fs::File::create(log_path)?;
    Ok(Server(
        Command::new(env!("CARGO_BIN_EXE_celld"))
            .args([
                "--no-control-plane",
                "--bucket",
                "celld-dev",
                "--listen",
                &format!("127.0.0.1:{port}"),
                "--internal-listen",
                "127.0.0.1:0",
            ])
            .env(
                "CELLD_INTERNAL_DEV_STORE",
                root.join(".celld/dev/objects.sqlite3"),
            )
            .env("CELLD_WATCH", root.join("peer-state"))
            .env("CELLD_NODE", "hostname-test-peer")
            .env("CELLD_DEPLOY_POLL_S", "1")
            .env("CELLD_DEPLOY_MAX_AGE_S", "1")
            .env("CELLD_READY_FLEET_GATE_MS", "0")
            .env("CELLD_TOKIO_THREADS", "2")
            .env("CELLD_MAX_RSS_MB", "256")
            .env("CELLD_V8_HEAP_LIMIT_MB", "64")
            .env_remove("CELLD_ADDR")
            .env_remove("CELLD_ADVERTISE")
            .env_remove("CELLD_INTERNAL_ADDR")
            .env_remove("S3_ENDPOINT")
            .stdout(peer_log.try_clone()?)
            .stderr(peer_log)
            .stdin(Stdio::null())
            .spawn()?,
    ))
}

fn internal_addr(log_path: &Path) -> Result<String> {
    std::fs::read_to_string(log_path)?
        .lines()
        .find_map(|line| {
            line.strip_prefix("celld internal listening on ")
                .and_then(|s| s.split_whitespace().next())
        })
        .map(str::to_owned)
        .context("internal listener was not logged")
}

async fn node_state(client: &reqwest::Client, internal: &str) -> Result<Value> {
    Ok(client
        .get(format!("http://{internal}/state"))
        .send()
        .await?
        .json()
        .await?)
}

fn project(root: &Path, name: &str, version: u32) -> Result<PathBuf> {
    let class = format!("{}Counter", name.to_ascii_uppercase());
    let source = r#"
import { WorkflowEntrypoint } from 'cloudflare:workers';
export class AppWorkflow extends WorkflowEntrypoint {
  async run(event, step) { return await step.do('value', async () => ({version: VERSION, input: event.payload})); }
}
const boot = crypto.randomUUID();
const VERSION = __VERSION__;
export class __CLASS__ {
  constructor(state, env) { this.state = state; this.boot = crypto.randomUUID(); }
  async fetch(request) {
    let count = (await this.state.storage.get('count') ?? 0) + 1;
    await this.state.storage.put('count', count);
    return Response.json({version: VERSION, boot: this.boot, count});
  }
}
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/count') return env.COUNTER.get(env.COUNTER.idFromName('same')).fetch(request);
    if (url.pathname === '/service') return env.CHAT.fetch(new Request('http://chat.test/'));
    if (url.pathname === '/d1') {
      await env.DB.prepare('CREATE TABLE IF NOT EXISTS counts (id INTEGER PRIMARY KEY, n INTEGER)').run();
      await env.DB.prepare('INSERT INTO counts VALUES (1, 1) ON CONFLICT(id) DO UPDATE SET n=n+1').run();
      return Response.json(await env.DB.prepare('SELECT n FROM counts WHERE id=1').first());
    }
    if (url.pathname === '/r2') {
      if (url.searchParams.has('write')) await env.OBJECTS.put('value', String(VERSION));
      const object = await env.OBJECTS.get('value');
      return Response.json({value: object ? await object.text() : null});
    }
    if (url.pathname === '/workflow-create') return Response.json({id: (await env.FLOW.create({id:'same', params:'hello'})).id});
    if (url.pathname === '/workflow-status') return Response.json(await (await env.FLOW.get('same')).status());
    if (url.pathname === '/kv') {
      const n = Number(await env.KV.get('count') ?? '0') + 1;
      await env.KV.put('count', String(n)); return Response.json({n});
    }
    if (url.pathname === '/ws') {
      const pair = new WebSocketPair(); pair[1].accept();
      pair[1].addEventListener('message', e => pair[1].send(VERSION + ':' + e.data));
      return new Response(null, {status: 101, webSocket: pair[0]});
    }
    if (url.pathname === '/slow-asset') {
      await new Promise(resolve => setTimeout(resolve, 2500));
      return env.ASSETS.fetch('http://assets/asset.txt');
    }
    if (url.pathname === '/asset.txt') return env.ASSETS.fetch(request);
    return Response.json({version: VERSION, boot, url: request.url, method: request.method, body: await request.text()});
  }
};
"#.replace("__VERSION__", &version.to_string()).replace("__CLASS__", &class);
    std::fs::write(root.join(format!("{name}.js")), source)?;
    let assets = root.join(format!("{name}-assets"));
    std::fs::create_dir_all(&assets)?;
    std::fs::write(assets.join("asset.txt"), format!("{name}-{version}"))?;
    let mut config = json!({
        "name": name, "main": format!("{name}.js"), "compatibility_date": "2026-01-01",
        "durable_objects": {"bindings": [{"name":"COUNTER", "class_name":class}]},
        "migrations": [{"tag":"v1", "new_sqlite_classes":[class]}],
        "d1_databases": [{"binding":"DB", "database_name":format!("{name}-db"), "database_id":format!("{name}-db")}],
        "kv_namespaces": [{"binding":"KV", "id":format!("{name}-kv")}],
        "r2_buckets": [{"binding":"OBJECTS", "bucket_name":format!("{name}-objects")}],
        "workflows": [{"binding":"FLOW", "name":format!("{name}-flow"), "class_name":"AppWorkflow"}],
        "assets": {"directory":format!("{name}-assets"), "binding":"ASSETS", "run_worker_first":true}
    });
    if name == "links" {
        config["services"] = json!([{"binding":"CHAT", "service":"chat"}]);
    }
    let path = root.join(format!("{name}.json"));
    std::fs::write(&path, serde_json::to_vec(&config)?)?;
    Ok(path)
}

fn build(path: &Path) -> Result<deploy::Built> {
    let opts = deploy::options_from_arguments([path.to_string_lossy().into_owned()])?.unwrap();
    deploy::build(&opts)
}

async fn get(
    client: &reqwest::Client,
    port: u16,
    host: &str,
    path: &str,
) -> Result<reqwest::Response> {
    Ok(client
        .get(format!("http://127.0.0.1:{port}{path}"))
        .header("host", host)
        .send()
        .await?)
}

async fn value(client: &reqwest::Client, port: u16, host: &str, path: &str) -> Result<Value> {
    let response = get(client, port, host, path).await?;
    let status = response.status();
    let body = response.text().await?;
    anyhow::ensure!(status.is_success(), "{host}{path}: {status}: {body}");
    serde_json::from_str(&body).with_context(|| body)
}

async fn wait_version(
    client: &reqwest::Client,
    port: u16,
    host: &str,
    version: u32,
) -> Result<Value> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(v) = value(client, port, host, "/").await {
            if v["version"] == version {
                return Ok(v);
            }
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "timed out waiting for {host} v{version}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn websocket(port: u16, host: &str) -> Result<TcpStream> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    write!(stream, "GET /ws HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n")?;
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        header.push(byte[0]);
    }
    anyhow::ensure!(
        header.starts_with(b"HTTP/1.1 101"),
        "{}",
        String::from_utf8_lossy(&header)
    );
    Ok(stream)
}

fn echo(stream: &mut TcpStream) -> Result<String> {
    // One masked text frame, followed by a short unmasked server text frame.
    stream.write_all(&[0x81, 0x81, 1, 2, 3, 4, b'x' ^ 1])?;
    let mut header = [0; 2];
    stream.read_exact(&mut header)?;
    anyhow::ensure!(
        header[0] == 0x81 && header[1] < 126,
        "unexpected WebSocket frame {header:?}"
    );
    let mut body = vec![0; header[1] as usize];
    stream.read_exact(&mut body)?;
    Ok(String::from_utf8(body)?)
}

async fn hostname_updates_preserve_other_workers_objects_and_websockets() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let state = root.join(".celld/dev");
    std::fs::create_dir_all(&state)?;
    let bucket = dev::open_local_bucket(&state.join("objects.sqlite3"))?;
    let chat = project(root, "chat", 1)?;
    let links = project(root, "links", 1)?;
    let chat_v1 = build(&chat)?;
    deploy::write_routed(&bucket, &chat_v1, true, &[]).await?;
    assert!(
        bucket.get("deploy/current.json").await?.is_none(),
        "component deployment must not promote"
    );
    deploy::write_routed(&bucket, &chat_v1, false, &["chat.test".into()]).await?;
    let links_v1 = build(&links)?;
    deploy::write_routed(&bucket, &links_v1, false, &["links.test".into()]).await?;
    assert!(bucket.get("deploy/current.json").await?.is_none());

    let port = free_port()?;
    let log_path = root.join("server.log");
    let mut server = start_dev(&chat, port, &log_path)?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let ready = wait_version(&client, port, "chat.test", 1).await;
    if ready.is_err() {
        eprintln!("{}", std::fs::read_to_string(&log_path)?);
    }
    let initial_chat = ready?;
    let internal = internal_addr(&log_path)?;
    // A second node shares the test object store with separate local state.
    // This uses the same internal bridge as celld dev, solely in the test.
    let peer_port = free_port()?;
    let peer = start_peer(root, peer_port, &root.join("peer.log"))?;
    wait_version(&client, peer_port, "chat.test", 1).await?;
    let peer_links = value(&client, peer_port, "links.test", "/").await?;

    let initial_links = value(&client, port, "links.test", "/").await?;
    let chat_count = value(&client, port, "chat.test", "/count").await?;
    let links_count = value(&client, port, "links.test", "/count").await?;
    assert_eq!(chat_count["count"], 1);
    assert_eq!(links_count["count"], 1);
    for host in ["chat.test", "links.test"] {
        assert_eq!(value(&client, port, host, "/d1").await?["n"], 1);
        assert_eq!(value(&client, port, host, "/kv").await?["n"], 1);
        assert_eq!(value(&client, port, host, "/r2?write").await?["value"], "1");
        assert_eq!(
            value(&client, port, host, "/workflow-create").await?["id"],
            "same"
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let workflow = value(&client, port, host, "/workflow-status").await?;
            if workflow["status"] == "complete" {
                assert_eq!(workflow["output"]["version"], 1);
                break;
            }
            anyhow::ensure!(
                Instant::now() < deadline,
                "workflow did not complete: {workflow}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let initial_state = node_state(&client, &internal).await?;
    let storage_revision = &initial_state["deployment"]["workers"]["__celld_storage"][0];
    assert!(storage_revision.is_number());
    assert_eq!(get(&client, port, "unknown.test", "/").await?.status(), 421);
    let body: Value = client
        .post(format!("http://127.0.0.1:{port}/nested?q=a%20b"))
        .header("host", "CHAT.test.:8443")
        .body("payload")
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(body["body"], "payload");
    assert_eq!(body["method"], "POST");
    assert!(body["url"].as_str().unwrap().ends_with("/nested?q=a%20b"));
    let mut links_ws = websocket(port, "links.test")?;
    assert_eq!(echo(&mut links_ws)?, "1:x");
    let mut chat_ws = websocket(port, "chat.test")?;
    assert_eq!(echo(&mut chat_ws)?, "1:x");
    drop(chat_ws);

    let slow_client = client.clone();
    let slow = tokio::spawn(async move {
        get(&slow_client, port, "chat.test", "/slow-asset")
            .await?
            .text()
            .await
            .map_err(anyhow::Error::from)
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    project(root, "chat", 2)?;
    deploy::write(&bucket, &build(&chat)?).await?; // No repeated hostname or special update flag.
    let updated = wait_version(&client, port, "chat.test", 2).await?;
    assert_ne!(updated["boot"], initial_chat["boot"]);
    wait_version(&client, peer_port, "chat.test", 2).await?;
    assert_eq!(
        value(&client, peer_port, "links.test", "/").await?["boot"],
        peer_links["boot"]
    );
    assert_eq!(
        slow.await??,
        "chat-1",
        "in-flight asset binding must use its original version"
    );
    tokio::time::sleep(Duration::from_millis(1300)).await; // Beyond forced cell swap age.
    let after_links = value(&client, port, "links.test", "/").await?;
    assert_eq!(
        after_links["boot"], initial_links["boot"],
        "unrelated stateless pool rebuilt"
    );
    let after_count = value(&client, port, "links.test", "/count").await?;
    assert_eq!(
        after_count["boot"], links_count["boot"],
        "unrelated Durable Object restarted"
    );
    assert_eq!(after_count["count"], 2);
    let across_nodes = value(&client, peer_port, "links.test", "/count").await?;
    assert_eq!(across_nodes["boot"], links_count["boot"]);
    assert_eq!(across_nodes["count"], 3);
    for host in ["chat.test", "links.test"] {
        assert_eq!(value(&client, peer_port, host, "/d1").await?["n"], 2);
        assert_eq!(value(&client, peer_port, host, "/kv").await?["n"], 2);
    }
    let after_state = node_state(&client, &internal).await?;
    assert_eq!(
        &after_state["deployment"]["workers"]["__celld_storage"][0],
        storage_revision
    );
    for (cell, revision) in initial_state["deployment"]["cells"].as_object().unwrap() {
        if cell.starts_with(&format!("{}:", deploy::D1_CLASS))
            || cell.starts_with(&format!("{}:", deploy::KV_CLASS))
        {
            assert_eq!(
                &after_state["deployment"]["cells"][cell], revision,
                "storage cell {cell} changed revision"
            );
        }
    }
    let new_count = value(&client, port, "chat.test", "/count").await?;
    assert_eq!(new_count["version"], 2);
    assert_eq!(
        new_count["count"], 2,
        "changed Worker's durable state was lost"
    );
    assert_eq!(echo(&mut links_ws)?, "1:x", "unrelated WebSocket closed");
    assert_eq!(
        value(&client, port, "links.test", "/service").await?["version"],
        2,
        "unchanged caller used stale service target"
    );
    assert_eq!(
        get(&client, port, "chat.test", "/asset.txt")
            .await?
            .text()
            .await?,
        "chat-2"
    );

    // A second update catches reused pools whose runtime tag predates the
    // immediately previous catalog revision. Roll back with the same primitive.
    deploy::write(&bucket, &chat_v1).await?;
    wait_version(&client, port, "chat.test", 1).await?;
    assert_eq!(
        value(&client, port, "links.test", "/").await?["boot"],
        initial_links["boot"]
    );
    assert_eq!(
        get(&client, port, "links.test", "/asset.txt")
            .await?
            .text()
            .await?,
        "links-1"
    );
    assert_eq!(echo(&mut links_ws)?, "1:x");
    let catalog = ingress::read(&bucket).await?.unwrap();
    assert_eq!(catalog.workers["links"].version, links_v1.version);
    assert!(bucket.get("deploy/current.json").await?.is_none());
    assert!(server.0.try_wait()?.is_none());
    drop(links_ws);

    // A runtime error can pass esbuild. It must retain only that Worker's
    // previous version, and must not block a subsequent unrelated update.
    std::fs::write(root.join("chat.js"), "throw new Error('bad deployment'); export default { fetch() { return new Response('bad'); } }; export class CHATCounter {}")?;
    deploy::write(&bucket, &build(&chat)?).await?;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let state = node_state(&client, &internal).await?;
        if state["deployment"]["worker_errors"]["chat"].is_string() {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "failed Worker update was not reported"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(value(&client, port, "chat.test", "/").await?["version"], 1);
    project(root, "links", 2)?;
    deploy::write(&bucket, &build(&links)?).await?;
    wait_version(&client, port, "links.test", 2).await?;
    assert_eq!(value(&client, port, "chat.test", "/").await?["version"], 1);
    assert_eq!(
        get(&client, port, "chat.test", "/asset.txt")
            .await?
            .text()
            .await?,
        "chat-1"
    );

    // Native ingress must run an asset-only application's own resolver.
    let static_dir = root.join("static");
    std::fs::create_dir(&static_dir)?;
    std::fs::write(static_dir.join("index.html"), "static site")?;
    let static_config = root.join("static.json");
    std::fs::write(
        &static_config,
        serde_json::to_vec(&json!({"name":"static", "assets":{"directory":"static"}}))?,
    )?;
    deploy::write_routed(
        &bucket,
        &build(&static_config)?,
        false,
        &["static.test".into()],
    )
    .await?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let response = get(&client, port, "static.test", "/").await?;
        if response.status().is_success() {
            assert_eq!(response.text().await?, "static site");
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "asset-only hostname did not load"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for host in ["chat.test", "links.test"] {
        assert_eq!(value(&client, peer_port, host, "/r2").await?["value"], "1");
        assert_eq!(
            value(&client, peer_port, host, "/workflow-status").await?["output"]["version"],
            1
        );
    }
    drop(peer);
    drop(server);
    Ok(())
}

async fn publication_preserves_default_and_merges_concurrent_workers() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let bucket = dev::open_local_bucket(&temp.path().join("objects.sqlite3"))?;
    let chat = project(temp.path(), "chat", 1)?;
    let links = project(temp.path(), "links", 1)?;
    let chat_v1 = build(&chat)?;
    let links_v1 = build(&links)?;
    deploy::write(&bucket, &chat_v1).await?;
    let default = bucket.get("deploy/current.json").await?.unwrap().0;
    deploy::write_routed(&bucket, &links_v1, true, &[]).await?;
    assert_eq!(bucket.get("deploy/current.json").await?.unwrap().0, default);
    deploy::write_routed(&bucket, &chat_v1, false, &["chat.test".into()]).await?;
    deploy::write_routed(&bucket, &links_v1, false, &["links.test".into()]).await?;
    project(temp.path(), "chat", 2)?;
    project(temp.path(), "links", 2)?;
    let chat_v2 = std::sync::Arc::new(build(&chat)?);
    let links_v2 = std::sync::Arc::new(build(&links)?);
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let publish = |built: std::sync::Arc<deploy::Built>| {
        let bucket = bucket.clone();
        let start = start.clone();
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            runtime.block_on(async move {
                start.wait().await;
                deploy::write(&bucket, &built).await
            })
        })
    };
    let (a, b) = tokio::join!(publish(chat_v2.clone()), publish(links_v2.clone()));
    a??;
    b??;
    let catalog = ingress::read(&bucket).await?.unwrap();
    assert_eq!(catalog.workers["chat"].version, chat_v2.version);
    assert_eq!(catalog.workers["links"].version, links_v2.version);
    assert_eq!(bucket.get("deploy/current.json").await?.unwrap().0, default);
    assert!(
        deploy::write_routed(&bucket, &links_v2, false, &["chat.test".into()])
            .await
            .is_err()
    );
    assert_eq!(
        ingress::read(&bucket).await?.unwrap().hosts["chat.test"],
        "chat"
    );
    // Catalog v2 permits background lifecycles and pins the Worker manifest.
    assert_eq!(ingress::read(&bucket).await?.unwrap().schema_version, 2);
    Ok(())
}

async fn legacy_reload_and_retained_service_only_dependency() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let state = root.join(".celld/dev");
    std::fs::create_dir_all(&state)?;
    let bucket = dev::open_local_bucket(&state.join("objects.sqlite3"))?;
    let chat = project(root, "chat", 1)?;
    let links = project(root, "links", 1)?;
    deploy::write_routed(&bucket, &build(&chat)?, true, &[]).await?;
    deploy::write(&bucket, &build(&links)?).await?;
    let port = free_port()?;
    let log = root.join("server.log");
    let _server = start_dev(&links, port, &log)?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let first = wait_version(&client, port, "any.test", 1).await?;
    assert_eq!(
        value(&client, port, "any.test", "/service").await?["version"],
        1
    );
    let internal = internal_addr(&log)?;
    project(root, "chat", 2)?;
    deploy::write_routed(&bucket, &build(&chat)?, true, &[]).await?;
    // Legacy reload still rebuilds the primary graph and reads named pointers.
    client
        .post(format!("http://{internal}/reload"))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        value(&client, port, "any.test", "/service").await?["version"],
        2
    );
    assert_ne!(
        value(&client, port, "any.test", "/").await?["boot"],
        first["boot"]
    );
    assert!(ingress::read(&bucket).await?.is_none());

    let default = bucket.get("deploy/current.json").await?.unwrap().0;
    deploy::write_routed(&bucket, &build(&links)?, false, &["links.test".into()]).await?;
    let deadline = Instant::now() + Duration::from_secs(15);
    while get(&client, port, "any.test", "/").await?.status() != 421 {
        anyhow::ensure!(
            Instant::now() < deadline,
            "hostname migration did not apply"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        value(&client, port, "links.test", "/service").await?["version"],
        2
    );
    assert!(ingress::read(&bucket)
        .await?
        .unwrap()
        .workers
        .contains_key("chat"));

    // Desired code removes CHAT but fails to load. The retained version still
    // needs CHAT, even though no desired manifest or hostname refers to it.
    let mut config: Value = serde_json::from_slice(&std::fs::read(&links)?)?;
    config.as_object_mut().unwrap().remove("services");
    std::fs::write(&links, serde_json::to_vec(&config)?)?;
    std::fs::write(root.join("links.js"), "throw new Error('broken caller'); export default { fetch() { return new Response('bad'); } }; export class LINKSCounter {}")?;
    deploy::write(&bucket, &build(&links)?).await?;
    let deadline = Instant::now() + Duration::from_secs(15);
    while !node_state(&client, &internal).await?["deployment"]["worker_errors"]["links"].is_string()
    {
        anyhow::ensure!(Instant::now() < deadline, "failed caller was not reported");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        value(&client, port, "links.test", "/service").await?["version"],
        2
    );
    project(root, "chat", 3)?;
    deploy::write(&bucket, &build(&chat)?).await?;
    let deadline = Instant::now() + Duration::from_secs(15);
    while value(&client, port, "links.test", "/service").await?["version"] != 3 {
        anyhow::ensure!(
            Instant::now() < deadline,
            "service-only update did not apply"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(bucket.get("deploy/current.json").await?.unwrap().0, default);
    assert_eq!(get(&client, port, "chat.test", "/").await?.status(), 421);
    Ok(())
}

fn background_project(
    root: &Path,
    name: &str,
    version: u32,
    cron: bool,
    consumer: bool,
    broken: bool,
) -> Result<PathBuf> {
    let source = format!(
        r#"
const VERSION = {version};
{failure}
async function db(env) {{
  await env.DB.prepare('CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, kind TEXT, version INTEGER, n INTEGER)').run();
}}
async function record(env, id, kind) {{
  await db(env);
  await env.DB.prepare('INSERT INTO events VALUES (?, ?, ?, 1) ON CONFLICT(id) DO UPDATE SET version=excluded.version,n=n+1').bind(id, kind, VERSION).run();
}}
export default {{
  async fetch(request, env) {{
    const url = new URL(request.url);
    if (url.pathname === '/send') {{ await env.OUT.send(url.searchParams.get('id')); return Response.json({{sent:true}}); }}
    await db(env);
    const rows = await env.DB.prepare('SELECT * FROM events ORDER BY id').all();
    return Response.json({{version:VERSION, events:rows.results}});
  }},
  async scheduled(controller, env) {{ await record(env, 'cron-' + controller.scheduledTime, 'cron'); }},
  async queue(batch, env) {{ for (const message of batch.messages) {{ await record(env, message.body, 'queue'); message.ack(); }} }}
}};
"#,
        failure = if broken {
            "throw new Error('broken background app');"
        } else {
            ""
        }
    );
    std::fs::write(root.join(format!("{name}.js")), source)?;
    let mut config = json!({
        "name":name,"main":format!("{name}.js"),"compatibility_date":"2026-01-01",
        "d1_databases":[{"binding":"DB","database_name":if name == "jobs" { "clock-a" } else { name },"database_id":if name == "jobs" { "clock-a" } else { name }}],
        "queues":{"producers":[{"binding":"OUT","queue":"work"}]}
    });
    if cron {
        config["triggers"] = json!({"crons":["* * * * *"]});
    }
    if consumer {
        config["queues"]["consumers"] =
            json!([{"queue":"work","max_batch_size":1,"max_batch_timeout":1}]);
    }
    let path = root.join(format!("{name}.json"));
    std::fs::write(&path, serde_json::to_vec(&config)?)?;
    Ok(path)
}

async fn wait_event(
    client: &reqwest::Client,
    port: u16,
    host: &str,
    event: &str,
    version: u32,
) -> Result<Value> {
    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        let state = value(client, port, host, "/").await?;
        if let Some(row) = state["events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == event && row["version"] == version)
        {
            return Ok(row.clone());
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "missing {event} from consumer v{version}: {state}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn background_apps_share_one_fleet() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let result = background_apps_at(temp.path()).await;
    if result.is_err() {
        for name in ["server.log", "peer.log"] {
            let log = std::fs::read_to_string(temp.path().join(name)).unwrap_or_default();
            eprintln!(
                "{name}:\n{}",
                log.lines()
                    .filter(|line| line.contains("WARN")
                        || line.contains("ERROR")
                        || line.contains("Queue")
                        || line.contains("generation")
                        || line.contains("__Queue"))
                    .collect::<Vec<_>>()
                    .join("\n")
            );
        }
    }
    result
}

async fn background_apps_at(root: &Path) -> Result<()> {
    let state = root.join(".celld/dev");
    std::fs::create_dir_all(&state)?;
    let bucket = dev::open_local_bucket(&state.join("objects.sqlite3"))?;
    let a = background_project(root, "clock-a", 1, true, false, false)?;
    let b = background_project(root, "clock-b", 1, true, false, false)?;
    deploy::write_deployment(&bucket, &build(&a)?, true, &[], true).await?;
    deploy::write_routed(&bucket, &build(&b)?, true, &[]).await?;
    let catalog = ingress::read(&bucket).await?.unwrap();
    assert!(catalog.hosts.is_empty());
    assert_eq!(catalog.workers.len(), 2);
    assert!(bucket.get("deploy/current.json").await?.is_none());
    let port = free_port()?;
    let peer_port = free_port()?;
    let log = root.join("server.log");
    let peer_log = root.join("peer.log");
    let server = start_dev(&a, port, &log)?;
    let peer = start_peer(root, peer_port, &peer_log)?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    // A fleet with no HTTP selectors is still a serving background fleet.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if get(&client, port, "unknown.test", "/")
            .await
            .is_ok_and(|r| r.status() == 421)
        {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "background-only fleet failed to boot: {}",
            std::fs::read_to_string(&log).unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    deploy::write_routed(&bucket, &build(&a)?, false, &["a.test".into()]).await?;
    deploy::write_routed(&bucket, &build(&b)?, false, &["b.test".into()]).await?;
    wait_version(&client, port, "a.test", 1).await?;
    wait_version(&client, peer_port, "b.test", 1).await?;
    // Backlog exists before there is a consumer. Attaching must wake it.
    value(&client, port, "a.test", "/send?id=before-attach").await?;
    let jobs = background_project(root, "jobs", 1, false, true, false)?;
    deploy::write_routed(&bucket, &build(&jobs)?, true, &[]).await?;
    wait_event(&client, peer_port, "a.test", "before-attach", 1).await?;
    let published = bucket.get(ingress::CATALOG_KEY).await?.unwrap().0;
    let competing = background_project(root, "competing", 1, false, true, false)?;
    assert!(
        deploy::write_routed(&bucket, &build(&competing)?, true, &[])
            .await
            .is_err()
    );
    assert_eq!(
        bucket.get(ingress::CATALOG_KEY).await?.unwrap().0,
        published
    );
    let internal = internal_addr(&log)?;
    let before = node_state(&client, &internal).await?;
    let broker_revision = before["deployment"]["workers"]["__celld_queues"].clone();
    // Updating only the producer must not pin it to a stale consumer policy.
    background_project(root, "clock-b", 2, true, false, false)?;
    deploy::write(&bucket, &build(&b)?).await?;
    wait_version(&client, port, "b.test", 2).await?;
    assert_eq!(
        node_state(&client, &internal).await?["deployment"]["workers"]["__celld_queues"],
        broker_revision
    );
    background_project(root, "jobs", 2, false, true, false)?;
    let good_jobs = build(&jobs)?;
    deploy::write(&bucket, &good_jobs).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    value(&client, peer_port, "a.test", "/send?id=consumer-update").await?;
    wait_event(&client, port, "a.test", "consumer-update", 2).await?;
    // Failed code tries to remove the attachment. Last-good code AND policy survive.
    background_project(root, "jobs", 3, false, false, true)?;
    deploy::write(&bucket, &build(&jobs)?).await?;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if node_state(&client, &internal).await?["deployment"]["worker_errors"]["jobs"].is_string()
        {
            break;
        }
        anyhow::ensure!(Instant::now() < deadline, "background failure not reported");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    value(&client, port, "a.test", "/send?id=fallback").await?;
    wait_event(&client, peer_port, "a.test", "fallback", 2).await?;
    // Both schedules run, once per occurrence across the two nodes.
    let deadline = Instant::now() + Duration::from_secs(70);
    loop {
        let av = value(&client, port, "a.test", "/").await?;
        let bv = value(&client, peer_port, "b.test", "/").await?;
        let crons = |v: &Value| {
            v["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r["kind"] == "cron")
                .cloned()
                .collect::<Vec<_>>()
        };
        let ac = crons(&av);
        let bc = crons(&bv);
        if !ac.is_empty() && !bc.is_empty() {
            assert!(
                ac.iter().chain(&bc).all(|row| row["n"] == 1),
                "duplicate cron occurrence: {av} {bv}"
            );
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "per-app crons did not run: {av} {bv}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    // Detach, accumulate another backlog, then reattach without a producer write.
    background_project(root, "jobs", 4, false, false, false)?;
    deploy::write(&bucket, &build(&jobs)?).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    value(&client, port, "a.test", "/send?id=reattach").await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!value(&client, port, "a.test", "/").await?["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|r| r["id"] == "reattach"));
    deploy::write(&bucket, &good_jobs).await?;
    wait_event(&client, peer_port, "a.test", "reattach", 2).await?;
    // Mutable legacy attachment objects cannot override this pinned catalog.
    bucket
        .put("deploy/queues/work/consumer.json", b"not JSON".to_vec())
        .await?;
    client
        .post(format!("http://{internal}/reload"))
        .send()
        .await?
        .error_for_status()?;
    value(&client, port, "a.test", "/send?id=pinned").await?;
    wait_event(&client, peer_port, "a.test", "pinned", 2).await?;
    // Removing the final trigger disarms A while B keeps its own schedule.
    background_project(root, "clock-a", 2, false, false, false)?;
    deploy::write(&bucket, &build(&a)?).await?;
    wait_version(&client, port, "a.test", 2).await?;
    wait_version(&client, peer_port, "a.test", 2).await?;
    let cron_count = |v: &Value| {
        v["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "cron")
            .count()
    };
    let a_count = cron_count(&value(&client, port, "a.test", "/").await?);
    let b_count = cron_count(&value(&client, peer_port, "b.test", "/").await?);
    let deadline = Instant::now() + Duration::from_secs(70);
    loop {
        if cron_count(&value(&client, peer_port, "b.test", "/").await?) > b_count {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "unchanged B scheduler stopped after removing A's final trigger"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(
        cron_count(&value(&client, port, "a.test", "/").await?),
        a_count
    );
    drop(peer);
    drop(server);
    Ok(())
}

// celld's host operations share a process-wide async domain. Keep all local
// store scenarios in one runtime so one test cannot shut down another's I/O.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hostname_routing_and_independent_deployments() -> Result<()> {
    publication_preserves_default_and_merges_concurrent_workers()
        .await
        .context("concurrent publication")?;
    hostname_updates_preserve_other_workers_objects_and_websockets()
        .await
        .context("two-node independent deployments")?;
    legacy_reload_and_retained_service_only_dependency()
        .await
        .context("legacy reload and retained dependencies")?;
    background_apps_share_one_fleet()
        .await
        .context("multi-app background services")?;
    Ok(())
}
