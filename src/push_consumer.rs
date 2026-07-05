//! Background consumer that mirrors newly-published internal npm packages
//! out to the public npm registry (npmjs.org by default).
//!
//! Replaces the old `public-registry-publisher push-node` one-shot CLI:
//! instead of a cron job periodically scanning the verdaccio storage
//! directory, `do_publish` (in `routes.rs`) fires a small RabbitMQ event the
//! moment a version lands, and this task reacts to it right away.
//!
//! The queue message is deliberately just a pointer (`package`, `version`,
//! `tarball_filename`) — this consumer re-reads the manifest and tarball
//! from this server's own `storage` module rather than trusting a payload
//! that travelled through the broker. That mirrors how the S3-mirror
//! consumer re-reads from the filesystem instead of embedding file bytes in
//! its RabbitMQ messages.
//!
//! Fire-and-forget from main()'s point of view: `start_npm_push_consumer`
//! spawns this and never returns control — it reconnects to RabbitMQ forever
//! on connection loss.

use crate::publish_rabbit::NPM_PUBLISH_EXCHANGE;
use crate::storage;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use futures_util::stream::StreamExt;
use lapin::{
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicQosOptions,
        ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
    },
    types::FieldTable,
    Connection, ConnectionProperties, ExchangeKind,
};
use serde_json::{json, Value};
use sha1::{Digest as _, Sha1};
use sha2::{Digest as _, Sha512};
use std::time::Duration;

/// Durable queue this consumer owns. Bound to `NPM_PUBLISH_EXCHANGE` with a
/// wildcard binding so it picks up events for every package regardless of
/// routing key.
const QUEUE_NAME: &str = "npm.publish.push-to-npmjs";

/// Per-message retry budget for transient failures (network blips, npmjs
/// 5xx, etc.) before the message is dead-lettered / dropped instead of
/// requeued forever.
const MAX_ATTEMPTS: u32 = 5;

/// Spawns the consumer loop. Call once from `main()` after Rocket state is
/// set up; does not block.
pub fn start_npm_push_consumer() {
    tokio::spawn(async move {
        loop {
            if let Err(e) = run().await {
                eprintln!("[npm-push-consumer] connection loop ended: {:#}", e);
            }
            eprintln!("[npm-push-consumer] reconnecting to RabbitMQ in 5s...");
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
}

async fn run() -> anyhow::Result<()> {
    let uri = std::env::var("RABBITMQ_URI")
        .map_err(|_| anyhow::anyhow!("RABBITMQ_URI not set"))?;

    let conn = Connection::connect(&uri, ConnectionProperties::default()).await?;
    let channel = conn.create_channel().await?;

    // Idempotent: matches the declaration in publish_rabbit.rs. Whichever
    // side starts first wins; the other just confirms the same shape.
    channel
        .exchange_declare(
            NPM_PUBLISH_EXCHANGE,
            ExchangeKind::Topic,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;

    channel
        .queue_declare(
            QUEUE_NAME,
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;

    channel
        .queue_bind(
            QUEUE_NAME,
            NPM_PUBLISH_EXCHANGE,
            "npm.publish.#",
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;

    // One in-flight message at a time: pushes to npmjs are already fairly
    // slow (base64 tarball upload + hashing), no need to fan this out yet.
    channel.basic_qos(1, BasicQosOptions::default()).await?;

    let mut consumer = channel
        .basic_consume(
            QUEUE_NAME,
            "npm-push-consumer",
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;

    println!("[npm-push-consumer] listening on '{}'", QUEUE_NAME);

    while let Some(delivery) = consumer.next().await {
        let delivery = match delivery {
            Ok(d) => d,
            Err(e) => {
                eprintln!("[npm-push-consumer] delivery error: {:#}", e);
                continue;
            }
        };

        match handle_message(&delivery.data).await {
            Ok(()) => {
                if let Err(e) = delivery.ack(BasicAckOptions::default()).await {
                    eprintln!("[npm-push-consumer] ack failed: {:#}", e);
                }
            }
            Err(e) => {
                eprintln!("[npm-push-consumer] giving up on message: {:#}", e);
                // requeue=false: handle_message already retried transient
                // failures internally, so anything reaching here is either a
                // malformed message or a permanent (4xx) rejection from
                // npmjs. Point QUEUE_NAME at a dead-letter exchange if you
                // want to inspect these instead of dropping them.
                if let Err(e) = delivery
                    .nack(BasicNackOptions {
                        requeue: false,
                        ..Default::default()
                    })
                    .await
                {
                    eprintln!("[npm-push-consumer] nack failed: {:#}", e);
                }
            }
        }
    }

    Ok(())
}

async fn handle_message(body: &[u8]) -> anyhow::Result<()> {
    let event: Value = serde_json::from_slice(body)?;
    let name = event
        .get("package")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("event missing 'package'"))?
        .to_string();
    let version = event
        .get("version")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("event missing 'version'"))?
        .to_string();
    let tarball_filename = event
        .get("tarball_filename")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("event missing 'tarball_filename'"))?
        .to_string();

    let mut attempt = 0u32;
    loop {
        attempt += 1;
        match push_one(&name, &version, &tarball_filename).await {
            Ok(()) => return Ok(()),
            Err(e) if attempt < MAX_ATTEMPTS => {
                let backoff = Duration::from_secs(2u64.pow(attempt.min(5)));
                eprintln!(
                    "[npm-push-consumer] {}@{} attempt {}/{} failed: {:#}; retrying in {:?}",
                    name, version, attempt, MAX_ATTEMPTS, e, backoff
                );
                tokio::time::sleep(backoff).await;
            }
            Err(e) => return Err(e),
        }
    }
}

async fn push_one(name: &str, version: &str, tarball_filename: &str) -> anyhow::Result<()> {
    let registry =
        std::env::var("NPM_REGISTRY").unwrap_or_else(|_| "https://registry.npmjs.org".to_string());
    let token = std::env::var("NPM_TOKEN")
        .map_err(|_| anyhow::anyhow!("NPM_TOKEN not set, cannot push to public registry"))?;

    // Re-read from our own storage rather than trusting the queue message
    // for anything beyond "look at this package@version".
    let manifest = storage::read_manifest(name)
        .ok_or_else(|| anyhow::anyhow!("manifest for '{}' disappeared before push", name))?;
    let version_info = manifest
        .versions
        .get(version)
        .ok_or_else(|| anyhow::anyhow!("version {}@{} disappeared before push", name, version))?;

    let tarball_bytes = storage::read_tarball(name, tarball_filename).ok_or_else(|| {
        anyhow::anyhow!(
            "tarball {} for {}@{} missing on disk",
            tarball_filename,
            name,
            version
        )
    })?;

    let client = reqwest::Client::new();

    if version_exists(&client, &registry, &token, name, version).await? {
        println!(
            "[npm-push-consumer] {}@{} already on {}, skipping",
            name, version, registry
        );
        return Ok(());
    }

    let mut sha1 = Sha1::new();
    sha1.update(&tarball_bytes);
    let shasum = hex::encode(sha1.finalize());

    let mut sha512 = Sha512::new();
    sha512.update(&tarball_bytes);
    let integrity = format!("sha512-{}", STANDARD.encode(sha512.finalize()));

    let encoded_tarball = STANDARD.encode(&tarball_bytes);
    let tarball_url = format!(
        "{}/{}/-/{}",
        registry.trim_end_matches('/'),
        encode_pkg_name(name),
        tarball_filename
    );

    // version_info is this server's own VersionInfo (Serialize) — reuse it
    // as the npm "version" doc wholesale rather than re-parsing the tarball,
    // just overriding dist with the real hashes + public tarball URL.
    let mut version_doc = serde_json::to_value(version_info)?;
    if let Value::Object(ref mut map) = version_doc {
        map.insert(
            "dist".to_string(),
            json!({
                "integrity": integrity,
                "shasum": shasum,
                "tarball": tarball_url,
            }),
        );
    }

    let mut attachments = serde_json::Map::new();
    attachments.insert(
        tarball_filename.to_string(),
        json!({
            "content_type": "application/octet-stream",
            "data": encoded_tarball,
            "length": tarball_bytes.len(),
        }),
    );

    let mut versions_map = serde_json::Map::new();
    versions_map.insert(version.to_string(), version_doc);

    let body = json!({
        "_id": name,
        "name": name,
        "description": version_info.description.clone(),
        "dist-tags": { "latest": version },
        "versions": versions_map,
        "access": "public",
        "_attachments": attachments,
    });

    let url = format!("{}/{}", registry.trim_end_matches('/'), encode_pkg_name(name));
    let resp = client
        .put(&url)
        .bearer_auth(&token)
        .json(&body)
        .send()
        .await?;

    let status = resp.status();
    if status.is_success() {
        println!("[npm-push-consumer] pushed {}@{} to {}", name, version, registry);
        return Ok(());
    }

    let text = resp.text().await.unwrap_or_default();
    if status.as_u16() == 409 || text.to_lowercase().contains("cannot publish over") {
        println!(
            "[npm-push-consumer] {}@{} was published concurrently, treating as success",
            name, version
        );
        return Ok(());
    }

    anyhow::bail!(
        "npm publish of {}@{} failed: HTTP {} - {}",
        name,
        version,
        status,
        text.trim()
    );
}

/// npm registry package names must have `/` percent-encoded in URLs (scoped
/// packages), but `@` is left literal — same rule as the retired CLI's
/// `npm::encode_pkg_name`.
fn encode_pkg_name(pkg: &str) -> String {
    if let Some((scope, name)) = pkg.split_once('/') {
        format!("{}%2f{}", scope, urlencoding::encode(name))
    } else {
        urlencoding::encode(pkg).to_string()
    }
}

async fn version_exists(
    client: &reqwest::Client,
    registry: &str,
    token: &str,
    pkg: &str,
    version: &str,
) -> anyhow::Result<bool> {
    let url = format!(
        "{}/{}/{}",
        registry.trim_end_matches('/'),
        encode_pkg_name(pkg),
        urlencoding::encode(version)
    );
    let resp = client.get(&url).bearer_auth(token).send().await?;
    match resp.status().as_u16() {
        200 => Ok(true),
        404 => Ok(false),
        other => anyhow::bail!(
            "unexpected status {} checking {}@{} on {}",
            other,
            pkg,
            version,
            registry
        ),
    }
}