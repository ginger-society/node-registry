use askama::Template;
use chrono::{DateTime, Utc};
use rocket::http::{ContentType, Status};
use rocket::response::{self, Responder};
use rocket::{Request, Response, State};
use std::io::Cursor;
use crate::extractors::BearerAuth;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use rocket::fs::NamedFile;
use rocket::serde::json::Json;
use rocket::tokio::fs::File as TokioFile;
use serde_json::Value;
use crate::storage::{self, Manifest};
use crate::publish_rabbit::{self, PublishRabbitPoolRef};
use rocket::http::CookieJar;
use rocket::http::Header;
use crate::extractors::RequestHeaders;



fn wants_json(accept: Option<&str>, authorization: Option<&str>) -> bool {
    // npm/pnpm send an Authorization header on every request once a
    // registry-scoped _authToken is configured, and their Accept header
    // is typically application/json or the abbreviated-manifest MIME type.
    // Browsers send neither in a way that would trip this.
    authorization.is_some()
        || accept
            .map(|a| a.contains("application/json") || a.contains("vnd.npm"))
            .unwrap_or(false)
}

/// Packages approved to be mirrored out to the public npm registry, read
/// from the same `SYNC_PACKAGES` env var the (now-retired)
/// `public-registry-publisher push-node` CLI used, so the allowlist doesn't
/// need to move anywhere. Re-read on every publish rather than cached at
/// startup — this is a low-frequency path and it lets the allowlist be
/// updated without restarting the registry server.
fn should_sync_to_public_registry(name: &str) -> bool {
    std::env::var("SYNC_PACKAGES")
        .map(|raw| {
            raw.split(',')
                .map(|s| s.trim())
                .any(|pkg| pkg == name)
        })
        .unwrap_or(false)
}

pub enum PageOrRedirect<T> {
    Page(T),
    Redirect(rocket::response::Redirect),
}

impl<'r, T: Responder<'r, 'static>> Responder<'r, 'static> for PageOrRedirect<T> {
    fn respond_to(self, req: &'r Request<'_>) -> response::Result<'static> {
        match self {
            PageOrRedirect::Page(t) => t.respond_to(req),
            PageOrRedirect::Redirect(r) => r.respond_to(req),
        }
    }
}

// ── List page ────────────────────────────────────────────────────────────────

pub struct PackageListItem {
    pub name: String,
    pub description: Option<String>,
}

#[derive(Template)]
#[template(path = "index.html")]
pub struct IndexTemplate {
    pub packages: Vec<PackageListItem>,
}

impl<'r> Responder<'r, 'static> for IndexTemplate {
    fn respond_to(self, _req: &'r Request<'_>) -> response::Result<'static> {
        let html = self.render().map_err(|_| Status::InternalServerError)?;
        Response::build().header(ContentType::HTML).sized_body(html.len(), Cursor::new(html)).ok()
    }
}

#[get("/")]
pub fn index(cookies: &CookieJar<'_>) -> PageOrRedirect<IndexTemplate> {
    if let Err(redirect) = crate::auth::require_auth(cookies, "/") {
        return PageOrRedirect::Redirect(redirect);
    }

    let names = storage::list_packages();
    let packages = names
        .into_iter()
        .filter_map(|name| {
            let manifest = storage::read_manifest(&name)?;
            let latest = manifest.dist_tags.get("latest")?;
            let description = manifest
                .versions
                .get(latest)
                .and_then(|v| v.description.clone());
            Some(PackageListItem { name, description })
        })
        .collect();

    PageOrRedirect::Page(IndexTemplate { packages })
}

// ── Details page ─────────────────────────────────────────────────────────────

pub struct VersionRow {
    pub version: String,
    pub published_ago: String,
}

#[derive(Template)]
#[template(path = "details.html")]
pub struct DetailsTemplate {
    pub name: String,
    pub description: Option<String>,
    pub latest_version: String,
    pub published_ago: String,
    pub readme_html: String,
    pub versions: Vec<VersionRow>,
    pub node_engine: Option<String>,
    pub file_count: String,
    pub size: String,
    pub license: Option<String>,
}

impl<'r> Responder<'r, 'static> for DetailsTemplate {
    fn respond_to(self, _req: &'r Request<'_>) -> response::Result<'static> {
        let html = self.render().map_err(|_| Status::InternalServerError)?;
        Response::build().header(ContentType::HTML).sized_body(html.len(), Cursor::new(html)).ok()
    }
}

/// Renders a rough "X months/days ago" string from an ISO 8601 timestamp,
/// matching the spirit of dayjs's fromNow() used in the original Verdaccio UI.
fn time_ago(iso: &str) -> String {
    let parsed = match DateTime::parse_from_rfc3339(iso) {
        Ok(dt) => dt.with_timezone(&Utc),
        Err(_) => return "unknown".to_string(),
    };
    let now = Utc::now();
    let days = (now - parsed).num_days();

    if days < 1 {
        "today".to_string()
    } else if days == 1 {
        "1 day ago".to_string()
    } else if days < 30 {
        format!("{} days ago", days)
    } else if days < 365 {
        format!("{} months ago", days / 30)
    } else {
        format!("{} years ago", days / 365)
    }
}

fn format_size(bytes: u64) -> String {
    if bytes >= 1_000_000 {
        format!("{:.1} MB", bytes as f64 / 1_000_000.0)
    } else if bytes >= 1_000 {
        format!("{:.1} kB", bytes as f64 / 1_000.0)
    } else {
        format!("{} Bytes", bytes)
    }
}

fn render_readme(raw: &str) -> String {
    // Basic Markdown → HTML. Swap for a real Markdown crate (e.g. `pulldown-cmark`)
    // once you're ready — this is a minimal placeholder so the page renders
    // something rather than raw Markdown text.
    format!("<pre>{}</pre>", html_escape(raw))
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}
#[get("/<name>", rank = 10)]
pub fn package_details(name: String, cookies: &CookieJar<'_>, headers: RequestHeaders) -> PageOrRedirect<DetailsOrJson> {
    if wants_json(headers.accept.as_deref(), headers.authorization.as_deref()) {
        return PageOrRedirect::Page(DetailsOrJson::Json(manifest_json(&name)));
    }

    if let Err(redirect) = crate::auth::require_auth(cookies, &format!("/{}", name)) {
        return PageOrRedirect::Redirect(redirect);
    }
    PageOrRedirect::Page(DetailsOrJson::Html(render_details(name)))
}

#[get("/<scope>/<name>", rank = 5)]
pub fn scoped_package_details(scope: String, name: String, cookies: &CookieJar<'_>, headers: RequestHeaders) -> PageOrRedirect<DetailsOrJson> {
    let full_name = format!("{}/{}", scope, name);

    if wants_json(headers.accept.as_deref(), headers.authorization.as_deref()) {
        return PageOrRedirect::Page(DetailsOrJson::Json(manifest_json(&full_name)));
    }

    if let Err(redirect) = crate::auth::require_auth(cookies, &format!("/{}", full_name)) {
        return PageOrRedirect::Redirect(redirect);
    }
    PageOrRedirect::Page(DetailsOrJson::Html(render_details(full_name)))
}

impl<'r> Responder<'r, 'static> for DetailsOrJson {
    fn respond_to(self, req: &'r Request<'_>) -> response::Result<'static> {
        match self {
            DetailsOrJson::Html(t) => t.respond_to(req),
            DetailsOrJson::Json(Some(v)) => {
                let body = serde_json::to_string(&v).unwrap_or_default();
                Response::build()
                    .header(ContentType::JSON)
                    .sized_body(body.len(), Cursor::new(body))
                    .ok()
            }
            DetailsOrJson::Json(None) => Response::build().status(Status::NotFound).ok(),
        }
    }
}

fn manifest_json(name: &str) -> Option<Value> {
    let manifest = storage::read_manifest(name)?;
    serde_json::to_value(&manifest).ok()
}

pub enum DetailsOrJson {
    Html(DetailsTemplate),
    Json(Option<Value>),
}

fn render_details(name: String) -> DetailsTemplate {
    let manifest = match storage::read_manifest(&name) {
        Some(m) => m,
        None => return not_found_details(name),
    };
    let latest_tag = manifest.dist_tags.get("latest").cloned().unwrap_or_default();
    let latest = match manifest.versions.get(&latest_tag) {
        Some(v) => v,
        None => return not_found_details(name),
    };

    let published_ago = manifest
        .time
        .get(&latest_tag)
        .map(|t| time_ago(t))
        .unwrap_or_else(|| "unknown".to_string());

    let readme_source = latest.readme.clone().or_else(|| manifest.readme.clone()).unwrap_or_default();
    let readme_html = if readme_source.is_empty() { String::new() } else { render_readme(&readme_source) };

    let mut versions: Vec<VersionRow> = manifest
        .versions
        .keys()
        .map(|v| VersionRow {
            version: v.clone(),
            published_ago: manifest.time.get(v).map(|t| time_ago(t)).unwrap_or_default(),
        })
        .collect();
    versions.sort_by(|a, b| b.version.cmp(&a.version));

    let node_engine = latest
        .engines
        .as_ref()
        .and_then(|e| e.get("node"))
        .and_then(|n| n.as_str())
        .map(str::to_string);

    let file_count = latest.dist.file_count.map(|c| c.to_string()).unwrap_or_else(|| "—".to_string());
    let size = latest.dist.unpacked_size.map(format_size).unwrap_or_else(|| "—".to_string());

    DetailsTemplate {
        name: manifest.name.clone(),
        description: latest.description.clone(),
        latest_version: latest.version.clone(),
        published_ago,
        readme_html,
        versions,
        node_engine,
        file_count,
        size,
        license: latest.license.clone(),
    }
}

fn not_found_details(name: String) -> DetailsTemplate {
    DetailsTemplate {
        name,
        description: Some("Package not found".to_string()),
        latest_version: String::new(),
        published_ago: String::new(),
        readme_html: String::new(),
        versions: vec![],
        node_engine: None,
        file_count: "—".to_string(),
        size: "—".to_string(),
        license: None,
    }
}

// ── Publish ───────────────────────────────────────────────────────────────────

/// Handles both "new package" (first publish, arrives with `_attachments`
/// containing the tarball) and "new version of an existing package" (same
/// shape, since npm always sends the full attachment on every publish — it
/// does not do incremental version-only PUTs the way dist-tag or unpublish
/// operations do). This mirrors publishANewVersion()/updateManifest()'s
/// "publish" branch in storage.ts, without the uplink-conflict check since
/// this registry has no uplinks to consult.
#[put("/<name>", data = "<payload>", rank = 10)]
pub async fn publish(
    name: String,
    payload: Json<Value>,
    _auth: BearerAuth,
    rabbit_pool: &State<PublishRabbitPoolRef>,
) -> Result<Status, Status> {
    do_publish(name, payload.into_inner(), rabbit_pool.inner()).await
}

#[put("/<scope>/<name>", data = "<payload>", rank = 5)]
pub async fn scoped_publish(
    scope: String,
    name: String,
    payload: Json<Value>,
    _auth: BearerAuth,
    rabbit_pool: &State<PublishRabbitPoolRef>,
) -> Result<Status, Status> {
    do_publish(format!("{}/{}", scope, name), payload.into_inner(), rabbit_pool.inner()).await
}

async fn do_publish(name: String, payload: Value, rabbit_pool: &PublishRabbitPoolRef) -> Result<Status, Status> {
    let versions_in = payload.get("versions").and_then(|v| v.as_object()).ok_or(Status::BadRequest)?;
    if versions_in.is_empty() {
        return Err(Status::BadRequest);
    }
    // npm publishes exactly one new version per request.
    let (version_key, version_val) = versions_in.iter().next().ok_or(Status::BadRequest)?;

    let mut manifest = storage::read_manifest(&name).unwrap_or_else(|| storage::Manifest {
        name: name.clone(),
        ..Default::default()
    });

    if manifest.versions.contains_key(version_key) {
        return Err(Status::Conflict);
    }

    let attachments = payload.get("_attachments").and_then(|a| a.as_object());
    let attachment = attachments.and_then(|a| a.values().next());

    let mut version_info: storage::VersionInfo =
        serde_json::from_value(version_val.clone()).map_err(|_| Status::BadRequest)?;

    // Track the tarball filename regardless of whether this publish carries
    // an attachment, so the post-write queue event below always has
    // something to point the push consumer at.
    let mut tarball_filename: Option<String> = None;

    if let Some(att) = attachment {
        let filename = attachments
            .and_then(|a| a.keys().next())
            .cloned()
            .unwrap_or_else(|| storage::tarball_basename(&name, version_key));

        // npm includes the scope in the attachment filename too (e.g.
        // "@ginger-society/ginger-book-4.9.1.tgz") — strip it since `name`
        // (used as the parent dir) already contains the scope.
        let filename = filename.rsplit('/').next().unwrap_or(&filename).to_string();

        let data_b64 = att.get("data").and_then(|d| d.as_str()).ok_or(Status::BadRequest)?;
        let bytes = STANDARD.decode(data_b64).map_err(|_| Status::BadRequest)?;
        if bytes.is_empty() {
            return Err(Status::BadRequest);
        }

        storage::write_tarball(&name, &filename, &bytes).map_err(|e| {
            eprintln!("write_tarball failed for {}/{}: {:?}", name, filename, e);
            Status::InternalServerError
        })?;

        let (file_count, unpacked_size) = storage::compute_tarball_stats(&bytes);
        version_info.dist.file_count = Some(file_count);
        version_info.dist.unpacked_size = Some(unpacked_size);

        let base_url = std::env::var("PUBLIC_BASE_URL").unwrap_or_else(|_| "http://localhost:4873/".to_string());
        let base_url = if base_url.ends_with('/') { base_url } else { format!("{}/", base_url) };
        version_info.dist.tarball = Some(format!("{}{}/-/{}", base_url, name, filename));

        tarball_filename = Some(filename);
    }

    let now = storage::now_iso();
    manifest.time.entry("created".to_string()).or_insert_with(|| now.clone());
    manifest.time.insert("modified".to_string(), now.clone());
    manifest.time.insert(version_key.clone(), now);

    manifest.versions.insert(version_key.clone(), version_info);

    if let Some(dist_tags) = payload.get("dist-tags").and_then(|d| d.as_object()) {
        for (tag, v) in dist_tags {
            if let Some(v_str) = v.as_str() {
                manifest.dist_tags.insert(tag.clone(), v_str.to_string());
            }
        }
    }
    manifest.dist_tags.entry("latest".to_string()).or_insert_with(|| version_key.clone());

    if manifest.name.is_empty() {
        manifest.name = name.clone();
    }
    if manifest.readme.is_none() {
        manifest.readme = payload.get("readme").and_then(|r| r.as_str()).map(str::to_string);
    }

    storage::write_manifest(&manifest).map_err(|e| {
        eprintln!("write_manifest failed for {}: {:?}", manifest.name, e);
        Status::InternalServerError
    })?;

    // Fire the "ready to push" event only once the manifest + tarball are
    // safely on disk, and only for packages on the sync allowlist — same
    // gating the retired CLI's SYNC_PACKAGES env var provided. This is
    // fire-and-forget: a broker/consumer outage delays the mirror to npmjs,
    // it doesn't fail this publish request.
    if should_sync_to_public_registry(&name) {
        let filename = tarball_filename.unwrap_or_else(|| storage::tarball_basename(&name, version_key));
        let message_body = serde_json::json!({
            "event": "npm_package_published",
            "package": name,
            "version": version_key,
            "tarball_filename": filename,
        })
        .to_string();

        let routing_key = format!("npm.publish.{}", name.replace('/', "."));
        publish_rabbit::publish_npm_ready_event(rabbit_pool, &routing_key, &message_body).await;
    }

    Ok(Status::Created)
}

// ── Download ──────────────────────────────────────────────────────────────────

#[get("/<name>/-/<filename>", rank = 3)]
pub async fn download(name: String, filename: String) -> Option<Vec<u8>> {
    storage::read_tarball(&name, &filename)
}

#[get("/<scope>/<name>/-/<filename>", rank = 2)]
pub async fn scoped_download(scope: String, name: String, filename: String) -> Option<Vec<u8>> {
    storage::read_tarball(&format!("{}/{}", scope, name), &filename)
}