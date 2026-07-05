// src/main.rs
#[macro_use]
extern crate rocket;

use dotenv::dotenv;
use rocket_okapi::openapi_get_routes;
use rocket_okapi::swagger_ui::{make_swagger_ui, SwaggerUIConfig};
use rocket_prometheus::PrometheusMetrics;
use std::sync::Arc;

mod routes;
mod auth;
mod extractors;
mod storage;
mod publish_rabbit;
mod push_consumer;

use publish_rabbit::PublishRabbitPool;

#[tokio::main]
async fn main() {
    dotenv().ok();

    println!("Starting server...");

    let prometheus = PrometheusMetrics::new();

    // RabbitMQ publish-side pool: `do_publish` (routes.rs) pushes a small
    // "package@version is ready" event here every time an npm client
    // publishes an allowlisted package. Connects (with retry/backoff inside
    // PublishRabbitPool::new()) before the server starts serving requests,
    // same as the upload-service's UploadRabbitPool.
    println!("Connecting to RabbitMQ for npm publish events...");
    let publish_rabbit_pool: publish_rabbit::PublishRabbitPoolRef =
        Arc::new(PublishRabbitPool::new().await);

    // Background task: consumes those events and does the actual push to
    // npmjs.org (or NPM_REGISTRY). Runs in-process alongside the Rocket
    // server rather than as a separate binary/pod, mirroring how the
    // upload-service runs its S3-mirror consumer. Replaces the retired
    // `public-registry-publisher push-node` cron job. Fire-and-forget: it
    // reconnects forever internally and never returns control to main().
    push_consumer::start_npm_push_consumer();

    let server = rocket::build()
        .attach(prometheus.clone())
        .manage(publish_rabbit_pool)
        .mount("/api", openapi_get_routes![])
        .mount(
            "/api-docs",
            make_swagger_ui(&SwaggerUIConfig {
                url: "/api/openapi.json".to_owned(),
                ..Default::default()
            }),
        )
        .mount("/metrics", prometheus)
        .mount(
            "/",
            routes![
                routes::index,
                routes::package_details,
                routes::scoped_package_details,
                routes::publish,
                routes::scoped_publish,
                routes::download,
                routes::scoped_download,
                auth::handle_auth,
                auth::logout,
            ],
        );
        // .register("/", catchers![routes::unauthorized]);

    server.launch().await.expect("Failed to launch Rocket");
}