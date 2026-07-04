// src/main.rs
#[macro_use]
extern crate rocket;

use dotenv::dotenv;
use rocket_okapi::openapi_get_routes;
use rocket_okapi::swagger_ui::{make_swagger_ui, SwaggerUIConfig};
use rocket_prometheus::PrometheusMetrics;

mod routes;
mod auth;
mod extractors;
mod storage;

#[tokio::main]
async fn main() {
    dotenv().ok();

    println!("Starting server...");

    let prometheus = PrometheusMetrics::new();

    let server = rocket::build()
        .attach(prometheus.clone())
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