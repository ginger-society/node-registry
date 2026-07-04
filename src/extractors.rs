// src/extractors.rs
use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
use rocket::http::Status;
use rocket::request::{FromRequest, Outcome, Request};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::env;


pub struct RequestHeaders {
    pub accept: Option<String>,
    pub authorization: Option<String>,
}

#[rocket::async_trait]
impl<'r> FromRequest<'r> for RequestHeaders {
    type Error = ();

    async fn from_request(request: &'r Request<'_>) -> Outcome<Self, Self::Error> {
        Outcome::Success(RequestHeaders {
            accept: request.headers().get_one("Accept").map(str::to_string),
            authorization: request.headers().get_one("Authorization").map(str::to_string),
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct JwtClaims {
    exp: usize,
    #[serde(flatten)]
    extra: HashMap<String, serde_json::Value>,
}

fn validate_jwt(token: &str) -> bool {
    let secret = match env::var("JWT_SECRET_KEY") {
        Ok(s) => s,
        Err(_) => return false,
    };
    let mut v = Validation::new(Algorithm::HS256);
    v.validate_exp = true;
    decode::<JwtClaims>(token, &DecodingKey::from_secret(secret.as_bytes()), &v).is_ok()
}

pub struct BearerAuth;

#[rocket::async_trait]
impl<'r> FromRequest<'r> for BearerAuth {
    type Error = ();

    async fn from_request(request: &'r Request<'_>) -> Outcome<Self, Self::Error> {
        let header = match request.headers().get_one("Authorization") {
            Some(h) => h,
            None => return Outcome::Error((Status::Unauthorized, ())),
        };

        let token = match header.strip_prefix("Bearer ") {
            Some(t) => t.trim(),
            None => return Outcome::Error((Status::Unauthorized, ())),
        };

        if validate_jwt(token) {
            Outcome::Success(BearerAuth)
        } else {
            Outcome::Error((Status::Unauthorized, ()))
        }
    }
}