//! The HTTP API of the box office on the framework in memory: the five answers of a command, the
//! input the API refuses itself, the two views and the list of the concerts.
#![allow(clippy::unwrap_used)]
mod support;

use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode, header},
};
use cqrsx_framework::Cqrsx;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::sync::Arc;
use support::{Mailbox, box_office};
use tower::ServiceExt;

const COMMANDS: &str = "/api/concerts/radiohead-2026-11-21/commands";
const KEY: &str = "0196f7a0-0000-7000-8000-000000000001";

async fn api() -> (Arc<Cqrsx>, Router) {
    let cqrsx = Arc::new(box_office(&Mailbox::delivering()).await);
    let router = cqrsx.router();
    (cqrsx, router)
}

/// The status and the JSON body of the answer to `request`.
async fn answer(router: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap())
}

fn post(uri: &str, key: Option<&str>, body: &Value) -> Request<Body> {
    let mut request = Request::post(uri).header(header::CONTENT_TYPE, "application/json");
    if let Some(key) = key {
        request = request.header("Idempotency-Key", key);
    }
    request.body(Body::from(body.to_string())).unwrap()
}

fn get(uri: &str) -> Request<Body> {
    Request::get(uri).body(Body::empty()).unwrap()
}

fn announce() -> Value {
    json!({ "type": "AnnounceConcert", "artist": " Radiohead ", "city": "Tbilisi", "date": "2026-11-21" })
}

fn book(seat: &str, fan: &str) -> Value {
    json!({ "type": "BookSeat", "seat": seat, "fan_id": fan, "fan_name": fan })
}

#[tokio::test]
async fn a_command_is_answered_accepted_duplicate_or_rejected() {
    let (_, router) = api().await;
    let (status, body) = answer(&router, post(COMMANDS, None, &announce())).await;
    assert_eq!(
        (status, &body["outcome"], &body["sequence"]),
        (StatusCode::CREATED, &json!("accepted"), &json!(1))
    );

    let (status, body) = answer(&router, post(COMMANDS, Some(KEY), &book("B4", "fox"))).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(
        body,
        json!({ "outcome": "accepted", "command_id": KEY, "sequence": 2 })
    );

    // The same request again, under the same key: applied before, nothing new.
    let (status, body) = answer(&router, post(COMMANDS, Some(KEY), &book("B4", "fox"))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({ "outcome": "duplicate", "command_id": KEY, "sequence": 2 })
    );

    // Another fan asks for the taken seat: a rule of the box office refuses.
    let (status, body) = answer(&router, post(COMMANDS, None, &book("B4", "panda"))).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["outcome"], "rejected");
    assert_eq!(body["error"]["code"], "seat_taken");
    assert_eq!(body["error"]["params"], json!({ "seat": "B4" }));
    assert!(
        body["command_id"].is_string(),
        "every answer names its command"
    );
}

#[tokio::test]
async fn the_api_refuses_what_is_not_a_command_before_the_aggregate_sees_it() {
    let (_, router) = api().await;
    let invalid = [
        post("/api/concerts/Radiohead/commands", None, &announce()),
        post(COMMANDS, Some("not-a-uuid"), &announce()),
        post(COMMANDS, None, &json!({ "type": "SellEverything" })),
        post(
            COMMANDS,
            None,
            &json!({ "type": "AnnounceConcert", "artist": " ", "city": "Tbilisi", "date": "2026-11-21" }),
        ),
        post(COMMANDS, None, &book("B4", "Fox!")),
        post(
            COMMANDS,
            None,
            &json!({ "type": "CancelBooking", "seat": "B4", "fan_id": "" }),
        ),
        get("/api/concerts/Radiohead"),
        get("/api/fans/Fox!/wallet"),
    ];
    for request in invalid {
        let uri = request.uri().clone();
        let (status, body) = answer(&router, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(body["error"]["code"], "invalid_request", "{uri}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_views_answer_once_they_have_followed_the_journal() {
    let (cqrsx, router) = api().await;
    answer(&router, post(COMMANDS, None, &announce())).await;
    answer(&router, post(COMMANDS, None, &book("B4", "fox"))).await;
    let cancel = json!({ "type": "CancelBooking", "seat": "A1", "fan_id": "fox" });
    let (status, body) = answer(&router, post(COMMANDS, None, &cancel)).await;
    assert_eq!(
        (status, &body["error"]["code"]),
        (StatusCode::UNPROCESSABLE_ENTITY, &json!("seat_not_booked"))
    );

    let (status, body) = answer(&router, get("/api/fans/fox/wallet")).await;
    assert_eq!(
        (status, &body["outcome"]),
        (StatusCode::NOT_FOUND, &json!("not_found"))
    );
    let (status, _) = answer(&router, get("/api/concerts/radiohead-2026-11-21")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    cqrsx.run_tasks().await.unwrap();
    cqrsx.catch_up().await.unwrap();

    let (status, hall) = answer(&router, get("/api/concerts/radiohead-2026-11-21")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        (&hall["concert_id"], &hall["last_sequence"]),
        (&json!("radiohead-2026-11-21"), &json!(2))
    );
    assert_eq!(
        hall["view"]["seats"],
        json!({ "B4": { "fan_id": "fox", "price_cents": 8000 } })
    );
    assert_eq!(
        (&hall["view"]["sold"], &hall["view"]["revenue_cents"]),
        (&json!(1), &json!(8000))
    );

    let (status, wallet) = answer(&router, get("/api/fans/fox/wallet")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        (
            &wallet["fan_id"],
            &wallet["view"]["active"],
            &wallet["view"]["spent_cents"]
        ),
        (&json!("fox"), &json!(1), &json!(8000))
    );
}

#[tokio::test(start_paused = true)]
async fn the_concerts_are_listed_by_their_id_once_their_halls_exist() {
    let (cqrsx, router) = api().await;
    let (status, concerts) = answer(&router, get("/api/concerts")).await;
    assert_eq!((status, concerts), (StatusCode::OK, json!([])));

    let muse = json!({ "type": "AnnounceConcert", "artist": "Muse", "city": "Oslo", "date": "2027-01-16" });
    answer(&router, post(COMMANDS, None, &announce())).await;
    answer(&router, post(COMMANDS, None, &book("B4", "fox"))).await;
    answer(
        &router,
        post("/api/concerts/muse-2027-01-16/commands", None, &muse),
    )
    .await;
    cqrsx.catch_up().await.unwrap();

    let (status, concerts) = answer(&router, get("/api/concerts")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        concerts,
        json!([
            { "concert_id": "muse-2027-01-16", "artist": "Muse", "date": "2027-01-16", "capacity": 40, "sold": 0 },
            { "concert_id": "radiohead-2026-11-21", "artist": "Radiohead", "date": "2026-11-21", "capacity": 40, "sold": 1 },
        ])
    );
}
