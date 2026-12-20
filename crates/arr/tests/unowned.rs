//! Replacing media named by the title of a damaged file no import history lists.
#![allow(clippy::unwrap_used)] // Test helpers outside `#[test]` fns; panics are the assertions.

use std::sync::{Arc, Mutex};

use axum::Json;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use infinidysk_arr::{Arr, Profile, UnownedStep, unowned_media};
use serde_json::json;
use tokio::net::TcpListener;

const RELEASE: &str = "Old.Release.S01.1080p";

#[derive(Clone)]
struct Fake {
    kind: Kind,
    log: Arc<Mutex<Vec<String>>>,
}

#[derive(Clone, Copy)]
enum Kind {
    Missing,
    Held,
    Grabbed,
    FailedGrab,
    Underway,
    MovieMissing,
    MovieHeld,
    Unrecognized,
}

async fn arr(State(fake): State<Fake>, req: Request) -> Response {
    let call = format!("{} {}", req.method(), req.uri());
    fake.log.lock().unwrap().push(call);
    let path = req.uri().path();
    let query = req.uri().query().unwrap_or_default();
    if path == "/api" {
        return StatusCode::NOT_FOUND.into_response();
    }
    if path == "/api/v3/parse" {
        return match fake.kind {
            Kind::MovieMissing | Kind::MovieHeld => {
                Json(json!({ "movie": { "id": 3 } })).into_response()
            }
            Kind::Unrecognized => Json(json!({ "title": RELEASE })).into_response(),
            _ => {
                let held = matches!(fake.kind, Kind::Held);
                Json(json!({
                    "series": { "id": 9 },
                    "episodes": [
                        { "id": 101, "seasonNumber": 1, "hasFile": held, "episodeFileId": if held { 7 } else { 6 } },
                        { "id": 102, "seasonNumber": 1, "hasFile": held, "episodeFileId": if held { 8 } else { 0 } },
                    ],
                }))
                .into_response()
            }
        };
    }
    if path == "/api/v3/movie/3" {
        return match fake.kind {
            Kind::MovieHeld => Json(json!({
                "id": 3,
                "movieFile": { "id": 7, "path": "/movies/M/m.mkv" },
            }))
            .into_response(),
            _ => Json(json!({ "id": 3 })).into_response(),
        };
    }
    if path == "/api/v3/command" && req.method() == axum::http::Method::GET {
        if matches!(fake.kind, Kind::Underway) {
            return Json(json!([{
                "id": 1,
                "name": "EpisodeSearch",
                "status": "queued",
                "body": { "episodeIds": [102] },
            }]))
            .into_response();
        }
        return Json(json!([])).into_response();
    }
    if path == "/api/v3/queue/details" {
        return Json(json!([])).into_response();
    }
    if path == "/api/v3/history" && query.contains("eventType=4") {
        let records = if matches!(fake.kind, Kind::FailedGrab) {
            vec![json!({ "id": 56, "downloadId": "old", "data": {} })]
        } else {
            Vec::new()
        };
        return Json(json!({ "records": records })).into_response();
    }
    if path == "/api/v3/history" {
        let records = match fake.kind {
            Kind::Grabbed | Kind::FailedGrab => vec![json!({
                "id": 55,
                "downloadId": "old",
                "sourceTitle": RELEASE,
                "data": {},
            })],
            _ => Vec::new(),
        };
        return Json(json!({ "records": records })).into_response();
    }
    if path == "/api/v3/history/failed/55" {
        return Json(json!({})).into_response();
    }
    if path == "/api/v3/command" {
        return Json(json!({})).into_response();
    }
    Json(json!({})).into_response()
}

async fn lookup(kind: Kind, profile: Profile) -> (Option<UnownedStep>, Vec<String>) {
    let log = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new().fallback(arr).with_state(Fake {
        kind,
        log: Arc::clone(&log),
    });
    tokio::spawn(async move { axum::serve(listener, app).await });
    let arr = Arr {
        id: uuid::Uuid::nil(),
        name: "arr".to_owned(),
        profile,
        url,
        api_key: "k".to_owned(),
    };
    let http = reqwest::Client::new();
    let media = unowned_media(&http, &arr, RELEASE).await.unwrap();
    let step = media.as_ref().map(infinidysk_arr::UnownedMedia::step);
    if let Some(media) = media {
        media.ask(&http, &arr).await.unwrap();
    }
    let calls = log.lock().unwrap().clone();
    (step, calls)
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_episodes_are_searched_without_the_held_ones() {
    let (step, calls) = lookup(Kind::Missing, Profile::Sonarr).await;
    assert_eq!(step, Some(UnownedStep::Search));
    assert!(
        calls
            .iter()
            .any(|c| c.starts_with("GET /api/v3/parse?title="))
    );
    assert!(calls.iter().any(|c| c == "POST /api/v3/command"));
    assert!(!calls.iter().any(|c| c.contains("history/failed")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_matching_grab_is_failed() {
    let (step, calls) = lookup(Kind::Grabbed, Profile::Sonarr).await;
    assert_eq!(step, Some(UnownedStep::Fail(55)));
    assert!(calls.iter().any(|c| c == "POST /api/v3/history/failed/55"));
    assert!(!calls.iter().any(|c| c == "POST /api/v3/command"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_grab_already_failed_gets_a_search_not_another_failure() {
    let (step, calls) = lookup(Kind::FailedGrab, Profile::Sonarr).await;
    assert_eq!(step, Some(UnownedStep::Search));
    assert!(calls.iter().any(|c| c == "POST /api/v3/command"));
    assert!(!calls.iter().any(|c| c.contains("history/failed")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_held_media_asks_for_nothing() {
    let (step, calls) = lookup(Kind::Held, Profile::Sonarr).await;
    assert_eq!(step, Some(UnownedStep::Held));
    assert!(!calls.iter().any(|c| c.starts_with("POST ")));
    assert!(!calls.iter().any(|c| c.contains("history")));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_underway_search_leaves_the_media_alone() {
    let (step, calls) = lookup(Kind::Underway, Profile::Sonarr).await;
    assert_eq!(step, Some(UnownedStep::Underway));
    assert!(!calls.iter().any(|c| c.starts_with("POST ")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_movie_is_searched() {
    let (step, calls) = lookup(Kind::MovieMissing, Profile::Radarr).await;
    assert_eq!(step, Some(UnownedStep::Search));
    assert!(calls.iter().any(|c| c == "POST /api/v3/command"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_held_movie_asks_for_nothing() {
    let (step, calls) = lookup(Kind::MovieHeld, Profile::Radarr).await;
    assert_eq!(step, Some(UnownedStep::Held));
    assert!(!calls.iter().any(|c| c.starts_with("POST ")));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unrecognized_title_is_not_claimed() {
    let (step, calls) = lookup(Kind::Unrecognized, Profile::Sonarr).await;
    assert_eq!(step, None);
    assert_eq!(
        calls,
        ["GET /api", "GET /api/v3/parse?title=Old.Release.S01.1080p"]
    );
}
