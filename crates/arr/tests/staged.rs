//! Contract fixtures for Sonarr and Whisparr's staged import endpoints.
use std::sync::{Arc, Mutex};

use axum::{
    Json, Router, body,
    extract::{Request, State},
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
};
use infinidysk_arr::{Arr, Profile, staged};
use serde_json::{Value, json};

#[derive(Clone)]
struct Fixture {
    profile: Profile,
    writes: Arc<Mutex<Vec<Value>>>,
}

async fn reply(State(f): State<Fixture>, req: Request) -> Response {
    let profile = f.profile;
    let movie = profile == Profile::Whisparr;
    let path = req.uri().path();
    if req.method() == Method::POST {
        assert_eq!(path, "/api/v3/command");
        let bytes = body::to_bytes(req.into_body(), 16 * 1024)
            .await
            .expect("bounded body");
        f.writes
            .lock()
            .expect("calls")
            .push(serde_json::from_slice(&bytes).expect("command"));
        return (StatusCode::CREATED, Json(json!({"id": 11}))).into_response();
    }
    assert_eq!(req.method(), Method::GET);
    let query = req.uri().query().unwrap_or_default();
    let imported = !f.writes.lock().expect("calls").is_empty();
    Json(match path {
        "/api/v3/parse" if query.contains("wrong") =>
            if movie { json!({"movie":{"id":99}}) } else { json!({"episodes":[{"id":99}]}) },
        "/api/v3/parse" => if movie { json!({"movie":{"id":3}}) } else { json!({"episodes":[{"id":3}]}) },
        "/api/v3/command/11" => json!({"id":11,"name":"ManualImport","status":"completed"}),
        "/api/v3/movie/3" => json!({"id":3,"movieFileId":if imported {8} else {7}}),
        "/api/v3/episode/3" => json!({"id":3,"episodeFileId":if imported {8} else {7}}),
        "/api/v3/episode" => json!([{"id":3}]),
        "/api/v3/moviefile/7" | "/api/v3/episodefile/7" => json!({"id":7,"path":"/library/fixture.mkv"}),
        "/api/v3/moviefile/8" | "/api/v3/episodefile/8" => json!({"id":8,"path":"/library/replacement.strm"}),
        "/api/v3/release" => json!([
            {"title":"wrong", "protocol":"usenet","downloadAllowed":true,"temporarilyRejected":false,
             "downloadUrl":"https://fixture.test/wrong", "rejections":["Existing file meets cutoff: Fixture quality"]},
            {"title":"candidate", "protocol":"usenet","downloadAllowed":true,"temporarilyRejected":false,
             "downloadUrl":"https://fixture.test/staged", "rejections":["Existing file meets cutoff: Fixture quality"]},
        ]),
        "/api/v3/manualimport" => {
            let mut item = json!({
                "path":"/staged/candidate.strm", "quality":{"quality":{"id":1}},
                "languages":[{"id":1}], "rejections":[]
            });
            if movie {
                item["movie"] = json!({"id":3});
            } else {
                item["episodes"] = json!([{"id":3}]);
                item["series"] = json!({"id":4});
            }
            json!([item])
        }
        _ => return StatusCode::NOT_FOUND.into_response(),
    }).into_response()
}

#[tokio::test]
async fn a_cutoff_only_candidate_is_staged_for_the_exact_media() {
    for profile in [Profile::Whisparr, Profile::Sonarr] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("address");
        let writes = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new().fallback(reply).with_state(Fixture {
            profile,
            writes: Arc::clone(&writes),
        });
        let task = tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(3))
            .build()
            .expect("client");
        let arr = Arr {
            id: uuid::Uuid::new_v4(),
            name: "fixture".into(),
            profile,
            url: format!("http://{addr}"),
            api_key: "placeholder-arr-key".into(),
        };
        assert!(
            staged::target_at(&client, &arr, "/elsewhere/fixture.mkv")
                .await
                .expect("stale pointer")
                .is_none()
        );
        let target = staged::target_at(&client, &arr, "/library/fixture.mkv")
            .await
            .expect("match")
            .expect("target");
        assert_eq!(target.file, 7);
        assert_eq!(target.media, 3);
        let candidate = staged::candidate(&client, &arr, &target, "original")
            .await
            .expect("search")
            .expect("candidate");
        assert_eq!(candidate.url, "https://fixture.test/staged");
        assert!(
            staged::import_preview(&client, &arr, &target, "/staged", "/staged/wrong.strm")
                .await
                .expect("preview")
                .is_none()
        );
        assert!(writes.lock().expect("writes").is_empty());
        let file =
            staged::import_preview(&client, &arr, &target, "/staged", "/staged/candidate.strm")
                .await
                .expect("preview")
                .expect("safe plan");
        let command = staged::import(&client, &arr, file)
            .await
            .expect("manual import");
        assert_eq!(command, 11);
        assert!(
            staged::import_finished(&client, &arr, command)
                .await
                .expect("command reached terminal state")
        );
        let commands = writes.lock().expect("writes").clone();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0]["name"], "ManualImport");
        assert_eq!(commands[0]["files"][0]["path"], "/staged/candidate.strm");
        let imported = staged::current_target(&client, &arr, 3)
            .await
            .expect("read back import")
            .expect("current Arr file");
        assert_eq!(imported.file, 8);
        assert_eq!(imported.path, "/library/replacement.strm");

        task.abort();
    }
}
