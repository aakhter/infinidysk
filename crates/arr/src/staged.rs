//! Read-only planning and the single manual-import dispatch for a staged replacement.
use std::path::Path;

use reqwest::{Method, RequestBuilder};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{Arr, Error, Profile, Session, accepted};

const MAX_RESPONSE: usize = 8 * 1024 * 1024;

async fn bounded(request: RequestBuilder) -> Result<Value, Error> {
    let mut response = accepted(request).await?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > MAX_RESPONSE - body.len() {
            return Err(Error::Unexpected(
                "staged replacement response is too large",
            ));
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body)
        .map_err(|_| Error::Unexpected("invalid staged replacement response"))
}

pub const fn supports(profile: Profile) -> bool {
    matches!(profile, Profile::Sonarr | Profile::Whisparr)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    pub file: i64,
    pub media: i64,
    pub path: String,
}

fn positive(value: &Value) -> Option<i64> {
    value.as_i64().filter(|id| *id > 0)
}

fn media_key(profile: Profile) -> &'static str {
    if profile == Profile::Sonarr {
        "episodeId"
    } else {
        "movieId"
    }
}

async fn parse(s: &Session<'_>, title: &str) -> Result<Value, Error> {
    if title.len() > 1024 || title.chars().any(char::is_control) {
        return Err(Error::Unexpected("invalid release name for Arr lookup"));
    }
    match bounded(s.call(Method::GET, "parse").query(&[("title", title)])).await {
        Err(Error::Rejected {
            status: reqwest::StatusCode::NOT_FOUND,
            ..
        }) => Ok(Value::Null),
        other => other,
    }
}

fn parsed_media(profile: Profile, parsed: &Value) -> Option<i64> {
    if profile == Profile::Sonarr {
        let episodes = parsed["episodes"].as_array()?;
        if episodes.len() != 1 {
            return None;
        }
        positive(&episodes[0]["id"])
    } else {
        positive(&parsed["movie"]["id"])
    }
}

async fn current(s: &Session<'_>, media: i64) -> Result<Option<Target>, Error> {
    let movie = s.arr.profile == Profile::Whisparr;
    let entity = if movie { "movie" } else { "episode" };
    let response = bounded(s.call(Method::GET, &format!("{entity}/{media}"))).await?;
    if positive(&response["id"]) != Some(media) {
        return Err(Error::Unexpected("Arr returned a different media id"));
    }
    let key = if movie {
        "movieFileId"
    } else {
        "episodeFileId"
    };
    let Some(file) = positive(&response[key]).or_else(|| positive(&response["movieFile"]["id"]))
    else {
        return Ok(None);
    };
    if !movie {
        let episodes = bounded(
            s.call(Method::GET, "episode")
                .query(&[("episodeFileId", file)]),
        )
        .await?;
        if !episodes.as_array().is_some_and(|episodes| {
            episodes.len() == 1 && positive(&episodes[0]["id"]) == Some(media)
        }) {
            return Err(Error::Unexpected(
                "staged replacement requires a single episode per file",
            ));
        }
    }
    let record = bounded(s.call(Method::GET, &format!("{entity}file/{file}"))).await?;
    if positive(&record["id"]) != Some(file) {
        return Err(Error::Unexpected("Arr returned a different file id"));
    }
    let path = record["path"]
        .as_str()
        .filter(|p| Path::new(p).is_absolute())
        .ok_or(Error::Unexpected("Arr file lacks an absolute library path"))?;
    Ok(Some(Target {
        file,
        media,
        path: path.to_owned(),
    }))
}

pub async fn current_target(
    http: &reqwest::Client,
    arr: &Arr,
    media: i64,
) -> Result<Option<Target>, Error> {
    current(&Session::open(http, arr).await?, media).await
}

/// A basename only discovers a candidate. The complete current Arr path must match.
pub async fn target_at(
    http: &reqwest::Client,
    arr: &Arr,
    path: &str,
) -> Result<Option<Target>, Error> {
    let Some(name) = Path::new(path).file_name().and_then(|n| n.to_str()) else {
        return Ok(None);
    };
    let s = Session::open(http, arr).await?;
    let parsed = parse(&s, name).await?;
    let Some(media) = parsed_media(arr.profile, &parsed) else {
        return Ok(None);
    };
    Ok(current(&s, media)
        .await?
        .filter(|target| target.path == path))
}

fn eligible(release: &Value) -> bool {
    release["protocol"].as_str() == Some("usenet")
        && release["downloadAllowed"].as_bool() == Some(true)
        && release["temporarilyRejected"].as_bool() == Some(false)
        && match release["rejections"].as_array() {
            Some(rejections) if rejections.is_empty() => {
                release["approved"].as_bool() == Some(true)
            }
            Some(rejections) => rejections.iter().all(|r| {
                r.as_str()
                    .and_then(|s| s.split_once(':'))
                    .is_some_and(|(rule, detail)| {
                        !detail.trim().is_empty()
                            && (rule.eq_ignore_ascii_case("existing file meets cutoff")
                                || rule.eq_ignore_ascii_case(
                                    "existing file on disk meets quality cutoff",
                                ))
                    })
            }),
            None => false,
        }
}

pub struct Candidate {
    pub title: String,
    pub url: String,
}

pub async fn candidate(
    http: &reqwest::Client,
    arr: &Arr,
    target: &Target,
    old_release: &str,
) -> Result<Option<Candidate>, Error> {
    let s = Session::open(http, arr).await?;
    let response = bounded(
        s.call(Method::GET, "release")
            .query(&[(media_key(arr.profile), target.media)]),
    )
    .await?;
    let releases = response
        .as_array()
        .ok_or(Error::Unexpected("Arr did not return a release list"))?;
    for release in releases.iter().filter(|row| eligible(row)).take(50) {
        let (Some(title), Some(url)) = (release["title"].as_str(), release["downloadUrl"].as_str())
        else {
            continue;
        };
        if title.eq_ignore_ascii_case(old_release) || release["fullSeason"].as_bool() == Some(true)
        {
            continue;
        }
        let parsed = parse(&s, title).await?;
        if parsed_media(arr.profile, &parsed) == Some(target.media) {
            return Ok(Some(Candidate {
                title: title.to_owned(),
                url: url.to_owned(),
            }));
        }
    }
    Ok(None)
}

fn import_file(profile: Profile, item: &Value, path: &str, media: i64) -> Option<Value> {
    if item["path"].as_str() != Some(path)
        || parsed_media(profile, item) != Some(media)
        || !item["quality"].is_object()
        || !item["languages"].is_array()
    {
        return None;
    }
    let reasons = item["rejections"].as_array()?;
    if !reasons.is_empty() {
        return None;
    }
    let mut file = json!({
        "path": path, "quality": item["quality"], "languages": item["languages"],
        "releaseGroup": item["releaseGroup"], "indexerFlags": item["indexerFlags"].as_i64().unwrap_or(0),
    });
    if profile == Profile::Sonarr {
        file["seriesId"] = json!(positive(&item["series"]["id"])?);
        file["episodeIds"] = json!([media]);
    } else {
        file["movieId"] = json!(media);
    }
    Some(file)
}

pub async fn import_preview(
    http: &reqwest::Client,
    arr: &Arr,
    target: &Target,
    folder: &str,
    path: &str,
) -> Result<Option<Value>, Error> {
    let s = Session::open(http, arr).await?;
    let response = bounded(
        s.call(Method::GET, "manualimport")
            .query(&[("folder", folder), ("filterExistingFiles", "false")]),
    )
    .await?;
    let items = response
        .as_array()
        .ok_or(Error::Unexpected("Arr did not return an import preview"))?;
    let mut matches = items
        .iter()
        .filter_map(|item| import_file(arr.profile, item, path, target.media));
    let first = matches.next();
    Ok(first.filter(|_| matches.next().is_none()))
}

pub async fn import(http: &reqwest::Client, arr: &Arr, file: Value) -> Result<i64, Error> {
    let s = Session::open(http, arr).await?;
    let reply = bounded(
        s.call(Method::POST, "command")
            .json(&json!({"name":"ManualImport","importMode":"copy","files":[file]})),
    )
    .await?;
    positive(&reply["id"]).ok_or(Error::Uncertain("Arr returned no manual import command id"))
}

pub async fn import_finished(
    http: &reqwest::Client,
    arr: &Arr,
    command: i64,
) -> Result<bool, Error> {
    let s = Session::open(http, arr).await?;
    let reply = bounded(s.call(Method::GET, &format!("command/{command}"))).await?;
    if positive(&reply["id"]) != Some(command) || reply["name"].as_str() != Some("ManualImport") {
        return Err(Error::Unexpected(
            "Arr returned a different manual import command id",
        ));
    }
    Ok(matches!(
        reply["status"].as_str(),
        Some("completed" | "failed" | "aborted" | "cancelled")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_existing_file_cutoff_can_be_waived() {
        let mut release = json!({
            "protocol": "usenet", "downloadAllowed": true, "temporarilyRejected": false,
            "approved": false, "rejections": ["Existing file meets cutoff: Fixture quality"]
        });
        assert!(eligible(&release));
        release["rejections"] = json!([
            "Existing file meets cutoff: Fixture quality",
            "Quality is not wanted in profile"
        ]);
        assert!(!eligible(&release));
        release["rejections"] = json!(["Existing file meets cutoff: Fixture quality"]);
        release["protocol"] = json!("torrent");
        assert!(!eligible(&release));
    }

    #[test]
    fn manual_import_requires_exact_file_and_media_without_rejections() {
        let item = json!({
            "path": "/stage/fixture.mkv", "episodes": [{"id": 7}], "series":{"id":2},
            "rejections": [], "quality": {}, "languages": []
        });
        assert!(import_file(Profile::Sonarr, &item, "/stage/fixture.mkv", 7).is_some());
        assert!(import_file(Profile::Sonarr, &item, "/stage/alternate.mkv", 7).is_none());
        assert!(import_file(Profile::Sonarr, &item, "/stage/fixture.mkv", 8).is_none());
    }
}
