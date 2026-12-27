//! External SABnzbd instances coordinated during playback so streaming does not contend
//! with background downloads on shared Usenet providers.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use super::{Error, MASK, Secret, invalid};

const MAX_SERVERS: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(default)]
pub struct ExternalSab {
    /// Pause configured external SABnzbd instances during uncached playback.
    pub enabled: bool,
    /// Timed pause sent to SABnzbd (`set_pause`). SABnzbd auto-resumes if this process stops.
    pub pause_duration_minutes: u32,
    /// How often to extend the timed pause while playback continues.
    pub pause_refresh_minutes: u32,
    /// Seconds playback demand must hold before pausing SABnzbd.
    pub start_debounce_seconds: u32,
    /// Seconds playback demand must stay idle before resuming SABnzbd.
    pub stop_debounce_seconds: u32,
    /// When Plex servers are configured, require an active playing or paused Plex session.
    pub verify_plex_sessions: bool,
    /// Skip pausing when open reads are being served entirely from the local cache.
    pub skip_when_cached: bool,
    /// At most 16 external SABnzbd instances.
    pub servers: Vec<ExternalSabServer>,
}

impl Default for ExternalSab {
    fn default() -> Self {
        Self {
            enabled: false,
            pause_duration_minutes: 30,
            pause_refresh_minutes: 25,
            start_debounce_seconds: 2,
            stop_debounce_seconds: 20,
            verify_plex_sessions: true,
            skip_when_cached: true,
            servers: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ExternalSabServer {
    #[serde(default = "Uuid::now_v7")]
    pub id: Uuid,
    pub name: String,
    pub url: String,
    pub api_key: Secret,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default = "enabled")]
    pub pause_on_playback: bool,
}

const fn enabled() -> bool {
    true
}

impl ExternalSab {
    pub(crate) fn masked(&self) -> Self {
        let mut out = self.clone();
        for s in &mut out.servers {
            s.api_key = s.api_key.masked();
        }
        out
    }

    pub(crate) fn restore(&mut self, current: &Self) {
        for s in &mut self.servers {
            if let Some(prev) = current.servers.iter().find(|c| c.id == s.id) {
                s.api_key.restore(&prev.api_key);
            }
        }
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if !(5..=120).contains(&self.pause_duration_minutes) {
            return Err(invalid(
                "external_sab.pause_duration_minutes",
                "Pause duration must be between 5 and 120 minutes".to_owned(),
            ));
        }
        if self.pause_refresh_minutes == 0
            || self.pause_refresh_minutes >= self.pause_duration_minutes
        {
            return Err(invalid(
                "external_sab.pause_refresh_minutes",
                "Pause refresh must be at least 1 minute and shorter than the pause duration"
                    .to_owned(),
            ));
        }
        if self.start_debounce_seconds > 60 {
            return Err(invalid(
                "external_sab.start_debounce_seconds",
                "Start debounce must be between 0 and 60 seconds".to_owned(),
            ));
        }
        if self.stop_debounce_seconds > 600 {
            return Err(invalid(
                "external_sab.stop_debounce_seconds",
                "Stop debounce must be between 0 and 600 seconds".to_owned(),
            ));
        }
        if self.servers.len() > MAX_SERVERS {
            return Err(invalid(
                "external_sab.servers",
                format!("Configure at most {MAX_SERVERS} external SABnzbd servers"),
            ));
        }
        let mut ids = HashSet::new();
        for (i, s) in self.servers.iter().enumerate() {
            if !ids.insert(s.id) {
                return Err(invalid(
                    "external_sab.servers",
                    format!("Duplicate external SABnzbd server id {}", s.id),
                ));
            }
            s.validate(&ExternalSabServer::label(i))?;
        }
        Ok(())
    }
}

impl ExternalSabServer {
    pub(crate) fn label(index: usize) -> String {
        format!("External SABnzbd server {}", index + 1)
    }

    pub(crate) fn validate(&self, label: &str) -> Result<(), Error> {
        const P: &str = "external_sab.servers";
        if self.name.trim().is_empty() {
            return Err(invalid(
                P,
                format!("{label}: name must not be empty"),
            ));
        }
        let rest = self
            .url
            .trim()
            .strip_prefix("https://")
            .or_else(|| self.url.trim().strip_prefix("http://"));
        if rest.is_none_or(str::is_empty) {
            return Err(invalid(
                P,
                format!("{label}: URL must start with http:// or https://"),
            ));
        }
        if self.api_key.0.is_empty() || self.api_key.0 == MASK {
            return Err(invalid(P, format!("{label}: API key is required")));
        }
        Ok(())
    }
}
