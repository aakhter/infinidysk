//! Health monitoring.

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Health monitoring choices; everything else is fixed by `infinidysk-lab:docs/health-policy.md`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(default)]
#[allow(clippy::struct_excessive_bools, reason = "independent user toggles")]
pub struct Health {
    /// Run routine checks. Rechecks, playback reports and repairs run regardless.
    pub enabled: bool,
    /// Share of segments each health check probes, 5 to 100; at least 5 segments.
    pub check_percent: u8,
    /// V1 size-based depth, or an explicit custom percentage.
    pub sample_depth: HealthSampleDepth,
    /// Share of segments an import probes, 5 to 100; at least 5 segments.
    pub import_check_percent: u8,
    /// Import depth; absent retains the existing size-based health policy.
    pub import_sample_depth: Option<HealthSampleDepth>,
    /// Ask the Arr that imported a broken file for a replacement.
    pub auto_repair: bool,
    /// Keep serving files with a few small gaps instead of replacing them.
    pub degraded_tolerance: bool,
    /// What happens to a broken file not imported by an Arr.
    pub unowned_action: UnownedAction,
    /// Rebuild missing articles from the release's PAR2 data. Applies after a restart.
    pub par2_repair: bool,
    /// Analyze each good media file once with ffprobe, when it is installed.
    pub media_probe: bool,
    /// Bounded background PAR2 reconstruction before release replacement.
    pub par2: crate::repair::fork_worker::Settings,
}

impl Default for Health {
    fn default() -> Self {
        Self {
            enabled: true,
            check_percent: infinidysk_core::media::SAMPLE_PERCENT,
            sample_depth: HealthSampleDepth::Standard,
            import_sample_depth: None,
            import_check_percent: infinidysk_core::media::SAMPLE_PERCENT,
            auto_repair: true,
            degraded_tolerance: true,
            unowned_action: UnownedAction::Delete,
            par2_repair: false,
            media_probe: false,
            par2: crate::repair::fork_worker::Settings::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum UnownedAction {
    #[default]
    Delete,
    ActionNeeded,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum HealthSampleDepth {
    Quick,
    #[default]
    Standard,
    Enhanced,
    Deep,
    Complete,
    Percent,
}
impl HealthSampleDepth {
    pub const fn policy(self) -> infinidysk_core::media::SampleDepth {
        use infinidysk_core::media::SampleDepth as D;
        match self {
            Self::Quick => D::Quick,
            Self::Standard => D::Standard,
            Self::Enhanced => D::Enhanced,
            Self::Deep => D::Deep,
            Self::Complete => D::Complete,
            Self::Percent => D::Percent,
        }
    }
}
impl Health {
    pub const fn effective_percent(&self) -> u8 {
        match self.sample_depth {
            HealthSampleDepth::Complete => 100,
            HealthSampleDepth::Percent => self.check_percent,
            // The percentage also marks imports proven complete. A retained custom
            // 100 must not grant that proof after switching to a partial depth.
            _ => infinidysk_core::media::SAMPLE_PERCENT,
        }
    }
}
