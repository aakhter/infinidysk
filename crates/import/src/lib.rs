//! One-time importers from C# 1.x (`/config`), altmount, and Decypharr installs, each
//! isolated in its own folder so it deletes cleanly once retired.

pub mod altmount;
pub mod article_identity;
pub mod csharp;
pub mod decypharr;
pub mod fork;
pub mod model;
pub mod native;
mod pg_copy;
mod postgres_snapshot;
mod probe;
pub mod repair_holds;
pub mod sizing;
pub mod writer;

pub(crate) use crate::csharp::open;
pub use crate::csharp::{
    Config, Error, Source, Survey, apply, apply_with_progress, fill_handoff_jobs, is_legacy,
    legacy_hash, legacy_repairs, postgres, source, survey, survey_with_progress, verify_legacy,
};
pub use crate::csharp::{
    ReimportIdentity, apply_with_sizing, capture_mapped_source, capture_reimport_identity,
    restore_nzb_downloads, retry_files, stamp_download_ids,
};
pub use crate::model::{ArrInstance, ArrKind, Provider, ProviderKind};
pub use crate::writer::{Imported, Progress, Stage};

/// Which external app an import reads from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceKind {
    CSharp,
    Altmount,
    Decypharr,
}
