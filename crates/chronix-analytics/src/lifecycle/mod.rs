//! # Chronix Model Lifecycle Management
//!
//! Provides model registry, versioning, champion/challenger tags,
//! drift detection, and accuracy tracking for forecast and anomaly models.
//!
//! ## Components
//!
//! - [`ModelRegistry`] — versioned storage with champion/challenger tagging
//! - [`DriftDetector`] — distribution drift detection (PSI, KS, ADWIN)
//! - [`Adwin`] — streaming ADWIN change detection (Bifet & Gavaldà 2007)
//! - [`AccuracyTracker`] — sliding-window accuracy metrics and staleness

#![warn(missing_docs)]
#![deny(unsafe_code)]

pub mod accuracy;
pub mod adwin;
pub mod drift;
pub mod error;
pub mod registry;

pub use accuracy::{AccuracyTracker, AccuracyTrackerConfig};
pub use adwin::Adwin;
pub use drift::{DriftAction, DriftCallback, DriftDetector, DriftMonitor, ModelDriftReport};
pub use error::{LifecycleError, Result};
pub use registry::{ModelRegistry, ModelTag, ModelVersion, VersionAccuracy};
