//! Topic settings: what a topic overrides, and the values that result.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::str::FromStr;

use kafka_protocol::ResponseError;

use crate::catalog::{ApiError, ApiResult};

/// Settings given explicitly for a topic. The others follow the broker's defaults.
pub type Overrides = BTreeMap<String, String>;

pub const CLEANUP_POLICY: &str = "cleanup.policy";
const COMPACT: &str = "compact";
const DELETE: &str = "delete";

/// Type codes of the DescribeConfigs API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Int = 3,
    Long = 5,
    Double = 6,
    List = 7,
}

/// Every supported setting, in the order they are listed to clients.
pub const SETTINGS: [(&str, Kind); 11] = [
    (CLEANUP_POLICY, Kind::List),
    ("delete.retention.ms", Kind::Long),
    ("max.compaction.lag.ms", Kind::Long),
    ("max.message.bytes", Kind::Int),
    ("min.cleanable.dirty.ratio", Kind::Double),
    ("min.compaction.lag.ms", Kind::Long),
    ("min.insync.replicas", Kind::Int),
    ("retention.bytes", Kind::Long),
    ("retention.ms", Kind::Long),
    ("segment.bytes", Kind::Int),
    ("segment.ms", Kind::Long),
];

/// The values in effect for a topic. `Default` has Kafka's defaults.
#[derive(Debug, Clone, PartialEq)]
pub struct TopicSettings {
    /// Remove records whose key has a newer one.
    pub compact: bool,
    /// Remove segments that are too old, or too much in total.
    pub delete: bool,
    /// How long consumers have to see that a key was deleted.
    pub delete_retention_ms: i64,
    pub max_compaction_lag_ms: i64,
    pub max_message_bytes: i32,
    pub min_cleanable_dirty_ratio: f64,
    pub min_compaction_lag_ms: i64,
    pub min_insync_replicas: i32,
    /// -1 for no limit.
    pub retention_bytes: i64,
    /// -1 for no limit.
    pub retention_ms: i64,
    pub segment_bytes: i32,
    pub segment_ms: i64,
}

impl Default for TopicSettings {
    fn default() -> Self {
        const DAY_MS: i64 = 86_400_000;
        Self {
            compact: false,
            delete: true,
            delete_retention_ms: DAY_MS,
            max_compaction_lag_ms: i64::MAX,
            max_message_bytes: 1_048_588,
            min_cleanable_dirty_ratio: 0.5,
            min_compaction_lag_ms: 0,
            min_insync_replicas: 1,
            retention_bytes: -1,
            retention_ms: 7 * DAY_MS,
            segment_bytes: 1 << 30,
            segment_ms: 7 * DAY_MS,
        }
    }
}

impl TopicSettings {
    /// These settings with a topic's own on top. Unknown names are errors:
    /// accepting one without acting on it would mislead whoever set it.
    pub fn with(&self, overrides: &Overrides) -> ApiResult<Self> {
        let mut new = self.clone();
        for (name, value) in overrides {
            new.set(name, value)?;
        }
        if new.min_compaction_lag_ms > new.max_compaction_lag_ms {
            return invalid("min.compaction.lag.ms must not be greater than max.compaction.lag.ms");
        }
        Ok(new)
    }

    fn set(&mut self, name: &str, value: &str) -> ApiResult<()> {
        match name {
            CLEANUP_POLICY => {
                let policies = list(value);
                if policies.is_empty() || policies.iter().any(|p| ![COMPACT, DELETE].contains(p)) {
                    return invalid(format!(
                        "Invalid value {value:?} for {name}: use compact, delete or both"
                    ));
                }
                self.compact = policies.contains(&COMPACT);
                self.delete = policies.contains(&DELETE);
            }
            "delete.retention.ms" => self.delete_retention_ms = number(name, value, 0)?,
            "max.compaction.lag.ms" => self.max_compaction_lag_ms = number(name, value, 1)?,
            "max.message.bytes" => self.max_message_bytes = number(name, value, 0)?,
            "min.cleanable.dirty.ratio" => {
                self.min_cleanable_dirty_ratio = number(name, value, 0.0)?;
                if self.min_cleanable_dirty_ratio > 1.0 {
                    return invalid(format!("Invalid value {value:?} for {name}: must be at most 1"));
                }
            }
            "min.compaction.lag.ms" => self.min_compaction_lag_ms = number(name, value, 0)?,
            "min.insync.replicas" => self.min_insync_replicas = number(name, value, 1)?,
            "retention.bytes" => self.retention_bytes = number(name, value, -1)?,
            "retention.ms" => self.retention_ms = number(name, value, -1)?,
            "segment.bytes" => self.segment_bytes = number(name, value, 1 << 20)?,
            "segment.ms" => self.segment_ms = number(name, value, 1)?,
            _ => return invalid(format!("{name} is not supported by rusty-kafka")),
        }
        Ok(())
    }

    /// The value of one of `SETTINGS`, as text.
    pub fn get(&self, name: &str) -> String {
        match name {
            CLEANUP_POLICY => {
                let policies = [(self.compact, COMPACT), (self.delete, DELETE)];
                policies.iter().filter(|p| p.0).map(|p| p.1).collect::<Vec<_>>().join(",")
            }
            "delete.retention.ms" => self.delete_retention_ms.to_string(),
            "max.compaction.lag.ms" => self.max_compaction_lag_ms.to_string(),
            "max.message.bytes" => self.max_message_bytes.to_string(),
            // Debug keeps the ".0" of whole numbers, as Java does.
            "min.cleanable.dirty.ratio" => format!("{:?}", self.min_cleanable_dirty_ratio),
            "min.compaction.lag.ms" => self.min_compaction_lag_ms.to_string(),
            "min.insync.replicas" => self.min_insync_replicas.to_string(),
            "retention.bytes" => self.retention_bytes.to_string(),
            "retention.ms" => self.retention_ms.to_string(),
            "segment.bytes" => self.segment_bytes.to_string(),
            "segment.ms" => self.segment_ms.to_string(),
            _ => unreachable!("{name} is not in SETTINGS"),
        }
    }

    /// Age at which a segment is finished even if it is small. Only finished
    /// segments are compacted, so a limit on that delay applies here as well.
    pub fn roll_ms(&self) -> i64 {
        if self.compact { self.segment_ms.min(self.max_compaction_lag_ms) } else { self.segment_ms }
    }
}

/// The items of a comma-separated value.
pub fn list(value: &str) -> Vec<&str> {
    value.split(',').map(str::trim).filter(|v| !v.is_empty()).collect()
}

fn number<T: FromStr + PartialOrd + Display>(name: &str, value: &str, min: T) -> ApiResult<T> {
    match value.trim().parse() {
        // A NaN compares false, so it is refused too.
        Ok(v) if v >= min => Ok(v),
        _ => invalid(format!("Invalid value {value:?} for {name}: must be a number of at least {min}")),
    }
}

fn invalid<T>(message: impl Into<String>) -> ApiResult<T> {
    Err(ApiError(ResponseError::InvalidConfig, message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(pairs: &[(&str, &str)]) -> ApiResult<TopicSettings> {
        TopicSettings::default().with(&pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect())
    }

    #[test]
    fn every_setting_can_be_written_and_read_back() {
        for (name, kind) in SETTINGS {
            let value = match kind {
                Kind::List => "compact,delete",
                Kind::Double => "0.25",
                _ => "2000000",
            };
            assert_eq!(with(&[(name, value)]).unwrap().get(name), value);
        }
    }

    #[test]
    fn bad_values_are_refused() {
        for (name, value) in [
            ("retention.ms", "-2"),
            ("retention.ms", "soon"),
            ("min.insync.replicas", "0"),
            ("segment.bytes", "1000"),
            ("max.message.bytes", "3000000000"),
            ("min.cleanable.dirty.ratio", "1.5"),
            ("min.cleanable.dirty.ratio", "NaN"),
            (CLEANUP_POLICY, "compact,shred"),
            (CLEANUP_POLICY, ""),
            ("flush.ms", "1"),
        ] {
            assert_eq!(with(&[(name, value)]).unwrap_err().0, ResponseError::InvalidConfig, "{name}={value}");
        }
        assert!(with(&[("min.compaction.lag.ms", "10"), ("max.compaction.lag.ms", "5")]).is_err());
    }
}
