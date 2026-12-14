//! D90: the live suites' wall-clock knob, compiled into each test binary
//! that needs it, with a unit test of its parse beside it.

/// A wall-clock bound in this suite scales with
/// `EXOCORTEX_TIMING_MULTIPLIER` (the bench gate's `SLO_MULTIPLIER`
/// precedent), so a loaded machine can run the suite without hiding a
/// regression; a failure reports the load it ran under.
pub fn scaled(bound: std::time::Duration) -> std::time::Duration {
    bound.mul_f64(timing_multiplier())
}

pub fn timing_multiplier() -> f64 {
    timing_multiplier_from(std::env::var("EXOCORTEX_TIMING_MULTIPLIER").ok().as_deref())
}

/// Unset, unparsable, not positive or not finite means one.
pub fn timing_multiplier_from(value: Option<&str>) -> f64 {
    value
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|multiplier| *multiplier > 0.0 && f64::is_finite(*multiplier))
        .unwrap_or(1.0)
}

/// The machine's load averages, for a failure message.
pub fn load_averages() -> String {
    std::process::Command::new("uptime")
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| {
            let text = String::from_utf8_lossy(&output.stdout).to_string();
            text.split("load average")
                .nth(1)
                .map(|tail| tail.trim_start_matches(['s', ':']).trim().to_string())
        })
        .unwrap_or_else(|| "unknown".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The parse is pure, so this sets no environment variable: another
    /// test in this binary may be measuring a bound.
    #[test]
    fn the_timing_multiplier_is_one_unless_a_finite_positive_number_is_given() {
        assert_eq!(timing_multiplier_from(None), 1.0, "unset");
        assert_eq!(timing_multiplier_from(Some("2.5")), 2.5);
        for refused in ["0", "-3", "inf", "NaN", "abc", ""] {
            assert_eq!(
                timing_multiplier_from(Some(refused)),
                1.0,
                "{refused:?} must fall back to one"
            );
        }
        assert_eq!(
            std::time::Duration::from_millis(200).mul_f64(timing_multiplier_from(Some("3"))),
            std::time::Duration::from_millis(600),
            "a bound scales by the multiplier"
        );
    }
}
