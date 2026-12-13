use super::*;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Keeps the last value set on each gauge the metrics facade hands it.
#[derive(Clone, Default)]
struct GaugeRecorder {
    values: Arc<Mutex<HashMap<String, f64>>>,
}

struct CapturedGauge(GaugeRecorder, String);

impl metrics::GaugeFn for CapturedGauge {
    fn increment(&self, value: f64) {
        *self
            .0
            .values
            .lock()
            .unwrap()
            .entry(self.1.clone())
            .or_default() += value;
    }
    fn decrement(&self, value: f64) {
        *self
            .0
            .values
            .lock()
            .unwrap()
            .entry(self.1.clone())
            .or_default() -= value;
    }
    fn set(&self, value: f64) {
        self.0.values.lock().unwrap().insert(self.1.clone(), value);
    }
}

impl metrics::Recorder for GaugeRecorder {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn register_counter(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        metrics::Counter::noop()
    }
    fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::from_arc(Arc::new(CapturedGauge(
            self.clone(),
            key.name().to_string(),
        )))
    }
    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

impl GaugeRecorder {
    fn value(&self, name: &str) -> f64 {
        self.values
            .lock()
            .unwrap()
            .get(name)
            .copied()
            .unwrap_or(-1.0)
    }
}

/// D86: the two outbox gauges carry the backlog's pending and parked
/// counts, and fall with it.
#[test]
fn outbox_gauges_carry_the_pending_and_parked_counts() {
    let recorder = GaugeRecorder::default();
    let _recorder = metrics::set_default_local_recorder(&recorder);

    record_ingest_effect_backlog(&exocortex_storage::IngestEffectBacklog {
        pending: 709,
        parked: 3,
    });
    assert_eq!(recorder.value("exocortex_ingest_effects_pending"), 709.0);
    assert_eq!(recorder.value("exocortex_ingest_effects_parked"), 3.0);

    record_ingest_effect_backlog(&exocortex_storage::IngestEffectBacklog {
        pending: 575,
        parked: 0,
    });
    assert_eq!(recorder.value("exocortex_ingest_effects_pending"), 575.0);
    assert_eq!(recorder.value("exocortex_ingest_effects_parked"), 0.0);
}
