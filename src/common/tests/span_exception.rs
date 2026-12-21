//! Exercise each exception signal mode with the production tracing bridges.
//! Run in child processes to isolate the environment and global subscriber.

use std::process::Command;

use opentelemetry::logs::AnyValue;
use opentelemetry::trace::{Status, TracerProvider as _};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_sdk::logs::{InMemoryLogExporter, SdkLoggerProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use tracing::Instrument;
use tracing_subscriber::prelude::*;

const OPT_IN: &str = "OTEL_SEMCONV_EXCEPTION_SIGNAL_OPT_IN";

#[test]
fn exception_signal_modes() {
    for mode in [None, Some("unknown"), Some("logs"), Some("logs/dup")] {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "export_exception", "--ignored"])
            .env_remove(OPT_IN);
        if let Some(value) = mode {
            command.env(OPT_IN, value);
        }
        assert!(command.status().unwrap().success(), "failed for {mode:?}");
    }
}

#[tokio::test]
#[ignore = "run by exception_signal_modes with an isolated environment"]
async fn export_exception() {
    let mode = std::env::var(OPT_IN).ok();
    let structured = matches!(mode.as_deref(), Some("logs" | "logs/dup"));
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("test");
    let log_exporter = InMemoryLogExporter::default();
    let logger_provider = SdkLoggerProvider::builder()
        .with_simple_exporter(log_exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(common::self_monitoring::otel_span_layer(tracer))
        .with(OpenTelemetryTracingBridge::new(&logger_provider));
    tracing::subscriber::set_global_default(subscriber).unwrap();

    // A tonic::Status carrying the same reason the querier would surface for a
    // metrics metadata lookup on a dataset with no metrics tables.
    let status = tonic::Status::invalid_argument("no metrics tables available for this dataset");

    async {
        common::self_monitoring::record_span_exception(&status);
    }
    .instrument(tracing::info_span!("flight_do_get"))
    .await;

    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    let span = spans
        .iter()
        .find(|s| s.name == "flight_do_get")
        .expect("flight_do_get span exported");

    if mode.as_deref() == Some("logs") {
        assert!(
            span.events.is_empty(),
            "unexpected events: {:?}",
            span.events
        );
    } else {
        let exceptions: Vec<_> = span
            .events
            .iter()
            .filter(|e| e.name == "exception")
            .collect();
        assert_eq!(exceptions.len(), 1);
        assert!(
            exceptions[0]
                .attributes
                .contains(&opentelemetry::KeyValue::new(
                    "exception.message",
                    status.to_string()
                ))
        );
        if structured {
            assert_eq!(span.events.len(), 1, "log also mirrored as a span event");
        }
    }

    // Span status is marked error so the failure is visible in the trace.
    assert!(
        matches!(span.status, Status::Error { .. }),
        "expected error span status, got {:?}",
        span.status
    );

    // The exported log record carries the reason in its body, not a null body
    // with the text only in an attribute (#1825).
    logger_provider.force_flush().unwrap();
    let logs = log_exporter.get_emitted_logs().unwrap();
    let errors: Vec<_> = logs
        .iter()
        .filter(|log| log.record.severity_text() == Some("ERROR"))
        .collect();
    assert_eq!(errors.len(), 1);
    let record = &errors[0].record;
    let message = AnyValue::from(status.to_string());
    assert_eq!(record.body(), Some(&message));
    let context = record.trace_context().expect("log correlated with span");
    assert_eq!(context.trace_id, span.span_context.trace_id());
    assert_eq!(context.span_id, span.span_context.span_id());
    let exception_message = record
        .attributes_iter()
        .find(|(key, _)| key.as_str() == "exception.message")
        .map(|(_, value)| value);
    assert_eq!(exception_message, structured.then_some(&message));
    assert_eq!(record.event_name() == Some("exception"), structured);
}
