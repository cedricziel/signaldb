//! Exception signal migration per <https://opentelemetry.io/docs/specs/semconv/exceptions/exceptions-logs/>.

use std::sync::LazyLock;

use tracing_opentelemetry::OpenTelemetrySpanExt;

enum ExceptionSignal {
    Span,
    Logs,
    Both,
}

static SIGNAL: LazyLock<ExceptionSignal> = LazyLock::new(|| {
    let opt_in = std::env::var("OTEL_SEMCONV_EXCEPTION_SIGNAL_OPT_IN");
    match opt_in.as_deref() {
        Ok("logs") => ExceptionSignal::Logs,
        Ok("logs/dup") => ExceptionSignal::Both,
        _ => ExceptionSignal::Span,
    }
});

/// Log the error and mark the current span as failed. By default the exception
/// is a span event. Set `OTEL_SEMCONV_EXCEPTION_SIGNAL_OPT_IN` to `logs` or
/// `logs/dup` to put exception attributes on the log instead or on both signals.
///
/// Call this at an error boundary — a point where an error is about to be
/// converted into a transport status (e.g. a Flight `tonic::Status`) and the
/// underlying reason would otherwise be lost. Context (which operation, which
/// tenant) belongs on the surrounding span, not here.
///
/// Safe to call when no span or telemetry is active: `Span::current()` is a
/// disabled span and the span operations become no-ops.
pub fn record_span_exception(error: &(dyn std::error::Error + 'static)) {
    let message = error.to_string();
    match *SIGNAL {
        ExceptionSignal::Span => tracing::error!("{message}"),
        ExceptionSignal::Logs | ExceptionSignal::Both => {
            // A contextual tracing event would also become a span event named
            // after the error text. The log SDK still uses the active OTel context.
            tracing::event!(name: "exception", parent: None, tracing::Level::ERROR,
                exception.message = message.as_str(), "{message}");
        }
    }
    let span = tracing::Span::current();
    if !matches!(*SIGNAL, ExceptionSignal::Logs) {
        span.add_event(
            "exception",
            vec![opentelemetry::KeyValue::new(
                opentelemetry_semantic_conventions::attribute::EXCEPTION_MESSAGE,
                message.clone(),
            )],
        );
    }
    span.set_status(opentelemetry::trace::Status::error(message));
}
