//! TraceQL → IR.
//!
//! The supported subset is a single spanset of `&&`-conjoined matchers
//! (`=`, `!=`, `=~`, `!~`), which is exactly a `where` stage of conjoined
//! comparison leaves — so this lowering is a rename of vocabulary, not a
//! translation of structure.
//!
//! The one judgement it makes is **field naming**: TraceQL's spelling
//! (`name`, `status`, `span.<k>`) becomes the logical names the IR declares
//! for the `traces` source. TraceQL's scoping survives intact, because the
//! IR's container qualifiers mean the same thing TraceQL's scopes do —
//! `span.http.method` addresses the span container in both, and a bare name
//! coalesces in both.

use query_ir::{ComparisonOp, Document, Leaf, Predicate, ResultEnvelope, Stage};

use crate::LowerError;

/// The IR version this lowering targets. Bumped only when the emitted shape
/// needs a stage or envelope introduced by a later version.
const IR_VERSION: i64 = 1;

/// Lower a TraceQL query into an IR document over the `traces` source.
///
/// `from`/`to` are IR range literals — RFC-3339, a relative anchor such as
/// `now-1h`, or integer nanoseconds. They are passed through unresolved; the
/// router resolves relative anchors to one absolute window at the ticket
/// boundary, and duplicating that here would let the two disagree.
pub fn traceql_to_ir(query: &str, from: &str, to: &str) -> Result<Document, LowerError> {
    let conditions = traceql::parse(query)?;

    let pipeline = match conditions.len() {
        // `{}` selects everything. No predicate at all, rather than one that
        // is vacuously true: an empty `and` would be a claim about the rows.
        0 => Vec::new(),
        1 => vec![Stage::Where(traceql_condition_to_predicate(
            &conditions[0],
        )?)],
        _ => {
            let parts = conditions
                .iter()
                .map(traceql_condition_to_predicate)
                .collect::<Result<Vec<_>, _>>()?;
            vec![Stage::Where(Predicate::And(parts))]
        }
    };

    Ok(Document {
        ir_version: IR_VERSION,
        from: "traces".to_string(),
        range: Some(crate::ir_range(from, to)),
        result: ResultEnvelope::Rows,
        // No curated projection: the server's bounded default for `traces` is
        // what a Tempo-shaped caller wants, and naming columns here would
        // freeze a projection this crate has no basis to choose.
        fields: None,
        pipeline,
        focus: None,
        depth: None,
        trace_id: None,
        baseline: None,
        step: None,
        constant: None,
        page: None,
        tail: None,
    })
}

/// Lower one spanset followed by a metrics function. A missing step reduces
/// the entire window to one value. Duration quantiles are reported in seconds.
pub fn traceql_metrics_to_ir(
    query: &str,
    start_ns: i64,
    end_ns: i64,
    step_ns: Option<i64>,
) -> Result<Document, LowerError> {
    use LowerError::InvalidTraceqlMetrics as Invalid;
    use query_ir::{Agg, AggFn, Aggregate};

    let width = end_ns
        .checked_sub(start_ns)
        .filter(|n| *n > 0)
        .ok_or_else(|| Invalid("expected start < end".into()))?;
    if step_ns.is_some_and(|step| step <= 0) {
        return Err(Invalid("step must be positive".into()));
    }
    // Split at the final pipe so regex alternation inside a matcher survives.
    let (selector, call) = query
        .rsplit_once('|')
        .ok_or_else(|| Invalid("expected a spanset followed by | and a metrics function".into()))?;
    let (name, args) = call
        .trim()
        .strip_suffix(')')
        .and_then(|s| s.split_once('('))
        .ok_or_else(|| Invalid("expected a metrics function call".into()))?;
    let mut doc = traceql_to_ir(selector.trim(), &start_ns.to_string(), &end_ns.to_string())?;
    let mut agg = Agg {
        func: AggFn::Count,
        of: None,
        arg: None,
        divisor: None,
        as_name: "value".into(),
        scope: None,
        across: None,
        window: None,
    };
    match name.trim() {
        "count_over_time" if args.trim().is_empty() => {}
        "rate" if args.trim().is_empty() => {
            agg.divisor = Some(step_ns.unwrap_or(width) as f64 / 1e9);
        }
        "quantile_over_time" => {
            let q = args
                .split_once(',')
                .filter(|(field, _)| field.trim() == "duration")
                .and_then(|(_, q)| q.trim().parse::<f64>().ok())
                .filter(|q| (0.0..=1.0).contains(q))
                .ok_or_else(|| {
                    Invalid("expected quantile_over_time(duration, q) with q in [0, 1]".into())
                })?;
            agg.func = AggFn::Quantile;
            agg.of = Some("duration".into());
            agg.arg = Some(q);
            agg.divisor = Some(1e9);
        }
        "count_over_time" | "rate" => {
            return Err(Invalid(format!("{} takes no arguments", name.trim())));
        }
        other => return Err(Invalid(format!("unsupported metrics function '{other}'"))),
    }
    doc.ir_version = 5;
    doc.result = if step_ns.is_some() {
        ResultEnvelope::Series
    } else {
        ResultEnvelope::Table
    };
    doc.pipeline.push(Stage::Aggregate(Aggregate {
        by: vec![],
        aggs: vec![agg],
        step: step_ns.map(|n| format!("{n}ns")),
    }));
    Ok(doc)
}

/// Lower one TraceQL condition to an IR equality leaf.
///
/// Public so callers with a [`traceql::Condition`] but no TraceQL text of
/// their own — Tempo's `tags` HTTP parameter, lowered by the querier's
/// `tags_to_ir` shim (design D4 of `ir-single-lowering`) — can reuse this
/// exact field-naming and status/kind normalization instead of rendering a
/// condition back into TraceQL text and re-parsing it. A round trip through
/// text is unsound: TraceQL's own string-literal grammar has no escape
/// syntax (see `traceql::parser::parse_value`), so a value containing a
/// backslash, an embedded quote, or (via an unescaped key) `&&` either
/// silently changes value or corrupts the parsed structure. Lowering the
/// already-parsed `Condition` directly has no such step.
///
/// `status`/`kind` get their value normalized rather than passed through
/// [`literal`] — see [`normalize_status`]/[`normalize_kind`].
pub fn traceql_condition_to_predicate(
    condition: &traceql::Condition,
) -> Result<Predicate, LowerError> {
    use traceql::MatchOp;

    let field = field_name(&condition.selector)?;
    // `!~` is a negated `=~`. A span without the attribute matches neither,
    // as with `!=`: the IR's three-valued `not` keeps a missing value unknown.
    let (op, negate) = match condition.op {
        MatchOp::Eq => (ComparisonOp::Eq, false),
        MatchOp::Ne => (ComparisonOp::Ne, false),
        MatchOp::Regex => (ComparisonOp::Regex, false),
        MatchOp::NotRegex => (ComparisonOp::Regex, true),
        other => {
            return Err(LowerError::Inexpressible(format!(
                "TraceQL operator '{}'",
                other.as_str()
            )));
        }
    };
    let value = match (&condition.selector, op) {
        // A regex over the stored spelling would have to know it ("Error",
        // not "error"); an equality does not, because it is normalized.
        (traceql::Selector::Status | traceql::Selector::Kind, ComparisonOp::Regex) => {
            return Err(LowerError::Inexpressible(format!(
                "TraceQL operator '{}' on '{field}'; use '=' or '!='",
                condition.op.as_str()
            )));
        }
        (traceql::Selector::Status, _) => {
            serde_json::Value::String(normalize_status(&condition.value)?.to_string())
        }
        (traceql::Selector::Kind, _) => {
            serde_json::Value::String(normalize_kind(&condition.value)?.to_string())
        }
        (_, ComparisonOp::Regex) => serde_json::Value::String(anchored(&condition.value)?),
        _ => literal(&condition.value)?,
    };
    let leaf = Predicate::Leaf(Leaf {
        field,
        op,
        value: Some(value),
    });
    Ok(if negate {
        Predicate::Not(Box::new(leaf))
    } else {
        leaf
    })
}

/// A TraceQL regex as an IR `regex` operand. TraceQL regexes match the whole
/// value; the IR's match anywhere in it, so the pattern is anchored here.
fn anchored(value: &traceql::FilterValue) -> Result<String, LowerError> {
    match value {
        traceql::FilterValue::String(pattern) => Ok(format!("^(?:{pattern})$")),
        other => Err(LowerError::Inexpressible(format!(
            "TraceQL regex operand {other:?}"
        ))),
    }
}

/// Canonicalize a `status` matcher's value to the form span status is
/// actually stored in (`status_code_to_str` in
/// `common::flight::conversion::conversion_traces`: `"Ok"`/`"Error"`/
/// `"Unspecified"`). TraceQL spells the value lowercase
/// (`status = error`); comparing that spelling against the stored column
/// would never match a real row. `search_filter::to_expr` (the compat
/// lowering this crate is meant to replace) already normalizes the same
/// way — this mirrors it so both paths agree, a gap the `ir-single-lowering`
/// differential harness found.
fn normalize_status(value: &traceql::FilterValue) -> Result<&'static str, LowerError> {
    let traceql::FilterValue::String(s) = value else {
        return Err(LowerError::Inexpressible(format!(
            "TraceQL status value {value:?}"
        )));
    };
    Ok(match s.to_ascii_lowercase().as_str() {
        "ok" => "Ok",
        "error" => "Error",
        "unset" | "unspecified" => "Unspecified",
        _ => {
            return Err(LowerError::Inexpressible(format!(
                "TraceQL status value '{s}'"
            )));
        }
    })
}

/// Canonicalize a `kind` matcher's value to the form span kind is actually
/// stored in (`span_kind_to_str`): `"Internal"`/`"Server"`/`"Client"`/
/// `"Producer"`/`"Consumer"`. See [`normalize_status`] for why this can't be
/// a plain [`literal`] passthrough.
fn normalize_kind(value: &traceql::FilterValue) -> Result<&'static str, LowerError> {
    let traceql::FilterValue::String(s) = value else {
        return Err(LowerError::Inexpressible(format!(
            "TraceQL kind value {value:?}"
        )));
    };
    Ok(match s.to_ascii_lowercase().as_str() {
        "internal" => "Internal",
        "server" => "Server",
        "client" => "Client",
        "producer" => "Producer",
        "consumer" => "Consumer",
        _ => {
            return Err(LowerError::Inexpressible(format!(
                "TraceQL kind value '{s}'"
            )));
        }
    })
}

/// The logical field a TraceQL selector addresses.
///
/// Intrinsics are renamed to the names `LogicalSchema::core()` declares for
/// `traces`; attributes keep their key and carry their scope as the IR's
/// container qualifier.
fn field_name(selector: &traceql::Selector) -> Result<String, LowerError> {
    Ok(match selector {
        traceql::Selector::ServiceName => "service.name".to_string(),
        traceql::Selector::SpanName => "span.name".to_string(),
        traceql::Selector::Status => "status.code".to_string(),
        traceql::Selector::Kind => "span_kind".to_string(),
        traceql::Selector::SpanAttribute(key) => format!("span.{key}"),
        traceql::Selector::ResourceAttribute(key) => format!("resource.{key}"),
        // Unscoped: a bare name, which the IR resolver coalesces across
        // containers — the same semantics as TraceQL's leading `.`.
        traceql::Selector::AnyAttribute(key) => key.clone(),
        // `Selector` is `#[non_exhaustive]`; the parser releases on its own
        // cadence and may recognise a selector this build cannot name.
        other => {
            return Err(LowerError::Inexpressible(format!(
                "TraceQL selector {other:?}"
            )));
        }
    })
}

/// A matcher's right-hand side as a JSON literal.
///
/// Types are preserved rather than stringified: the IR has a type system, and
/// `500` compared as text would not match a numeric field.
fn literal(value: &traceql::FilterValue) -> Result<serde_json::Value, LowerError> {
    Ok(match value {
        traceql::FilterValue::String(s) => serde_json::Value::String(s.clone()),
        traceql::FilterValue::Bool(b) => serde_json::Value::Bool(*b),
        traceql::FilterValue::Number(n) => n
            .parse::<serde_json::Number>()
            .map(serde_json::Value::Number)
            .map_err(|_| LowerError::Inexpressible(format!("TraceQL numeric literal '{n}'")))?,
        other => {
            return Err(LowerError::Inexpressible(format!(
                "TraceQL value {other:?}"
            )));
        }
    })
}
