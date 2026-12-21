//! Resolve Loki label references once, before Flight dispatch to either lowering.
use std::collections::{BTreeMap, BTreeSet, HashMap};

use logql::{LabelFormatValue, PipelineStage, Token};

#[derive(Default)]
pub(super) struct Resolved {
    pub query: String,
    pub warnings: Vec<String>,
    formats: Vec<(String, Vec<Part>)>,
}

enum Part {
    Literal(String),
    Label(String),
}

impl Resolved {
    pub fn apply(&self, labels: &mut HashMap<String, String>, metadata: &HashMap<String, String>) {
        // Evaluate against the original row. Repeated assignments must not
        // recursively expand the output of an earlier template.
        let mut output = Vec::with_capacity(self.formats.len());
        for (dst, parts) in &self.formats {
            let mut value = String::new();
            for part in parts {
                match part {
                    Part::Literal(text) => value.push_str(text),
                    Part::Label(key) => {
                        if let Some(v) = labels.get(key).or_else(|| metadata.get(key)) {
                            value.push_str(v);
                        }
                    }
                }
            }
            output.push((dst.clone(), value));
        }
        labels.extend(output);
    }
}

#[derive(Default)]
struct Registry<'a> {
    candidates: BTreeMap<String, BTreeSet<&'a str>>,
    warnings: BTreeSet<String>,
}

impl Registry<'_> {
    fn lookup(&mut self, label: &str) -> String {
        let Some(keys) = self.candidates.get(label) else {
            return label.into();
        };
        let exact = keys.contains(label) || ql_ir::logql_label_field(label).is_some();
        let others: Vec<_> = keys.iter().copied().filter(|k| *k != label).collect();
        match others.as_slice() {
            [] => return label.into(),
            [key] if !exact => return (*key).into(),
            _ => {}
        }
        let names = others.join("', '");
        self.warnings.insert(if exact {
            format!("Using exact label '{label}', shadowing '{names}'")
        } else {
            format!("Ambiguous label '{label}', use an exact key from '{names}'")
        });
        label.into()
    }

    // Only simple field interpolation is supported. Leave other Go templates alone.
    fn template(&mut self, mut text: &str) -> Option<Vec<Part>> {
        let mut parts = Vec::new();
        while let Some((prefix, rest)) = text.split_once("{{") {
            let (expr, tail) = rest.split_once("}}")?;
            let label = expr.trim().strip_prefix('.')?;
            if !identifier(label) {
                return None;
            }
            parts.push(Part::Literal(prefix.into()));
            parts.push(Part::Label(self.lookup(label)));
            text = tail;
        }
        parts.push(Part::Literal(text.into()));
        Some(parts)
    }
}

// Catalog keys are data. Only substitute a single valid identifier into the query.
fn identifier(key: &str) -> bool {
    matches!(logql::tokenize(key).as_deref(), Ok([t]) if matches!(&t.token, Token::Ident(s) if s == key))
}

fn comparison(token: Option<&Token>) -> bool {
    matches!(
        token,
        Some(
            Token::Eq
                | Token::Neq
                | Token::Re
                | Token::Nre
                | Token::CmpEq
                | Token::Gt
                | Token::Gte
                | Token::Lt
                | Token::Lte
        )
    )
}

pub(super) fn resolve<'a>(query: &str, keys: impl IntoIterator<Item = &'a str>) -> Resolved {
    let mut result = Resolved {
        query: query.into(),
        ..Default::default()
    };
    let Ok(tokens) = logql::tokenize(query) else {
        return result;
    };
    let mut registry = Registry::default();
    // Bound the index to names present in this query, including template fields.
    let names: BTreeSet<_> = query
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|s| s.contains('_'))
        .collect();
    for key in keys {
        let alias = key.replace('.', "_");
        if names.contains(alias.as_str()) && identifier(key) {
            registry.candidates.entry(alias).or_default().insert(key);
        }
    }

    // The lexer counts Unicode scalar values, not bytes. Dot substitution preserves
    // length, so every source position remains valid across edits.
    let mut chars = query.char_indices();
    let (mut line, mut col) = (1, 1);
    let mut grouping = false;
    let mut assignments = false;
    for (i, t) in tokens.iter().enumerate() {
        let next = tokens.get(i + 1).map(|s| &s.token);
        match &t.token {
            Token::By | Token::Without => grouping = true,
            Token::RParen => grouping = false,
            Token::Pipe => {
                assignments = matches!(next, Some(Token::Ident(s)) if matches!(s.as_str(), "label_format" | "json" | "logfmt"))
            }
            Token::Ident(name) if grouping || (!assignments && comparison(next)) => {
                let key = registry.lookup(name);
                if key == *name {
                    continue;
                }
                for (offset, c) in chars.by_ref() {
                    let found = (line, col) == (t.line, t.col);
                    if c == '\n' {
                        line += 1;
                        col = 1;
                    } else {
                        col += 1;
                    }
                    if found {
                        result
                            .query
                            .replace_range(offset..offset + name.len(), &key);
                        break;
                    }
                }
            }
            _ => {}
        }
    }
    if query.contains("label_format")
        && let Ok(log) = logql::parse_query(query)
    {
        for stage in log.pipeline {
            let PipelineStage::LabelFormat(assignments) = stage else {
                continue;
            };
            for assignment in assignments {
                let parts = match assignment.value {
                    LabelFormatValue::Rename(src) => Some(vec![Part::Label(registry.lookup(&src))]),
                    LabelFormatValue::Template(template) => registry.template(&template),
                    _ => None,
                };
                if let Some(parts) = parts {
                    result.formats.push((assignment.dst, parts));
                }
            }
        }
    }
    result.warnings = registry.warnings.into_iter().collect();
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_selectors_filters_and_grouping_without_touching_literals() {
        let query = "sum by (http_method) (count_over_time({app=\"é\"} | http_method=\"http_method\" [5m]))";
        let result = resolve(query, ["http.method"]);
        assert_eq!(
            result.query,
            "sum by (http.method) (count_over_time({app=\"é\"} | http.method=\"http_method\" [5m]))"
        );
        assert!(result.warnings.is_empty());
        assert_eq!(
            resolve(r#"{http_method="GET"}"#, ["http.method"]).query,
            r#"{http.method="GET"}"#
        );
    }

    #[test]
    fn keeps_dedicated_columns_and_extraction_destinations() {
        let query = r#"{trace_id="123"} | json http_method="method" | http_method="GET""#;
        let result = resolve(query, ["trace.id", "http.method"]);
        assert_eq!(
            result.query,
            r#"{trace_id="123"} | json http_method="method" | http.method="GET""#
        );
        assert_eq!(
            result.warnings,
            ["Using exact label 'trace_id', shadowing 'trace.id'"]
        );
    }

    #[test]
    fn exact_key_wins_and_warns_once() {
        let query = r#"{http_method="GET"} | http_method="GET""#;
        let result = resolve(query, ["http.method", "http_method", "http.method"]);
        assert_eq!(result.query, query);
        assert_eq!(
            result.warnings,
            ["Using exact label 'http_method', shadowing 'http.method'"]
        );
        assert!(
            resolve(r#"{http.method="GET"}"#, ["http.method", "http_method"])
                .warnings
                .is_empty()
        );
    }

    #[test]
    fn ambiguous_alias_without_exact_key_never_guesses() {
        let query = r#"{a_b_c="x"}"#;
        let result = resolve(query, ["a_b.c", "a.b_c"]);
        assert_eq!(result.query, query);
        assert_eq!(
            result.warnings,
            ["Ambiguous label 'a_b_c', use an exact key from 'a.b_c', 'a_b.c'"]
        );
    }

    #[test]
    fn formats_use_resolved_inputs_and_keep_destination_names() {
        let result = resolve(
            r#"{} | label_format http_method=http_method,summary="got {{ .http_method }}""#,
            ["http.method"],
        );
        let mut labels = HashMap::new();
        result.apply(
            &mut labels,
            &HashMap::from([("http.method".into(), "GET".into())]),
        );
        assert_eq!(labels["http_method"], "GET");
        assert_eq!(labels["summary"], "got GET");
    }
}
