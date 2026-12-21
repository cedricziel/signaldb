//! Tempo tag-value tickets retain the original wire format so routers and
//! queriers can roll independently. Upgrade queriers first for colon keys.

use serde::{Deserialize, Serialize};

const PREFIX: &str = "trace_tag_values:";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceTagValuesParams {
    /// Inclusive range start, unix epoch nanoseconds.
    pub start: i64,
    /// Inclusive range end, unix epoch nanoseconds.
    pub end: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct TraceTagValuesTicket<'a> {
    pub tenant: &'a str,
    pub dataset: &'a str,
    pub tag: &'a str,
    pub params: TraceTagValuesParams,
}

impl<'a> TraceTagValuesTicket<'a> {
    pub fn encode(&self) -> String {
        let payload = serde_json::json!(self.params);
        format!(
            "{PREFIX}{}:{}:{}:{payload}",
            self.tenant, self.dataset, self.tag
        )
    }

    /// Return None only for other operations. Malformed tag tickets must
    /// never reach the querier's raw SQL fallback.
    pub fn decode(ticket: &'a str) -> Result<Option<Self>, &'static str> {
        let Some(rest) = ticket.strip_prefix(PREFIX) else {
            return Ok(None);
        };
        let (tenant, rest) = rest.split_once(':').ok_or("Missing dataset")?;
        let (dataset, rest) = rest.split_once(':').ok_or("Missing tag")?;
        // Only the slugs are colon-free. Find the trailing JSON object,
        // preserving even a literal ':{' or a trailing colon in the tag.
        let (tag, params) = rest
            .rmatch_indices(':')
            .find_map(|(i, _)| {
                let payload = rest[i + 1..].trim_start();
                if !payload.starts_with('{') {
                    return None;
                }
                serde_json::from_str(payload)
                    .ok()
                    .map(|params| (&rest[..i], params))
            })
            .ok_or("Invalid trace_tag_values parameters")?;
        Ok(Some(Self {
            tenant,
            dataset,
            tag,
            params,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_router_tickets_preserve_the_tag_and_window() {
        for tag in ["http.route", "http:route", ":a::b:", "名:{x}", "x:%3A"] {
            let ticket = TraceTagValuesTicket {
                tenant: "acme",
                dataset: "prod",
                tag,
                params: TraceTagValuesParams { start: 10, end: 20 },
            };
            let legacy = format!(r#"trace_tag_values:acme:prod:{tag}:{{"start":10,"end":20}}"#);
            assert_eq!(
                TraceTagValuesTicket::decode(&legacy).unwrap().unwrap(),
                ticket
            );
            assert_eq!(
                TraceTagValuesTicket::decode(&ticket.encode())
                    .unwrap()
                    .unwrap(),
                ticket
            );
        }
    }

    #[test]
    fn ordinary_keys_still_work_with_the_old_split_parser() {
        let ticket = TraceTagValuesTicket {
            tenant: "acme",
            dataset: "prod",
            tag: "http.route",
            params: TraceTagValuesParams { start: 10, end: 20 },
        };
        let wire = ticket.encode();
        let mut fields = wire
            .strip_prefix("trace_tag_values:")
            .unwrap()
            .splitn(4, ':');
        assert_eq!(fields.next(), Some("acme"));
        assert_eq!(fields.next(), Some("prod"));
        assert_eq!(fields.next(), Some("http.route"));
        assert_eq!(
            serde_json::from_str::<TraceTagValuesParams>(fields.next().unwrap()).unwrap(),
            ticket.params
        );
    }
}
