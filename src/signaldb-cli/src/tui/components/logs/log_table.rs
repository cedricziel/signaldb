//! Dynamic table rendering for log query results.

use std::sync::Arc;

use arrow::array::Array;
use arrow::record_batch::RecordBatch;
use ratatui::Frame;
use ratatui::layout::{Constraint, Rect};
use ratatui::style::{Color, Modifier, Style};

use ratatui::widgets::{Block, Borders, Paragraph, Row, Table};

/// Tri-state data model for the log table.
#[derive(Debug, Clone)]
pub enum LogData {
    Loading,
    Loaded {
        columns: Vec<String>,
        rows: Vec<Vec<String>>,
    },
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogGroupBy {
    None,
    Service,
    Severity,
    MetricType,
    ScopeName,
}

impl LogGroupBy {
    pub fn label(&self) -> &'static str {
        match self {
            Self::None => "None",
            Self::Service => "Service",
            Self::Severity => "Severity",
            Self::MetricType => "Metric Type",
            Self::ScopeName => "Scope Name",
        }
    }

    pub fn key(&self, columns: &[String], row: &[String]) -> String {
        let column_name = match self {
            Self::None => return String::new(),
            Self::Service => "service_name",
            Self::Severity => "severity_text",
            Self::MetricType => "metric_type",
            Self::ScopeName => "scope_name",
        };

        columns
            .iter()
            .position(|c| c == column_name)
            .and_then(|idx| row.get(idx))
            .cloned()
            .unwrap_or_default()
    }
}

pub use crate::tui::components::grouped::ViewMode as LogViewMode;
use crate::tui::components::grouped::{Group, GroupableTable, summarize};
/// Log table component with scrollable selection.
pub struct LogTable {
    title: &'static str,
    pub data: LogData,
    pub groups: GroupableTable<()>,
    pub(crate) severity_col_idx: Option<usize>,
    pub group_by: LogGroupBy,
}

impl LogTable {
    pub fn new() -> Self {
        Self {
            title: "Logs",
            data: LogData::Loading,
            groups: GroupableTable::default(),
            severity_col_idx: None,
            group_by: LogGroupBy::None,
        }
    }

    pub fn metrics() -> Self {
        Self {
            title: "Metrics",
            ..Self::new()
        }
    }
    pub fn set_group_by(&mut self, group_by: LogGroupBy) {
        self.group_by = group_by;
        self.groups.view_mode = if self.group_by == LogGroupBy::None {
            LogViewMode::Flat
        } else {
            LogViewMode::GroupSummary
        };
        self.rebuild_group_summaries();
    }

    /// Populate the table from Arrow `RecordBatch`es.
    pub fn set_data(&mut self, batches: &[RecordBatch]) {
        if batches.is_empty() {
            self.data = LogData::Loaded {
                columns: Vec::new(),
                rows: Vec::new(),
            };
            self.severity_col_idx = None;
            self.rebuild_group_summaries();
            return;
        }

        let schema = batches[0].schema();
        let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();

        self.severity_col_idx = columns.iter().position(|c| c == "severity_text");

        let mut rows = Vec::new();
        for batch in batches {
            for row_idx in 0..batch.num_rows() {
                let row: Vec<String> = (0..batch.num_columns())
                    .map(|col_idx| format_cell(batch.column(col_idx), row_idx))
                    .collect();
                rows.push(row);
            }
        }

        self.data = LogData::Loaded { columns, rows };
        self.rebuild_group_summaries();
    }

    /// Set an error message.
    pub fn set_error(&mut self, msg: String) {
        self.data = LogData::Error(msg);
    }

    /// Move selection up by one row.
    pub fn scroll_up(&mut self) {
        self.groups
            .scroll(self.row_count(), crate::tui::components::previous);
    }
    pub fn scroll_down(&mut self) {
        self.groups
            .scroll(self.row_count(), crate::tui::components::next);
    }
    #[cfg(test)]
    pub fn selected_index(&self) -> Option<usize> {
        match self.groups.view_mode {
            LogViewMode::GroupSummary => self.groups.group_table_state.selected(),
            LogViewMode::Flat | LogViewMode::DrillIn { .. } => self.groups.table_state.selected(),
        }
    }

    /// Return the selected row data, if any.
    pub fn selected_row(&self) -> Option<(&[String], &[String])> {
        let LogData::Loaded { columns, rows } = &self.data else {
            return None;
        };

        Some((columns, rows.get(self.groups.selected_row()?)?))
    }

    /// Total row count for current view mode.
    pub fn row_count(&self) -> usize {
        let LogData::Loaded { rows, .. } = &self.data else {
            return 0;
        };

        self.groups.visible_count(rows.len())
    }

    #[cfg(test)]
    pub fn render(&self, frame: &mut Frame, area: Rect, focused: bool) {
        self.render_with_spinner(frame, area, focused, None);
    }

    pub fn render_with_spinner(
        &self,
        frame: &mut Frame,
        area: Rect,
        focused: bool,
        spinner: Option<char>,
    ) {
        let border_color = if focused {
            Color::Cyan
        } else {
            Color::DarkGray
        };

        let title = self.title;
        let row_info = match &self.data {
            LogData::Loaded { rows, .. } => match &self.groups.view_mode {
                LogViewMode::Flat => {
                    let sel = self
                        .groups
                        .table_state
                        .selected()
                        .map(|s| s + 1)
                        .unwrap_or(0);
                    format!(" {title} [{sel}/{}] ", rows.len())
                }
                LogViewMode::GroupSummary => {
                    format!(" {title} [Grouped by {}] ", self.group_by.label())
                }
                LogViewMode::DrillIn { group_key } => {
                    format!(
                        " {title} [{}: {}] (Esc to go back) ",
                        self.group_by.label(),
                        group_key
                    )
                }
            },
            _ => format!(" {title} "),
        };

        let block = Block::default()
            .title(row_info)
            .borders(Borders::ALL)
            .border_style(Style::default().fg(border_color));

        match &self.data {
            LogData::Loading => {
                let text = if let Some(s) = spinner {
                    format!("{s} Loading...")
                } else {
                    "Loading...".to_string()
                };
                let loading = Paragraph::new(text)
                    .style(Style::default().fg(Color::DarkGray))
                    .block(block);
                frame.render_widget(loading, area);
            }
            LogData::Error(msg) => {
                let error = Paragraph::new(format!("Query failed: {msg}"))
                    .style(Style::default().fg(Color::Red))
                    .block(block);
                frame.render_widget(error, area);
            }
            LogData::Loaded { columns, rows } => {
                if rows.is_empty() {
                    let empty = Paragraph::new("No results")
                        .style(Style::default().fg(Color::DarkGray))
                        .block(block);
                    frame.render_widget(empty, area);
                    return;
                }

                match self.groups.view_mode {
                    LogViewMode::GroupSummary => self.render_group_summary(frame, area, block),
                    LogViewMode::Flat | LogViewMode::DrillIn { .. } => {
                        self.render_log_table(frame, area, block, columns, rows)
                    }
                }
            }
        }
    }

    fn render_log_table(
        &self,
        frame: &mut Frame,
        area: Rect,
        block: Block,
        columns: &[String],
        rows: &[Vec<String>],
    ) {
        let header = Row::new(columns.to_vec())
            .style(
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            )
            .bottom_margin(1);

        let severity_idx = self.severity_col_idx;
        let table_rows: Vec<Row> = self
            .groups
            .visible_rows(rows)
            .map(|row| {
                let severity = severity_idx.and_then(|i| row.get(i).map(|s| s.as_str()));
                let style = severity_style(severity);
                Row::new(row.iter().map(String::as_str)).style(style)
            })
            .collect();

        let widths = distribute_column_widths(columns.len());
        let table = Table::new(table_rows, widths)
            .header(header)
            .block(block)
            .row_highlight_style(
                Style::default()
                    .bg(Color::DarkGray)
                    .add_modifier(Modifier::BOLD),
            );

        frame.render_stateful_widget(table, area, &mut { self.groups.table_state });
    }

    fn render_group_summary(&self, frame: &mut Frame, area: Rect, block: Block) {
        let table_area = self.groups.distribution(frame, area, block);
        let header = Row::new(vec!["Group", self.title]).style(
            Style::default()
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
        );
        let rows: Vec<Row> = self
            .groups
            .group_summaries
            .iter()
            .map(|group| Row::new(vec![group.key.clone(), group.indices.len().to_string()]))
            .collect();

        let table = Table::new(rows, [Constraint::Min(20), Constraint::Length(8)])
            .header(header)
            .block(Block::default().title(" Groups ").borders(Borders::ALL))
            .row_highlight_style(
                Style::default()
                    .bg(Color::DarkGray)
                    .add_modifier(Modifier::BOLD),
            )
            .highlight_symbol("> ");

        frame.render_stateful_widget(table, table_area, &mut { self.groups.group_table_state });
    }

    fn rebuild_group_summaries(&mut self) {
        if let LogData::Loaded { columns, rows } = &self.data {
            self.groups.rebuild(
                rows.len(),
                (self.group_by != LogGroupBy::None)
                    .then(|| compute_group_summaries(columns, rows, &self.group_by)),
            );
        } else {
            self.groups
                .rebuild(0, (self.group_by != LogGroupBy::None).then(Vec::new))
        }
    }
}

fn compute_group_summaries(
    columns: &[String],
    rows: &[Vec<String>],
    group_by: &LogGroupBy,
) -> Vec<Group<()>> {
    if *group_by == LogGroupBy::None {
        return Vec::new();
    }

    summarize(rows, |r| group_by.key(columns, r), |_| ())
}

/// Map severity level to a row style.
fn severity_style(severity: Option<&str>) -> Style {
    match severity.map(|s| s.to_uppercase()).as_deref() {
        Some("ERROR" | "FATAL" | "CRITICAL") => Style::default().fg(Color::Red),
        Some("WARN" | "WARNING") => Style::default().fg(Color::Yellow),
        Some("DEBUG" | "TRACE") => Style::default().fg(Color::DarkGray),
        _ => Style::default(),
    }
}

/// Distribute column widths evenly across `n` columns.
fn distribute_column_widths(n: usize) -> Vec<Constraint> {
    if n == 0 {
        return vec![];
    }
    let pct = 100u16.saturating_div(n as u16).max(5);
    (0..n).map(|_| Constraint::Percentage(pct)).collect()
}

/// Format a single Arrow array cell as a display string.
fn format_cell(col: &Arc<dyn Array>, row: usize) -> String {
    use arrow::array::*;
    use arrow::datatypes::DataType;

    if col.is_null(row) {
        return "NULL".to_string();
    }

    match col.data_type() {
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::LargeUtf8 => col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|a| format!("{:.3}", a.value(row)))
            .unwrap_or_default(),
        DataType::Boolean => col
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::UInt32 => col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| a.value(row).to_string())
            .unwrap_or_default(),
        DataType::Timestamp(_, _) => {
            if let Some(a) = col.as_any().downcast_ref::<TimestampNanosecondArray>() {
                let nanos = a.value(row);
                let secs = nanos / 1_000_000_000;
                let nsec = (nanos % 1_000_000_000) as u32;
                chrono::DateTime::from_timestamp(secs, nsec)
                    .map(|dt| dt.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
                    .unwrap_or_else(|| nanos.to_string())
            } else if let Some(a) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                let micros = a.value(row);
                let secs = micros / 1_000_000;
                let nsec = ((micros % 1_000_000) * 1_000) as u32;
                chrono::DateTime::from_timestamp(secs, nsec)
                    .map(|dt| dt.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
                    .unwrap_or_else(|| micros.to_string())
            } else {
                format!("{:?}", col)
            }
        }
        DataType::Date32 => col
            .as_any()
            .downcast_ref::<Date32Array>()
            .map(|a| {
                a.value_as_date(row)
                    .map(|d| d.to_string())
                    .unwrap_or_default()
            })
            .unwrap_or_default(),
        _ => {
            let formatter =
                arrow::util::display::ArrayFormatter::try_new(col.as_ref(), &Default::default());
            match formatter {
                Ok(f) => f.value(row).to_string(),
                Err(_) => format!("<{}>", col.data_type()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    use super::*;
    use crate::tui::test_helpers::assert_buffer_contains;

    fn make_batches() -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("severity_text", DataType::Utf8, false),
            Field::new("service_name", DataType::Utf8, false),
            Field::new("scope_name", DataType::Utf8, false),
            Field::new("body", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
                Arc::new(StringArray::from(vec!["INFO", "ERROR", "WARN", "ERROR"])),
                Arc::new(StringArray::from(vec!["api", "api", "worker", "worker"])),
                Arc::new(StringArray::from(vec![
                    "ingest",
                    "ingest",
                    "scheduler",
                    "scheduler",
                ])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
            ],
        )
        .unwrap();
        vec![batch]
    }

    #[test]
    fn log_group_by_key_reads_columns() {
        let columns = vec![
            "service_name".to_string(),
            "severity_text".to_string(),
            "scope_name".to_string(),
        ];
        let row = vec!["api".to_string(), "ERROR".to_string(), "ingest".to_string()];
        assert_eq!(LogGroupBy::Service.key(&columns, &row), "api");
        assert_eq!(LogGroupBy::Severity.key(&columns, &row), "ERROR");
        assert_eq!(LogGroupBy::ScopeName.key(&columns, &row), "ingest");
    }

    #[test]
    fn computes_group_summaries() {
        let batches = make_batches();
        let mut table = LogTable::new();
        table.set_data(&batches);
        table.set_group_by(LogGroupBy::Service);

        assert_eq!(table.groups.group_summaries.len(), 2);
        let api = table
            .groups
            .group_summaries
            .iter()
            .find(|g| g.key == "api")
            .unwrap();
        assert_eq!(api.indices.len(), 2);
        assert_eq!(api.indices, vec![0, 1]);
    }

    #[test]
    fn drill_in_and_back_preserves_group_mode() {
        let mut table = LogTable::new();
        table.set_data(&make_batches());
        table.set_group_by(LogGroupBy::Service);
        assert_eq!(table.groups.view_mode, LogViewMode::GroupSummary);

        assert!(table.groups.enter());
        assert!(matches!(
            table.groups.view_mode,
            LogViewMode::DrillIn { .. }
        ));
        assert!(table.selected_row().is_some());

        assert!(table.groups.exit());
        assert_eq!(table.groups.view_mode, LogViewMode::GroupSummary);
    }

    #[test]
    fn grouped_scroll_uses_group_table_state() {
        let mut table = LogTable::new();
        table.set_data(&make_batches());
        table.set_group_by(LogGroupBy::Service);

        assert_eq!(table.selected_index(), Some(0));
        table.scroll_down();
        assert_eq!(table.selected_index(), Some(1));
        table.scroll_down();
        assert_eq!(table.selected_index(), Some(0));
    }

    #[test]
    fn renders_grouped_summary_with_chart_and_table() {
        let mut terminal = Terminal::new(TestBackend::new(100, 14)).unwrap();
        let mut table = LogTable::new();
        table.set_data(&make_batches());
        table.set_group_by(LogGroupBy::Service);
        terminal
            .draw(|frame| table.render(frame, frame.area(), true))
            .unwrap();
        assert_buffer_contains(&terminal, "Grouped by Service");
        assert_buffer_contains(&terminal, "Distribution");
        assert_buffer_contains(&terminal, "Groups");
    }

    #[test]
    fn renders_loading_state() {
        let mut terminal = Terminal::new(TestBackend::new(60, 10)).unwrap();
        let table = LogTable::new();
        terminal
            .draw(|frame| table.render(frame, frame.area(), false))
            .unwrap();
        assert_buffer_contains(&terminal, "Loading...");
    }

    #[test]
    fn renders_error_state() {
        let mut terminal = Terminal::new(TestBackend::new(60, 10)).unwrap();
        let mut table = LogTable::new();
        table.set_error("syntax error near SELECT".into());
        terminal
            .draw(|frame| table.render(frame, frame.area(), false))
            .unwrap();
        assert_buffer_contains(&terminal, "Query failed: syntax error near SELECT");
    }

    #[test]
    fn severity_style_mapping() {
        assert_eq!(severity_style(Some("ERROR")).fg, Some(Color::Red));
        assert_eq!(severity_style(Some("WARN")).fg, Some(Color::Yellow));
        assert_eq!(severity_style(Some("DEBUG")).fg, Some(Color::DarkGray));
        assert_eq!(severity_style(Some("INFO")).fg, None);
        assert_eq!(severity_style(None).fg, None);
    }

    #[test]
    fn renders_ungrouped_table_with_row_data() {
        let mut terminal = Terminal::new(TestBackend::new(80, 10)).unwrap();
        let mut table = LogTable::new();
        table.set_data(&make_batches());
        terminal
            .draw(|frame| table.render(frame, frame.area(), true))
            .unwrap();
        assert_buffer_contains(&terminal, "ERROR");
        assert_buffer_contains(&terminal, "api");
    }
    #[test]
    fn metric_group_by_labels() {
        assert_eq!(LogGroupBy::None.label(), "None");
        assert_eq!(LogGroupBy::Service.label(), "Service");
        assert_eq!(LogGroupBy::MetricType.label(), "Metric Type");
        assert_eq!(LogGroupBy::ScopeName.label(), "Scope Name");
    }

    #[test]
    fn metric_group_by_key_service() {
        let columns = vec!["service_name".to_string(), "value".to_string()];
        let row = vec!["my-svc".to_string(), "42".to_string()];
        let key = LogGroupBy::Service.key(&columns, &row);
        assert_eq!(key, "my-svc");
    }

    #[test]
    fn metric_group_by_key_missing_column() {
        let columns = vec!["value".to_string()];
        let row = vec!["42".to_string()];
        let key = LogGroupBy::Service.key(&columns, &row);
        assert!(key.is_empty());
    }
}
