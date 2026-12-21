//! Trace list table displaying search results.

use ratatui::Frame;
use ratatui::layout::{Constraint, Rect};
use ratatui::style::{Color, Modifier, Style};

use ratatui::widgets::{Block, Borders, Paragraph, Row, Table};

use crate::tui::client::models::TraceResult;
use crate::tui::format::format_duration_ms as format_duration;

/// Tri-state data model for the trace list.
#[derive(Debug, Clone)]
pub enum TraceData {
    Loading,
    Loaded(Vec<TraceResult>),
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupBy {
    None,
    Service,
    Operation,
    SpanKind,
}

impl GroupBy {
    pub fn label(&self) -> &'static str {
        match self {
            Self::None => "None",
            Self::Service => "Service",
            Self::Operation => "Operation",
            Self::SpanKind => "Span Kind",
        }
    }

    fn key(&self, trace: &TraceResult) -> String {
        match self {
            Self::None => String::new(),
            Self::Service => trace.root_service.clone(),
            Self::Operation => trace.root_operation.clone(),
            Self::SpanKind => trace.root_span_kind.clone(),
        }
    }
}

pub use crate::tui::components::grouped::ViewMode as TraceViewMode;
use crate::tui::components::grouped::{Group, GroupableTable, summarize};
#[derive(Debug, Clone, Default)]
pub struct DurationStats {
    pub avg_duration_ms: f64,
    pub p99_duration_ms: f64,
}
/// Trace search results table with scrollable selection.
pub struct TraceList {
    pub data: TraceData,
    pub groups: GroupableTable<DurationStats>,
    pub group_by: GroupBy,
}

impl TraceList {
    pub fn new() -> Self {
        Self {
            data: TraceData::Loading,
            groups: GroupableTable::default(),
            group_by: GroupBy::None,
        }
    }

    pub fn set_group_by(&mut self, group_by: GroupBy) {
        self.group_by = group_by;
        self.groups.view_mode = if self.group_by == GroupBy::None {
            TraceViewMode::Flat
        } else {
            TraceViewMode::GroupSummary
        };
        self.rebuild_group_summaries();
    }

    pub fn set_data(&mut self, results: Vec<TraceResult>) {
        self.data = TraceData::Loaded(results);
        self.rebuild_group_summaries();
    }

    pub fn set_error(&mut self, msg: String) {
        self.data = TraceData::Error(msg);
    }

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
            TraceViewMode::GroupSummary => self.groups.group_table_state.selected(),
            TraceViewMode::Flat | TraceViewMode::DrillIn { .. } => {
                self.groups.table_state.selected()
            }
        }
    }

    pub fn selected_trace(&self) -> Option<&TraceResult> {
        let TraceData::Loaded(results) = &self.data else {
            return None;
        };

        results.get(self.groups.selected_row()?)
    }

    pub fn row_count(&self) -> usize {
        let TraceData::Loaded(results) = &self.data else {
            return 0;
        };

        self.groups.visible_count(results.len())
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

        let row_info = match &self.data {
            TraceData::Loaded(results) => match &self.groups.view_mode {
                TraceViewMode::Flat => {
                    let sel = self
                        .groups
                        .table_state
                        .selected()
                        .map(|s| s + 1)
                        .unwrap_or(0);
                    format!(" Traces [{sel}/{}]", results.len())
                }
                TraceViewMode::GroupSummary => {
                    format!(" Traces [Grouped by {}] ", self.group_by.label())
                }
                TraceViewMode::DrillIn { group_key } => {
                    format!(
                        " Traces [{}: {}] (Esc to go back) ",
                        self.group_by.label(),
                        group_key
                    )
                }
            },
            _ => " Traces ".to_string(),
        };

        let block = Block::default()
            .title(row_info)
            .borders(Borders::ALL)
            .border_style(Style::default().fg(border_color));

        match &self.data {
            TraceData::Loading => {
                let text = if let Some(s) = spinner {
                    format!("{s} Searching traces...")
                } else {
                    "Searching traces...".to_string()
                };
                let loading = Paragraph::new(text)
                    .style(Style::default().fg(Color::DarkGray))
                    .block(block);
                frame.render_widget(loading, area);
            }
            TraceData::Error(msg) => {
                let error = Paragraph::new(format!("Search failed: {msg}"))
                    .style(Style::default().fg(Color::Red))
                    .block(block);
                frame.render_widget(error, area);
            }
            TraceData::Loaded(results) => {
                if results.is_empty() {
                    let empty = Paragraph::new("No traces found")
                        .style(Style::default().fg(Color::DarkGray))
                        .block(block);
                    frame.render_widget(empty, area);
                    return;
                }

                match self.groups.view_mode {
                    TraceViewMode::GroupSummary => self.render_group_summary(frame, area, block),
                    TraceViewMode::Flat | TraceViewMode::DrillIn { .. } => {
                        self.render_trace_table(frame, area, block, results)
                    }
                }
            }
        }
    }

    fn render_trace_table(
        &self,
        frame: &mut Frame,
        area: Rect,
        block: Block,
        results: &[TraceResult],
    ) {
        let header = Row::new(vec![
            "Trace ID",
            "Service",
            "Operation",
            "Duration",
            "Spans",
            "Start Time",
        ])
        .style(
            Style::default()
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
        )
        .bottom_margin(1);

        let rows: Vec<Row> = self
            .groups
            .visible_rows(results)
            .map(|trace| {
                let style = if trace.duration_ms > 1000.0 {
                    Style::default().fg(Color::Red)
                } else if trace.duration_ms > 500.0 {
                    Style::default().fg(Color::Yellow)
                } else {
                    Style::default()
                };

                Row::new(vec![
                    truncate_trace_id(&trace.trace_id),
                    trace.root_service.clone(),
                    trace.root_operation.clone(),
                    format_duration(trace.duration_ms),
                    trace.span_count.to_string(),
                    trace.start_time.clone(),
                ])
                .style(style)
            })
            .collect();

        let widths = [
            Constraint::Length(18),
            Constraint::Length(16),
            Constraint::Min(20),
            Constraint::Length(10),
            Constraint::Length(6),
            Constraint::Length(28),
        ];

        let table = Table::new(rows, widths)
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
        let header = Row::new(vec!["Group", "Traces", "Avg Duration", "P99 Duration"]).style(
            Style::default()
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
        );

        let rows: Vec<Row> = self
            .groups
            .group_summaries
            .iter()
            .map(|group| {
                Row::new(vec![
                    group.key.clone(),
                    group.indices.len().to_string(),
                    format_duration(group.stats.avg_duration_ms),
                    format_duration(group.stats.p99_duration_ms),
                ])
            })
            .collect();

        let widths = [
            Constraint::Min(18),
            Constraint::Length(8),
            Constraint::Length(14),
            Constraint::Length(14),
        ];

        let table = Table::new(rows, widths)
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
        if let TraceData::Loaded(results) = &self.data {
            self.groups.rebuild(
                results.len(),
                (self.group_by != GroupBy::None)
                    .then(|| compute_group_summaries(results, &self.group_by)),
            );
        } else {
            self.groups
                .rebuild(0, (self.group_by != GroupBy::None).then(Vec::new))
        }
    }
}

fn truncate_trace_id(id: &str) -> String {
    if id.len() > 16 {
        format!("{}...", &id[..13])
    } else {
        id.to_string()
    }
}

fn p99_duration_ms(durations: &[f64]) -> f64 {
    if durations.is_empty() {
        return 0.0;
    }

    let mut sorted = durations.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let percentile_idx = ((sorted.len() as f64 * 0.99).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[percentile_idx]
}

fn compute_group_summaries(
    results: &[TraceResult],
    group_by: &GroupBy,
) -> Vec<Group<DurationStats>> {
    if *group_by == GroupBy::None {
        return Vec::new();
    }

    summarize(
        results,
        |r| group_by.key(r),
        |indices| {
            let durations: Vec<_> = indices.iter().map(|&i| results[i].duration_ms).collect();
            DurationStats {
                avg_duration_ms: durations.iter().sum::<f64>() / durations.len() as f64,
                p99_duration_ms: p99_duration_ms(&durations),
            }
        },
    )
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    use super::*;
    use crate::tui::test_helpers::assert_buffer_contains;

    fn make_results() -> Vec<TraceResult> {
        vec![
            TraceResult {
                trace_id: "abc123def456789012345678".into(),
                root_service: "frontend".into(),
                root_operation: "GET /api/users".into(),
                duration_ms: 150.0,
                span_count: 5,
                start_time: "2025-01-15 10:30:00 UTC".into(),
                root_span_kind: "Server".into(),
            },
            TraceResult {
                trace_id: "def456abc789012345678901".into(),
                root_service: "backend".into(),
                root_operation: "POST /api/orders".into(),
                duration_ms: 2500.0,
                span_count: 12,
                start_time: "2025-01-15 10:30:01 UTC".into(),
                root_span_kind: "Client".into(),
            },
        ]
    }

    #[test]
    fn renders_loading_state() {
        let mut terminal = Terminal::new(TestBackend::new(100, 10)).unwrap();
        let list = TraceList::new();
        terminal
            .draw(|frame| list.render(frame, frame.area(), false))
            .unwrap();
        assert_buffer_contains(&terminal, "Searching traces...");
    }

    #[test]
    fn renders_error_state() {
        let mut terminal = Terminal::new(TestBackend::new(100, 10)).unwrap();
        let mut list = TraceList::new();
        list.set_error("connection refused".into());
        terminal
            .draw(|frame| list.render(frame, frame.area(), false))
            .unwrap();
        assert_buffer_contains(&terminal, "Search failed: connection refused");
    }

    #[test]
    fn renders_empty_results() {
        let mut terminal = Terminal::new(TestBackend::new(100, 10)).unwrap();
        let mut list = TraceList::new();
        list.set_data(vec![]);
        terminal
            .draw(|frame| list.render(frame, frame.area(), false))
            .unwrap();
        assert_buffer_contains(&terminal, "No traces found");
    }

    #[test]
    fn renders_results() {
        let mut terminal = Terminal::new(TestBackend::new(120, 12)).unwrap();
        let mut list = TraceList::new();
        list.set_data(make_results());
        terminal
            .draw(|frame| list.render(frame, frame.area(), true))
            .unwrap();
        assert_buffer_contains(&terminal, "Trace ID");
        assert_buffer_contains(&terminal, "frontend");
        assert_buffer_contains(&terminal, "GET /api/users");
    }

    #[test]
    fn scroll_up_down_wraps() {
        let mut list = TraceList::new();
        list.set_data(make_results());
        assert_eq!(list.selected_index(), Some(0));

        list.scroll_down();
        assert_eq!(list.selected_index(), Some(1));

        list.scroll_down();
        assert_eq!(list.selected_index(), Some(0));

        list.scroll_up();
        assert_eq!(list.selected_index(), Some(1));
    }

    #[test]
    fn selected_trace_returns_data() {
        let mut list = TraceList::new();
        list.set_data(make_results());
        let trace = list.selected_trace().unwrap();
        assert_eq!(trace.root_service, "frontend");
    }

    #[test]
    fn truncate_trace_id_long() {
        let id = "abcdef1234567890abcdef1234567890";
        assert_eq!(truncate_trace_id(id), "abcdef1234567...");
    }

    #[test]
    fn truncate_trace_id_short() {
        assert_eq!(truncate_trace_id("abc123"), "abc123");
    }

    #[test]
    fn set_group_by_switches_modes() {
        let mut list = TraceList::new();
        assert_eq!(list.group_by, GroupBy::None);
        list.set_group_by(GroupBy::Service);
        assert_eq!(list.group_by, GroupBy::Service);
        assert_eq!(list.groups.view_mode, TraceViewMode::GroupSummary);
        list.set_group_by(GroupBy::None);
        assert_eq!(list.group_by, GroupBy::None);
        assert_eq!(list.groups.view_mode, TraceViewMode::Flat);
    }

    #[test]
    fn computes_group_summary_stats() {
        let mut results = make_results();
        results.push(TraceResult {
            trace_id: "extra123".into(),
            root_service: "frontend".into(),
            root_operation: "GET /api/health".into(),
            duration_ms: 50.0,
            span_count: 3,
            start_time: "2025-01-15 10:30:02 UTC".into(),
            root_span_kind: "Server".into(),
        });

        let summaries = compute_group_summaries(&results, &GroupBy::Service);
        assert_eq!(summaries.len(), 2);

        let frontend = summaries.iter().find(|g| g.key == "frontend").unwrap();
        assert_eq!(frontend.indices.len(), 2);
        assert!((frontend.stats.avg_duration_ms - 100.0).abs() < f64::EPSILON);
        assert!((frontend.stats.p99_duration_ms - 150.0).abs() < f64::EPSILON);
    }

    #[test]
    fn drill_in_and_back_preserves_group_mode() {
        let mut list = TraceList::new();
        list.set_data(make_results());
        list.set_group_by(GroupBy::Service);
        assert_eq!(list.groups.view_mode, TraceViewMode::GroupSummary);

        assert!(list.groups.enter());
        assert!(matches!(
            list.groups.view_mode,
            TraceViewMode::DrillIn { .. }
        ));
        assert!(list.selected_trace().is_some());

        assert!(list.groups.exit());
        assert_eq!(list.groups.view_mode, TraceViewMode::GroupSummary);
    }

    #[test]
    fn grouped_scroll_uses_group_table_state() {
        let mut list = TraceList::new();
        list.set_data(make_results());
        list.set_group_by(GroupBy::Service);

        assert_eq!(list.selected_index(), Some(0));
        list.scroll_down();
        assert_eq!(list.selected_index(), Some(1));
        list.scroll_down();
        assert_eq!(list.selected_index(), Some(0));
    }

    #[test]
    fn renders_grouped_summary_with_chart_and_table() {
        let mut terminal = Terminal::new(TestBackend::new(120, 15)).unwrap();
        let mut list = TraceList::new();
        list.set_data(make_results());
        list.set_group_by(GroupBy::Service);
        terminal
            .draw(|frame| list.render(frame, frame.area(), true))
            .unwrap();
        assert_buffer_contains(&terminal, "Grouped by Service");
        assert_buffer_contains(&terminal, "Distribution");
        assert_buffer_contains(&terminal, "P99 Duration");
        assert_buffer_contains(&terminal, "frontend");
    }

    #[test]
    fn renders_drill_in_title() {
        let mut terminal = Terminal::new(TestBackend::new(120, 15)).unwrap();
        let mut list = TraceList::new();
        list.set_data(make_results());
        list.set_group_by(GroupBy::Service);
        list.groups.enter();
        terminal
            .draw(|frame| list.render(frame, frame.area(), true))
            .unwrap();
        assert_buffer_contains(&terminal, "Esc to go back");
        assert_buffer_contains(&terminal, "Trace ID");
    }
}
