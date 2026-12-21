//! Metrics tab: structured metric explorer with sparkline visualization.

use std::collections::BTreeMap;

use arrow::array::StringArray;
use arrow::record_batch::RecordBatch;
use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, List, ListItem, Paragraph};
use tui_tree_widget::TreeState;

use super::Component;
use crate::tui::action::Action;
use crate::tui::client::models::{MetricFilters, MetricNameInfo, MetricType};
use crate::tui::components::logs::log_table::{LogGroupBy, LogTable, LogViewMode};
use crate::tui::components::selector::{SelectorAction, SelectorItem, SelectorPopup};
use crate::tui::format::extract_f64;
use crate::tui::state::AppState;
use crate::tui::widgets::json_viewer::render_json_tree;
use crate::tui::widgets::query_bar::{QueryBar, QueryBarAction};
use crate::tui::widgets::sparkline::scale_to_u64;

const SPARKLINE_COLORS: &[Color] = &[
    Color::Cyan,
    Color::Magenta,
    Color::Green,
    Color::Yellow,
    Color::Blue,
    Color::Red,
];

#[derive(Debug, Clone, PartialEq, Eq)]
enum Focus {
    MetricList,
    DataTable,
    QueryBar,
}

struct MetricSelector {
    items: Vec<MetricNameInfo>,
    filter_text: String,
    selected: usize,
}

impl MetricSelector {
    fn new() -> Self {
        Self {
            items: Vec::new(),
            filter_text: String::new(),
            selected: 0,
        }
    }

    fn set_items(&mut self, items: Vec<MetricNameInfo>) {
        self.items = items;
        self.clamp_selection();
    }

    fn filtered_items(&self) -> Vec<&MetricNameInfo> {
        if self.filter_text.is_empty() {
            return self.items.iter().collect();
        }

        let needle = self.filter_text.to_lowercase();
        self.items
            .iter()
            .filter(|m| m.name.to_lowercase().contains(&needle))
            .collect()
    }

    fn scroll_up(&mut self) {
        let len = self.filtered_items().len();
        if len == 0 {
            self.selected = 0;
            return;
        }
        self.selected = super::previous(self.selected, len);
    }

    fn scroll_down(&mut self) {
        let len = self.filtered_items().len();
        if len == 0 {
            self.selected = 0;
            return;
        }
        self.selected = super::next(self.selected, len);
    }

    fn selected_item(&self) -> Option<&MetricNameInfo> {
        let filtered = self.filtered_items();
        filtered.get(self.selected).copied()
    }

    fn handle_char(&mut self, c: char) {
        self.filter_text.push(c);
        self.clamp_selection();
    }

    fn handle_backspace(&mut self) {
        self.filter_text.pop();
        self.clamp_selection();
    }

    fn clear_filter(&mut self) {
        self.filter_text.clear();
        self.selected = 0;
    }

    fn clamp_selection(&mut self) {
        let len = self.filtered_items().len();
        if len == 0 {
            self.selected = 0;
        } else if self.selected >= len {
            self.selected = len - 1;
        }
    }

    fn render(&self, frame: &mut Frame, area: Rect, focused: bool) {
        let title = if self.filter_text.is_empty() {
            " Metrics ".to_string()
        } else {
            format!(" Metrics (filter: {}) ", self.filter_text)
        };

        let border_color = if focused {
            Color::Cyan
        } else {
            Color::DarkGray
        };

        let block = Block::default()
            .title(title)
            .borders(Borders::ALL)
            .border_style(Style::default().fg(border_color));

        let filtered = self.filtered_items();
        if filtered.is_empty() {
            frame.render_widget(
                Paragraph::new("No metrics found")
                    .style(Style::default().fg(Color::DarkGray))
                    .block(block),
                area,
            );
            return;
        }

        let items: Vec<ListItem> = filtered
            .iter()
            .map(|metric| {
                let badge = format!("[{}]", metric.metric_type.badge());
                let desc = if metric.description.is_empty() {
                    "(no description)".to_string()
                } else {
                    metric.description.clone()
                };
                let unit = if metric.unit.is_empty() {
                    "-".to_string()
                } else {
                    metric.unit.clone()
                };

                let line = Line::from(vec![
                    Span::styled(
                        badge,
                        Style::default()
                            .fg(metric_type_color(&metric.metric_type))
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::raw(" "),
                    Span::raw(format!("{} -- {} ({})", metric.name, desc, unit)),
                ]);
                ListItem::new(line)
            })
            .collect();

        let mut list_state = ratatui::widgets::ListState::default();
        list_state.select(Some(self.selected));

        let list = List::new(items)
            .block(block)
            .highlight_symbol("> ")
            .highlight_style(
                Style::default()
                    .fg(Color::White)
                    .bg(Color::DarkGray)
                    .add_modifier(Modifier::BOLD),
            );

        frame.render_stateful_widget(list, area, &mut list_state);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MetricAttributeTab {
    MetricAttributes,
    ResourceAttributes,
    Scope,
}

struct MetricDetail {
    attribute_tab: MetricAttributeTab,
    json_state: TreeState<String>,
}

impl MetricDetail {
    fn new() -> Self {
        Self {
            attribute_tab: MetricAttributeTab::MetricAttributes,
            json_state: TreeState::default(),
        }
    }

    fn cycle_attribute_tab(&mut self) {
        self.attribute_tab = match self.attribute_tab {
            MetricAttributeTab::MetricAttributes => MetricAttributeTab::ResourceAttributes,
            MetricAttributeTab::ResourceAttributes => MetricAttributeTab::Scope,
            MetricAttributeTab::Scope => MetricAttributeTab::MetricAttributes,
        };
        self.json_state = TreeState::default();
    }

    fn render(&mut self, frame: &mut Frame, area: Rect, columns: &[String], values: &[String]) {
        let (attrs, tab_label) = match self.attribute_tab {
            MetricAttributeTab::MetricAttributes => (
                json_column(columns, values, "attributes"),
                "Metric Attributes",
            ),
            MetricAttributeTab::ResourceAttributes => (
                json_column(columns, values, "resource_attributes"),
                "Resource Attributes",
            ),
            MetricAttributeTab::Scope => (scope_json(columns, values), "Scope"),
        };

        let active_indicator = match self.attribute_tab {
            MetricAttributeTab::MetricAttributes => "[Attrs ● | Resource ○ | Scope ○] ",
            MetricAttributeTab::ResourceAttributes => "[Attrs ○ | Resource ● | Scope ○] ",
            MetricAttributeTab::Scope => "[Attrs ○ | Resource ○ | Scope ●] ",
        };

        let title = format!("{active_indicator}{tab_label} (r to switch)");
        render_json_tree(frame, area, &attrs, &mut self.json_state, &title);
    }
}

/// Metrics tab composing selector, table, detail viewer, and IR pipeline editor.
pub struct MetricsPanel {
    metric_selector: MetricSelector,
    selected_metric: Option<MetricNameInfo>,
    data_table: LogTable,
    metric_detail: MetricDetail,
    query_bar: QueryBar,
    pipeline_mode: bool,
    focus: Focus,
    show_detail: bool,
    show_group_selector: bool,
    group_selector: SelectorPopup,

    sparkline_data: BTreeMap<String, Vec<f64>>,
    pub pending_discovery: bool,
    pub pending_metric_query: Option<(String, MetricType, MetricFilters)>,
    pub pending_query: Option<String>,
}

impl MetricsPanel {
    pub fn new() -> Self {
        Self {
            metric_selector: MetricSelector::new(),
            selected_metric: None,
            data_table: LogTable::metrics(),
            metric_detail: MetricDetail::new(),
            query_bar: QueryBar::new(),
            pipeline_mode: false,
            focus: Focus::MetricList,
            show_detail: false,
            show_group_selector: false,
            group_selector: build_metric_group_selector(),

            sparkline_data: BTreeMap::new(),
            pending_discovery: true,
            pending_metric_query: None,
            pending_query: None,
        }
    }

    pub fn set_metric_names(&mut self, names: Vec<MetricNameInfo>) {
        self.metric_selector.set_items(names);
    }

    pub fn set_data(&mut self, batches: &[RecordBatch]) {
        self.data_table.set_data(batches);
        self.sparkline_data = extract_sparkline_data(batches);
    }

    pub fn set_error(&mut self, msg: String) {
        self.data_table.set_error(msg);
        self.sparkline_data.clear();
    }

    pub fn set_group_by(&mut self, group_by: LogGroupBy) {
        self.data_table.set_group_by(group_by);
    }
    pub fn take_pending_discovery(&mut self) -> bool {
        let val = self.pending_discovery;
        self.pending_discovery = false;
        val
    }

    pub fn take_pending_metric_query(&mut self) -> Option<(String, MetricType, MetricFilters)> {
        self.pending_metric_query.take()
    }

    pub fn take_pending_query(&mut self) -> Option<String> {
        self.pending_query.take()
    }

    pub fn has_pending(&self) -> bool {
        self.pending_discovery
            || self.pending_metric_query.is_some()
            || self.pending_query.is_some()
    }

    pub fn refresh(&mut self) {
        if self.pipeline_mode {
            self.pending_query = Some(self.query_bar.query().to_string());
        } else if let Some(ref metric) = self.selected_metric {
            self.pending_metric_query = Some((
                metric.name.clone(),
                metric.metric_type.clone(),
                MetricFilters::default(),
            ));
        } else {
            self.pending_discovery = true;
        }
    }
}
impl Component for MetricsPanel {
    fn handle_key_event(&mut self, key: KeyEvent) -> Option<Action> {
        if matches!(key.code, KeyCode::F(1) | KeyCode::F(2) | KeyCode::F(3)) {
            return None;
        }

        if self.show_group_selector {
            match self.group_selector.handle_key(key) {
                SelectorAction::Selected { id, .. } => {
                    self.set_group_by(metric_group_by_from_selector(&id));
                    self.show_group_selector = false;
                    self.group_selector.reset();
                    return Some(Action::None);
                }
                SelectorAction::Cancelled => {
                    self.show_group_selector = false;
                    self.group_selector.reset();
                    return Some(Action::None);
                }
                SelectorAction::None => return Some(Action::None),
            }
        }

        match self.focus {
            Focus::QueryBar => {
                match self.query_bar.handle_key(key) {
                    QueryBarAction::Execute => {
                        self.pending_query = Some(self.query_bar.query().to_string());
                    }
                    QueryBarAction::Blur => {
                        self.query_bar.focused = false;
                        self.pipeline_mode = false;
                        self.focus = if self.selected_metric.is_some() {
                            Focus::DataTable
                        } else {
                            Focus::MetricList
                        };
                    }
                    QueryBarAction::None => {}
                }
                Some(Action::None)
            }
            Focus::MetricList => match key.code {
                KeyCode::Up | KeyCode::Char('k') => {
                    self.metric_selector.scroll_up();
                    Some(Action::None)
                }
                KeyCode::Down | KeyCode::Char('j') => {
                    self.metric_selector.scroll_down();
                    Some(Action::None)
                }
                KeyCode::Enter => {
                    if let Some(metric) = self.metric_selector.selected_item().cloned() {
                        self.selected_metric = Some(metric.clone());
                        self.pending_metric_query =
                            Some((metric.name, metric.metric_type, MetricFilters::default()));
                        self.focus = Focus::DataTable;
                        self.pipeline_mode = false;
                        self.show_detail = false;
                    }
                    Some(Action::None)
                }
                KeyCode::Char('/') => {
                    self.pipeline_mode = true;
                    self.focus = Focus::QueryBar;
                    self.query_bar.focused = true;
                    Some(Action::None)
                }
                KeyCode::Esc => {
                    if self.metric_selector.filter_text.is_empty() {
                        None
                    } else {
                        self.metric_selector.clear_filter();
                        Some(Action::None)
                    }
                }
                KeyCode::Backspace => {
                    self.metric_selector.handle_backspace();
                    Some(Action::None)
                }
                KeyCode::Char('g') => {
                    self.show_group_selector = true;
                    self.group_selector.reset();
                    Some(Action::None)
                }
                KeyCode::Char(':') => Some(Action::None),
                KeyCode::Char(c) => {
                    self.metric_selector.handle_char(c);
                    Some(Action::None)
                }
                _ => None,
            },
            Focus::DataTable => match key.code {
                KeyCode::Up | KeyCode::Char('k') => {
                    self.data_table.scroll_up();
                    self.show_detail = false;
                    Some(Action::None)
                }
                KeyCode::Down | KeyCode::Char('j') => {
                    self.data_table.scroll_down();
                    self.show_detail = false;
                    Some(Action::None)
                }
                KeyCode::Enter => {
                    if self.data_table.groups.view_mode == LogViewMode::GroupSummary {
                        self.data_table.groups.enter();
                    } else {
                        self.show_detail = !self.show_detail;
                    }
                    Some(Action::None)
                }
                KeyCode::Esc => {
                    if self.show_detail {
                        self.show_detail = false;
                        return Some(Action::None);
                    }
                    if self.data_table.groups.exit() {
                        return Some(Action::None);
                    }
                    if self.data_table.groups.view_mode == LogViewMode::GroupSummary {
                        self.set_group_by(LogGroupBy::None);
                        return Some(Action::None);
                    }
                    self.selected_metric = None;
                    self.focus = Focus::MetricList;
                    Some(Action::None)
                }
                KeyCode::Char('g') => {
                    self.show_group_selector = true;
                    self.group_selector.reset();
                    Some(Action::None)
                }
                KeyCode::Char('r') => {
                    if self.show_detail {
                        self.metric_detail.cycle_attribute_tab();
                        Some(Action::None)
                    } else {
                        None
                    }
                }
                KeyCode::Char('/') => {
                    self.pipeline_mode = true;
                    self.focus = Focus::QueryBar;
                    self.query_bar.focused = true;
                    Some(Action::None)
                }
                KeyCode::Char(':') => {
                    if self.show_detail {
                        Some(Action::None)
                    } else {
                        None
                    }
                }
                _ => None,
            },
        }
    }

    fn update(&mut self, action: &Action, _state: &mut AppState) {
        if matches!(action, Action::Refresh) {
            self.refresh();
        }
    }

    fn render(&self, frame: &mut Frame, area: Rect, state: &AppState) {
        if self.pipeline_mode {
            let sparkline_height = if self.sparkline_data.is_empty() {
                Constraint::Length(3)
            } else {
                let rows = self.sparkline_data.len() as u16;
                Constraint::Min(rows.saturating_mul(3).max(10))
            };

            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Length(3), sparkline_height, Constraint::Min(0)])
                .split(area);

            self.query_bar
                .render_with_title(frame, chunks[0], Some(&state.time_range.label()));
            render_sparkline_panel(frame, chunks[1], &self.sparkline_data);

            let spinner = if state.loading {
                Some(state.spinner_char())
            } else {
                None
            };
            self.data_table.render_with_spinner(
                frame,
                chunks[2],
                self.focus == Focus::DataTable,
                spinner,
            );
            return;
        }

        if self.selected_metric.is_none() {
            self.metric_selector
                .render(frame, area, self.focus == Focus::MetricList);
            if self.show_group_selector {
                self.group_selector.render(frame, area);
            }
            return;
        }

        let sparkline_height = if self.sparkline_data.is_empty() {
            Constraint::Length(3)
        } else {
            let rows = self.sparkline_data.len() as u16;
            Constraint::Min(rows.saturating_mul(3).max(8))
        };
        let detail_height = if self.show_detail {
            Constraint::Length(10)
        } else {
            Constraint::Length(0)
        };

        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(3),
                sparkline_height,
                Constraint::Min(0),
                detail_height,
            ])
            .split(area);

        if let Some(metric) = &self.selected_metric {
            let desc = if metric.description.is_empty() {
                "(no description)"
            } else {
                metric.description.as_str()
            };
            let unit = if metric.unit.is_empty() {
                "-"
            } else {
                metric.unit.as_str()
            };

            let title = format!(
                " {} [{}] {} ({}) -- {} ",
                metric.name,
                metric.metric_type.badge(),
                metric.metric_type.label(),
                unit,
                desc
            );
            frame.render_widget(
                Block::default()
                    .title(title)
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(Color::DarkGray)),
                chunks[0],
            );
        }

        render_sparkline_panel(frame, chunks[1], &self.sparkline_data);

        let spinner = if state.loading {
            Some(state.spinner_char())
        } else {
            None
        };
        self.data_table.render_with_spinner(
            frame,
            chunks[2],
            self.focus == Focus::DataTable,
            spinner,
        );

        if self.show_group_selector {
            self.group_selector.render(frame, chunks[2]);
        }

        if self.show_detail {
            let (columns, values) = self
                .data_table
                .selected_row()
                .map(|(c, v)| (c.to_vec(), v.to_vec()))
                .unwrap_or_default();
            let mut detail_clone = MetricDetail {
                attribute_tab: self.metric_detail.attribute_tab.clone(),
                json_state: TreeState::default(),
            };
            detail_clone.render(frame, chunks[3], &columns, &values);
        }
    }
}

fn metric_type_color(metric_type: &MetricType) -> Color {
    match metric_type {
        MetricType::Gauge => Color::Cyan,
        MetricType::Sum => Color::Green,
        MetricType::Histogram => Color::Yellow,
        MetricType::ExponentialHistogram => Color::Magenta,
        MetricType::Summary => Color::Blue,
    }
}

fn build_metric_group_selector() -> SelectorPopup {
    let mut selector = SelectorPopup::new("Group Metrics By");
    selector.set_items(vec![
        SelectorItem {
            id: "none".to_string(),
            label: "None".to_string(),
            depth: 0,
            parent_id: None,
        },
        SelectorItem {
            id: "service".to_string(),
            label: "Service".to_string(),
            depth: 0,
            parent_id: None,
        },
        SelectorItem {
            id: "metric_type".to_string(),
            label: "Metric Type".to_string(),
            depth: 0,
            parent_id: None,
        },
        SelectorItem {
            id: "scope_name".to_string(),
            label: "Scope Name".to_string(),
            depth: 0,
            parent_id: None,
        },
    ]);
    selector
}

fn metric_group_by_from_selector(id: &str) -> LogGroupBy {
    match id {
        "service" => LogGroupBy::Service,
        "type" | "metric_type" => LogGroupBy::MetricType,
        "scope" | "scope_name" => LogGroupBy::ScopeName,
        _ => LogGroupBy::None,
    }
}

fn scope_json(columns: &[String], values: &[String]) -> serde_json::Value {
    let scope_name = string_column(columns, values, "scope_name")
        .map(serde_json::Value::String)
        .unwrap_or(serde_json::Value::Null);
    let scope_attributes = json_column(columns, values, "scope_attributes");
    serde_json::json!({
        "scope_name": scope_name,
        "scope_attributes": scope_attributes,
    })
}

fn string_column(columns: &[String], values: &[String], name: &str) -> Option<String> {
    let idx = columns.iter().position(|c| c == name)?;
    let raw = values.get(idx)?;
    if raw == "NULL" {
        None
    } else {
        Some(raw.clone())
    }
}

fn json_column(columns: &[String], values: &[String], name: &str) -> serde_json::Value {
    let Some(idx) = columns.iter().position(|c| c == name) else {
        return serde_json::Value::Null;
    };
    let Some(raw) = values.get(idx) else {
        return serde_json::Value::Null;
    };

    if raw == "NULL" || raw.trim().is_empty() {
        return serde_json::Value::Null;
    }

    serde_json::from_str::<serde_json::Value>(raw)
        .unwrap_or_else(|_| serde_json::Value::String(raw.clone()))
}

fn extract_sparkline_data(batches: &[RecordBatch]) -> BTreeMap<String, Vec<f64>> {
    let mut groups: BTreeMap<String, Vec<f64>> = BTreeMap::new();

    for batch in batches {
        let metric_names = batch
            .column_by_name("metric_name")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>());
        let values_col = batch.column_by_name("value");

        let metric_names = match metric_names {
            Some(m) => m,
            None => continue,
        };

        for i in 0..batch.num_rows() {
            let name = metric_names.value(i).to_string();
            let value = values_col.and_then(|v| extract_f64(v, i)).unwrap_or(0.0);
            groups.entry(name).or_default().push(value);
        }
    }

    for values in groups.values_mut() {
        values.reverse();
    }

    groups
}

fn render_sparkline_panel(frame: &mut Frame, area: Rect, data: &BTreeMap<String, Vec<f64>>) {
    let block = Block::default()
        .title(" Sparklines ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Blue));

    if data.is_empty() {
        let empty =
            Paragraph::new("No metric data -- run a query with metric_name + metric_value columns")
                .style(Style::default().fg(Color::DarkGray))
                .block(block);
        frame.render_widget(empty, area);
        return;
    }

    let inner = block.inner(area);
    frame.render_widget(block, area);

    if inner.height < 2 {
        return;
    }

    let metrics: Vec<(&String, &Vec<f64>)> = data.iter().collect();
    let rows_per_metric = (inner.height as usize / metrics.len()).max(1);
    let constraints: Vec<Constraint> = metrics
        .iter()
        .map(|_| Constraint::Length(rows_per_metric as u16))
        .collect();

    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints(constraints)
        .split(inner);

    for (i, (name, values)) in metrics.iter().enumerate() {
        if i >= rows.len() {
            break;
        }
        let color = SPARKLINE_COLORS[i % SPARKLINE_COLORS.len()];
        let scaled = scale_to_u64(values);
        let sparkline = ratatui::widgets::Sparkline::default()
            .data(&scaled)
            .style(Style::default().fg(color))
            .block(Block::default().title(name.as_str()));
        frame.render_widget(sparkline, rows[i]);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Float64Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyEventState, KeyModifiers};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    use super::*;
    use crate::tui::state::AppState;
    use crate::tui::test_helpers::assert_buffer_contains;

    fn press(code: KeyCode) -> KeyEvent {
        KeyEvent {
            code,
            modifiers: KeyModifiers::NONE,
            kind: KeyEventKind::Press,
            state: KeyEventState::NONE,
        }
    }

    fn make_state() -> AppState {
        AppState::new(
            "http://localhost:3000".into(),
            "http://localhost:50053".into(),
            std::time::Duration::from_secs(5),
        )
    }

    fn make_metric_batches() -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("metric_name", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
            Field::new("service_name", DataType::Utf8, false),
            Field::new("scope_name", DataType::Utf8, false),
            Field::new("metric_type", DataType::Utf8, false),
            Field::new("attributes", DataType::Utf8, false),
            Field::new("resource_attributes", DataType::Utf8, false),
            Field::new("scope_attributes", DataType::Utf8, false),
        ]));
        vec![
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![100, 200, 300, 400, 500, 600])),
                    Arc::new(StringArray::from(vec![
                        "cpu_usage",
                        "cpu_usage",
                        "cpu_usage",
                        "memory_mb",
                        "memory_mb",
                        "memory_mb",
                    ])),
                    Arc::new(Float64Array::from(vec![
                        10.0, 25.0, 40.0, 512.0, 520.0, 530.0,
                    ])),
                    Arc::new(StringArray::from(vec![
                        "checkout", "checkout", "checkout", "worker", "worker", "worker",
                    ])),
                    Arc::new(StringArray::from(vec![
                        "runtime", "runtime", "runtime", "runtime", "runtime", "runtime",
                    ])),
                    Arc::new(StringArray::from(vec![
                        "gauge", "gauge", "gauge", "gauge", "gauge", "gauge",
                    ])),
                    Arc::new(StringArray::from(vec![
                        "{\"k\":1}",
                        "{\"k\":2}",
                        "{\"k\":3}",
                        "{\"k\":4}",
                        "{\"k\":5}",
                        "{\"k\":6}",
                    ])),
                    Arc::new(StringArray::from(vec![
                        "{\"service.name\":\"checkout\"}",
                        "{\"service.name\":\"checkout\"}",
                        "{\"service.name\":\"checkout\"}",
                        "{\"service.name\":\"worker\"}",
                        "{\"service.name\":\"worker\"}",
                        "{\"service.name\":\"worker\"}",
                    ])),
                    Arc::new(StringArray::from(vec![
                        "{\"scope.version\":\"1.0\"}",
                        "{\"scope.version\":\"1.0\"}",
                        "{\"scope.version\":\"1.0\"}",
                        "{\"scope.version\":\"1.0\"}",
                        "{\"scope.version\":\"1.0\"}",
                        "{\"scope.version\":\"1.0\"}",
                    ])),
                ],
            )
            .unwrap(),
        ]
    }

    fn metric(name: &str, metric_type: MetricType) -> MetricNameInfo {
        MetricNameInfo {
            name: name.to_string(),
            description: "desc".to_string(),
            unit: "ms".to_string(),
            metric_type,
        }
    }

    #[test]
    fn new_panel_starts_with_discovery_pending() {
        let panel = MetricsPanel::new();
        assert_eq!(panel.focus, Focus::MetricList);
        assert!(panel.pending_discovery);
        assert!(panel.pending_metric_query.is_none());
        assert!(panel.pending_query.is_none());
    }

    #[test]
    fn slash_focuses_query_bar() {
        let mut panel = MetricsPanel::new();
        let action = panel.handle_key_event(press(KeyCode::Char('/')));
        assert_eq!(panel.focus, Focus::QueryBar);
        assert!(panel.query_bar.focused);
        assert!(panel.pipeline_mode);
        assert_eq!(action, Some(Action::None));
    }

    #[test]
    fn esc_from_query_bar_returns_to_metric_list_or_table() {
        let mut panel = MetricsPanel::new();
        panel.focus = Focus::QueryBar;
        panel.query_bar.focused = true;
        panel.pipeline_mode = true;
        panel.handle_key_event(press(KeyCode::Esc));
        assert_eq!(panel.focus, Focus::MetricList);
        assert!(!panel.query_bar.focused);
        assert!(!panel.pipeline_mode);

        panel.selected_metric = Some(metric("cpu_usage", MetricType::Gauge));
        panel.focus = Focus::QueryBar;
        panel.query_bar.focused = true;
        panel.pipeline_mode = true;
        panel.handle_key_event(press(KeyCode::Esc));
        assert_eq!(panel.focus, Focus::DataTable);
    }

    #[test]
    fn enter_in_query_bar_queues_query() {
        let mut panel = MetricsPanel::new();
        panel.pending_query = None;
        panel.focus = Focus::QueryBar;
        panel.query_bar.focused = true;
        panel.handle_key_event(press(KeyCode::Enter));
        assert!(panel.pending_query.is_some());
    }

    #[test]
    fn enter_on_metric_selector_queues_metric_query() {
        let mut panel = MetricsPanel::new();
        panel.set_metric_names(vec![metric("cpu_usage", MetricType::Gauge)]);
        panel.handle_key_event(press(KeyCode::Enter));
        assert!(panel.pending_metric_query.is_some());
        assert_eq!(panel.focus, Focus::DataTable);
        assert!(panel.selected_metric.is_some());
    }

    #[test]
    fn arrow_keys_scroll_table() {
        let mut panel = MetricsPanel::new();
        panel.selected_metric = Some(metric("cpu_usage", MetricType::Gauge));
        panel.focus = Focus::DataTable;
        panel.set_data(&make_metric_batches());
        assert_eq!(panel.data_table.groups.table_state.selected(), Some(0));

        panel.handle_key_event(press(KeyCode::Down));
        assert_eq!(panel.data_table.groups.table_state.selected(), Some(1));

        panel.handle_key_event(press(KeyCode::Up));
        assert_eq!(panel.data_table.groups.table_state.selected(), Some(0));
    }

    #[test]
    fn g_key_opens_group_selector() {
        let mut panel = MetricsPanel::new();
        panel.selected_metric = Some(metric("cpu_usage", MetricType::Gauge));
        panel.focus = Focus::DataTable;
        panel.handle_key_event(press(KeyCode::Char('g')));
        assert!(panel.show_group_selector);
    }

    #[test]
    fn enter_toggles_detail_in_data_table() {
        let mut panel = MetricsPanel::new();
        panel.selected_metric = Some(metric("cpu_usage", MetricType::Gauge));
        panel.focus = Focus::DataTable;
        panel.set_data(&make_metric_batches());
        assert!(!panel.show_detail);
        panel.handle_key_event(press(KeyCode::Enter));
        assert!(panel.show_detail);
    }

    #[test]
    fn r_key_cycles_detail_tabs() {
        let mut panel = MetricsPanel::new();
        panel.selected_metric = Some(metric("cpu_usage", MetricType::Gauge));
        panel.focus = Focus::DataTable;
        panel.show_detail = true;
        panel.set_data(&make_metric_batches());
        assert_eq!(
            panel.metric_detail.attribute_tab,
            MetricAttributeTab::MetricAttributes
        );
        panel.handle_key_event(press(KeyCode::Char('r')));
        assert_eq!(
            panel.metric_detail.attribute_tab,
            MetricAttributeTab::ResourceAttributes
        );
    }

    #[test]
    fn esc_from_detail_closes_it() {
        let mut panel = MetricsPanel::new();
        panel.selected_metric = Some(metric("cpu_usage", MetricType::Gauge));
        panel.focus = Focus::DataTable;
        panel.show_detail = true;
        panel.handle_key_event(press(KeyCode::Esc));
        assert!(!panel.show_detail);
    }

    #[test]
    fn f1_f2_f3_keys_are_not_handled() {
        let mut panel = MetricsPanel::new();
        assert!(panel.handle_key_event(press(KeyCode::F(1))).is_none());
        assert!(panel.handle_key_event(press(KeyCode::F(2))).is_none());
        assert!(panel.handle_key_event(press(KeyCode::F(3))).is_none());
    }

    #[test]
    fn colon_key_consumed_in_metric_selector() {
        let mut panel = MetricsPanel::new();
        let action = panel.handle_key_event(press(KeyCode::Char(':')));
        assert_eq!(action, Some(Action::None));
    }

    #[test]
    fn typing_filters_metric_list() {
        let mut panel = MetricsPanel::new();
        panel.set_metric_names(vec![
            metric("cpu_usage", MetricType::Gauge),
            metric("memory_usage", MetricType::Gauge),
        ]);
        assert_eq!(panel.metric_selector.filtered_items().len(), 2);
        panel.handle_key_event(press(KeyCode::Char('c')));
        panel.handle_key_event(press(KeyCode::Char('p')));
        assert_eq!(panel.metric_selector.filtered_items().len(), 1);
    }

    #[test]
    fn metric_detail_cycles_tabs() {
        let mut detail = MetricDetail::new();
        assert_eq!(detail.attribute_tab, MetricAttributeTab::MetricAttributes);
        detail.cycle_attribute_tab();
        assert_eq!(detail.attribute_tab, MetricAttributeTab::ResourceAttributes);
        detail.cycle_attribute_tab();
        assert_eq!(detail.attribute_tab, MetricAttributeTab::Scope);
        detail.cycle_attribute_tab();
        assert_eq!(detail.attribute_tab, MetricAttributeTab::MetricAttributes);
    }

    #[test]
    fn set_data_populates_sparkline_groups() {
        let mut panel = MetricsPanel::new();
        panel.set_data(&make_metric_batches());
        assert_eq!(panel.sparkline_data.len(), 2);
        assert!(panel.sparkline_data.contains_key("cpu_usage"));
        assert!(panel.sparkline_data.contains_key("memory_mb"));
    }

    #[test]
    fn set_error_clears_sparklines() {
        let mut panel = MetricsPanel::new();
        panel.set_data(&make_metric_batches());
        assert!(!panel.sparkline_data.is_empty());
        panel.set_error("timeout".into());
        assert!(panel.sparkline_data.is_empty());
    }

    #[test]
    fn refresh_requeues_query() {
        let mut panel = MetricsPanel::new();
        panel.pending_discovery = false;
        panel.refresh();
        assert!(panel.pending_discovery);
    }

    #[test]
    fn take_pending_clears() {
        let mut panel = MetricsPanel::new();
        assert!(panel.take_pending_discovery());
        assert!(!panel.pending_discovery);
    }

    #[test]
    fn update_refresh_action() {
        let mut panel = MetricsPanel::new();
        panel.pending_discovery = false;
        let mut state = make_state();
        panel.update(&Action::Refresh, &mut state);
        assert!(panel.pending_discovery);
    }

    #[test]
    fn unhandled_keys_in_table_bubble_up() {
        let mut panel = MetricsPanel::new();
        panel.selected_metric = Some(metric("cpu_usage", MetricType::Gauge));
        panel.focus = Focus::DataTable;
        let action = panel.handle_key_event(press(KeyCode::Char('q')));
        assert!(action.is_none());
    }

    #[test]
    fn renders_metric_selector() {
        let mut terminal = Terminal::new(TestBackend::new(100, 20)).unwrap();
        let mut panel = MetricsPanel::new();
        panel.set_metric_names(vec![metric("cpu_usage", MetricType::Gauge)]);
        let state = make_state();
        terminal
            .draw(|frame| panel.render(frame, frame.area(), &state))
            .unwrap();
        assert_buffer_contains(&terminal, "Metrics");
        assert_buffer_contains(&terminal, "cpu_usage");
    }

    #[test]
    fn renders_with_data() {
        let mut terminal = Terminal::new(TestBackend::new(100, 30)).unwrap();
        let mut panel = MetricsPanel::new();
        panel.selected_metric = Some(metric("cpu_usage", MetricType::Gauge));
        panel.focus = Focus::DataTable;
        panel.set_data(&make_metric_batches());
        let state = make_state();
        terminal
            .draw(|frame| panel.render(frame, frame.area(), &state))
            .unwrap();
        assert_buffer_contains(&terminal, "cpu_usage");
        assert_buffer_contains(&terminal, "memory_mb");
    }

    #[test]
    fn renders_error_state() {
        let mut terminal = Terminal::new(TestBackend::new(80, 15)).unwrap();
        let mut panel = MetricsPanel::new();
        panel.selected_metric = Some(metric("cpu_usage", MetricType::Gauge));
        panel.focus = Focus::DataTable;
        panel.set_error("table not found".into());
        let state = make_state();
        terminal
            .draw(|frame| panel.render(frame, frame.area(), &state))
            .unwrap();
        assert_buffer_contains(&terminal, "Query failed: table not found");
    }

    #[test]
    fn extract_sparkline_data_reverses_values() {
        let batches = make_metric_batches();
        let data = extract_sparkline_data(&batches);
        let cpu = &data["cpu_usage"];
        assert_eq!(cpu, &[40.0, 25.0, 10.0]);
    }

    #[test]
    fn renders_no_metrics_found_when_list_is_empty() {
        let mut terminal = Terminal::new(TestBackend::new(100, 20)).unwrap();
        let panel = MetricsPanel::new();
        let state = make_state();
        terminal
            .draw(|frame| panel.render(frame, frame.area(), &state))
            .unwrap();
        assert_buffer_contains(&terminal, "No metrics found");
    }
}
