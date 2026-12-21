//! Shared selection, drill-in and distribution chart for signal tables.
use ratatui::{
    Frame,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph, TableState},
};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ViewMode {
    #[default]
    Flat,
    GroupSummary,
    DrillIn {
        group_key: String,
    },
}

#[derive(Debug, Clone)]
pub struct Group<T> {
    pub key: String,
    pub indices: Vec<usize>,
    pub stats: T,
}

#[derive(Default)]
pub struct GroupableTable<T> {
    pub view_mode: ViewMode,
    pub group_summaries: Vec<Group<T>>,
    pub group_table_state: TableState,
    pub table_state: TableState,
}

fn clamp(state: &mut TableState, len: usize) {
    state.select(
        len.checked_sub(1)
            .map(|last| state.selected().unwrap_or_default().min(last)),
    );
}

impl<T> GroupableTable<T> {
    pub fn visible_count(&self, total: usize) -> usize {
        match &self.view_mode {
            ViewMode::Flat => total,
            ViewMode::GroupSummary => self.group_summaries.len(),
            ViewMode::DrillIn { .. } => self.current_indices().len(),
        }
    }

    fn current_indices(&self) -> &[usize] {
        self.group_table_state
            .selected()
            .and_then(|i| self.group_summaries.get(i))
            .map(|g| g.indices.as_slice())
            .unwrap_or_default()
    }

    pub fn selected_row(&self) -> Option<usize> {
        let selected = self.table_state.selected()?;
        match self.view_mode {
            ViewMode::Flat => Some(selected),
            ViewMode::GroupSummary => None,
            ViewMode::DrillIn { .. } => self.current_indices().get(selected).copied(),
        }
    }

    pub fn visible_rows<'a, R>(&'a self, rows: &'a [R]) -> impl Iterator<Item = &'a R> {
        let indices = self.current_indices();
        (0..self.visible_count(rows.len())).filter_map(move |i| match self.view_mode {
            ViewMode::Flat => rows.get(i),
            ViewMode::DrillIn { .. } => rows.get(*indices.get(i)?),
            ViewMode::GroupSummary => None,
        })
    }

    pub fn rebuild(&mut self, len: usize, groups: Option<Vec<Group<T>>>) {
        let Some(groups) = groups else {
            self.group_summaries.clear();
            self.group_table_state.select(None);
            self.view_mode = ViewMode::Flat;
            clamp(&mut self.table_state, len);
            return;
        };
        self.group_summaries = groups;
        clamp(&mut self.group_table_state, self.group_summaries.len());
        if let ViewMode::DrillIn { group_key } = &self.view_mode
            && let Some((index, group)) = self
                .group_summaries
                .iter()
                .enumerate()
                .find(|(_, g)| &g.key == group_key)
        {
            self.group_table_state.select(Some(index));
            clamp(&mut self.table_state, group.indices.len());
        } else {
            self.view_mode = ViewMode::GroupSummary;
            self.table_state.select(None);
        }
    }

    pub fn scroll(&mut self, len: usize, step: fn(usize, usize) -> usize) {
        if len == 0 {
            return;
        }
        let state = if self.view_mode == ViewMode::GroupSummary {
            &mut self.group_table_state
        } else {
            &mut self.table_state
        };
        state.select(Some(step(state.selected().unwrap_or_default(), len)));
    }

    pub fn enter(&mut self) -> bool {
        if self.view_mode == ViewMode::GroupSummary
            && let Some(group) = self
                .group_table_state
                .selected()
                .and_then(|i| self.group_summaries.get(i))
        {
            self.view_mode = ViewMode::DrillIn {
                group_key: group.key.clone(),
            };
            self.table_state.select(Some(0));
            return true;
        }
        false
    }

    pub fn exit(&mut self) -> bool {
        if matches!(self.view_mode, ViewMode::DrillIn { .. }) {
            self.view_mode = ViewMode::GroupSummary;
            return true;
        }
        false
    }

    pub fn distribution(&self, frame: &mut Frame, area: Rect, block: Block) -> Rect {
        let inner = block.inner(area);
        frame.render_widget(block, area);

        let bar_height = (self.group_summaries.len() as u16)
            .saturating_add(2)
            .clamp(4, 8);
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Length(bar_height), Constraint::Min(6)])
            .split(inner);

        let bar_block = Block::default()
            .title(" Distribution ")
            .borders(Borders::ALL);
        let bar_inner = bar_block.inner(chunks[0]);
        frame.render_widget(bar_block, chunks[0]);

        if self.group_summaries.is_empty() {
            frame.render_widget(Paragraph::new("No groups"), bar_inner);
        } else {
            let palette = [
                Color::Cyan,
                Color::Green,
                Color::Yellow,
                Color::Magenta,
                Color::Blue,
                Color::Red,
            ];
            let max_count = self
                .group_summaries
                .iter()
                .map(|g| g.indices.len())
                .max()
                .unwrap_or(1);
            let label_space = 24usize;
            let max_bar_width = usize::from(bar_inner.width)
                .saturating_sub(label_space)
                .max(1);

            let lines: Vec<Line> = self
                .group_summaries
                .iter()
                .enumerate()
                .take(usize::from(bar_inner.height))
                .map(|(idx, group)| {
                    let color = palette[idx % palette.len()];
                    let ratio = if max_count == 0 {
                        0.0
                    } else {
                        group.indices.len() as f64 / max_count as f64
                    };
                    let bar_len = ((ratio * max_bar_width as f64).round() as usize).max(1);
                    let bar = "█".repeat(bar_len);
                    Line::from(vec![
                        Span::styled(bar, Style::default().fg(color)),
                        Span::raw(format!(" {} ({})", group.key, group.indices.len())),
                    ])
                })
                .collect();

            frame.render_widget(Paragraph::new(lines), bar_inner);
        }

        chunks[1]
    }
}

pub fn summarize<T, R>(
    rows: &[R],
    key: impl Fn(&R) -> String,
    stats: impl Fn(&[usize]) -> T,
) -> Vec<Group<T>> {
    let mut grouped = std::collections::BTreeMap::<String, Vec<usize>>::new();
    for (index, row) in rows.iter().enumerate() {
        let mut name = key(row);
        if name.trim().is_empty() {
            name = "(unknown)".to_owned();
        }
        grouped.entry(name).or_default().push(index);
    }
    grouped
        .into_iter()
        .map(|(key, indices)| Group {
            key,
            stats: stats(&indices),
            indices,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refresh_tracks_the_drilled_key_and_returns_to_summary_if_it_disappears() {
        let mut table = GroupableTable::default();
        let groups = |rows: &[&str]| summarize(rows, |s| s.to_string(), |_| ());
        table.rebuild(2, Some(groups(&["b", "b"])));
        assert!(table.enter());
        table.scroll(2, super::super::next);
        table.rebuild(2, Some(groups(&["a", "b"])));
        assert_eq!(table.selected_row(), Some(1));
        table.rebuild(1, Some(groups(&["a"])));
        assert_eq!(table.view_mode, ViewMode::GroupSummary);
        assert_eq!(table.selected_row(), None);
    }
}
