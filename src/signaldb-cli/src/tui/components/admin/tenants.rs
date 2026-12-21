//! Tenant CRUD sub-tab for the Admin panel.

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table};

use super::{CrudListPanel, Mutation, View};

/// Tenant list sub-tab with CRUD operations.
pub struct TenantsPanel {
    pub(super) list: CrudListPanel<2>,
}
impl TenantsPanel {
    pub fn new() -> Self {
        Self {
            list: CrudListPanel::new(["tenant-id", "Tenant Name"]),
        }
    }

    pub fn set_data(&mut self, items: Vec<serde_json::Value>) {
        self.list.set_data(items)
    }

    pub fn selected_tenant(&self) -> Option<&serde_json::Value> {
        self.list.items.get(self.list.selected)
    }

    pub fn selected_tenant_id(&self) -> Option<String> {
        self.selected_tenant()
            .and_then(|t| t.get("id").and_then(|v| v.as_str()).map(|s| s.to_string()))
    }

    /// Request deletion of the selected tenant (caller shows confirm dialog).
    pub(super) fn deletion(&self) -> Option<(String, Mutation)> {
        if self.list.editing() {
            return None;
        }
        let id = self.selected_tenant_id()?;
        Some((id.clone(), Mutation::DeleteTenant { id }))
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> bool {
        let handled = self.list.handle_key(key, true, |list| {
            let [id, name] = list.fields.each_ref().map(|f| f.text().to_owned());
            if id.is_empty() || name.is_empty() {
                return None;
            }
            Some(if list.view == View::Create {
                Mutation::CreateTenant { id, name }
            } else {
                Mutation::UpdateTenant { id, name }
            })
        });
        if handled {
            return true;
        }
        match key.code {
            KeyCode::Enter => {
                if !self.list.items.is_empty() {
                    self.list.view = View::Detail(self.list.selected);
                }
                true
            }
            KeyCode::Char('e') => {
                if let Some(tenant) = self.selected_tenant() {
                    let id = tenant
                        .get("id")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string();
                    let name = tenant
                        .get("name")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string();
                    self.list.fields[0].set_text(&id);
                    self.list.fields[1].set_text(&name);
                    self.list.view = View::Edit(self.list.selected);
                    self.list.focus = 1;
                }
                true
            }
            _ => false,
        }
    }

    pub fn render(&self, frame: &mut Frame, area: Rect) {
        let chunks = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
            .split(area);

        self.render_list(frame, chunks[0]);
        self.render_right_pane(frame, chunks[1]);
    }

    fn render_list(&self, frame: &mut Frame, area: Rect) {
        let header = Row::new(vec![
            Cell::from("ID").style(Style::default().add_modifier(Modifier::BOLD)),
            Cell::from("Name").style(Style::default().add_modifier(Modifier::BOLD)),
            Cell::from("Default Dataset").style(Style::default().add_modifier(Modifier::BOLD)),
        ])
        .height(1);

        let rows: Vec<Row> = self
            .list
            .items
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let id = t.get("id").and_then(|v| v.as_str()).unwrap_or("-");
                let name = t.get("name").and_then(|v| v.as_str()).unwrap_or("-");
                let default_ds = t
                    .get("default_dataset")
                    .and_then(|v| v.as_str())
                    .unwrap_or("-");

                let style = if i == self.list.selected {
                    Style::default()
                        .fg(Color::Black)
                        .bg(Color::Cyan)
                        .add_modifier(Modifier::BOLD)
                } else {
                    Style::default()
                };

                Row::new(vec![
                    Cell::from(id.to_string()),
                    Cell::from(name.to_string()),
                    Cell::from(default_ds.to_string()),
                ])
                .style(style)
            })
            .collect();

        let table = Table::new(
            rows,
            [
                Constraint::Percentage(30),
                Constraint::Percentage(40),
                Constraint::Percentage(30),
            ],
        )
        .header(header)
        .block(
            Block::default()
                .title(" Tenants (c: create, e: edit, d: delete) ")
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Cyan)),
        );

        frame.render_widget(table, area);
    }

    fn render_right_pane(&self, frame: &mut Frame, area: Rect) {
        match &self.list.view {
            View::Empty => {
                let msg = Paragraph::new("Select a tenant or press 'c' to create")
                    .style(Style::default().fg(Color::DarkGray))
                    .block(
                        Block::default()
                            .title(" Detail ")
                            .borders(Borders::ALL)
                            .border_style(Style::default().fg(Color::DarkGray)),
                    );
                frame.render_widget(msg, area);
            }
            View::Detail(idx) => {
                if let Some(tenant) = self.list.items.get(*idx) {
                    let id = tenant.get("id").and_then(|v| v.as_str()).unwrap_or("-");
                    let name = tenant.get("name").and_then(|v| v.as_str()).unwrap_or("-");
                    let default_ds = tenant
                        .get("default_dataset")
                        .and_then(|v| v.as_str())
                        .unwrap_or("-");

                    let detail = format!(
                        "ID:              {id}\nName:            {name}\nDefault Dataset: {default_ds}"
                    );
                    let widget = Paragraph::new(detail)
                        .style(Style::default().fg(Color::White))
                        .block(
                            Block::default()
                                .title(" Tenant Detail ")
                                .borders(Borders::ALL)
                                .border_style(Style::default().fg(Color::Green)),
                        );
                    frame.render_widget(widget, area);
                }
            }
            View::Create | View::Edit(_) => {
                let title = if matches!(self.list.view, View::Create) {
                    " Create Tenant (Tab: next field, Enter: submit, Esc: cancel) "
                } else {
                    " Edit Tenant (Tab: next field, Enter: submit, Esc: cancel) "
                };

                let block = Block::default()
                    .title(title)
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(Color::Yellow));

                let inner = block.inner(area);
                frame.render_widget(block, area);

                let form_chunks = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints([
                        Constraint::Length(3),
                        Constraint::Length(3),
                        Constraint::Min(0),
                    ])
                    .split(inner);

                let id_editable = matches!(self.list.view, View::Create);
                self.list.fields[0].render(
                    frame,
                    form_chunks[0],
                    "ID",
                    self.list.focus == 0 && id_editable,
                );
                self.list.fields[1].render(frame, form_chunks[1], "Name", self.list.focus == 1);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyEventState, KeyModifiers};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    use super::*;

    fn press(code: KeyCode) -> KeyEvent {
        KeyEvent {
            code,
            modifiers: KeyModifiers::NONE,
            kind: KeyEventKind::Press,
            state: KeyEventState::NONE,
        }
    }

    fn sample_tenants() -> Vec<serde_json::Value> {
        vec![
            serde_json::json!({"id": "acme", "name": "Acme Corp", "default_dataset": "production"}),
            serde_json::json!({"id": "globex", "name": "Globex Inc", "default_dataset": "staging"}),
        ]
    }

    #[test]
    fn new_panel_is_empty() {
        let panel = TenantsPanel::new();
        assert!(panel.list.items.is_empty());
        assert_eq!(panel.list.selected, 0);
        assert_eq!(panel.list.view, View::Empty);
    }

    #[test]
    fn set_data_updates_tenants() {
        let mut panel = TenantsPanel::new();
        panel.set_data(sample_tenants());
        assert_eq!(panel.list.items.len(), 2);
    }

    #[test]
    fn set_data_clamps_selection() {
        let mut panel = TenantsPanel::new();
        panel.list.selected = 5;
        panel.set_data(sample_tenants());
        assert_eq!(panel.list.selected, 1);
    }

    #[test]
    fn arrow_keys_navigate() {
        let mut panel = TenantsPanel::new();
        panel.set_data(sample_tenants());
        assert_eq!(panel.list.selected, 0);

        panel.handle_key(press(KeyCode::Down));
        assert_eq!(panel.list.selected, 1);

        panel.handle_key(press(KeyCode::Down));
        assert_eq!(panel.list.selected, 1); // Clamped

        panel.handle_key(press(KeyCode::Up));
        assert_eq!(panel.list.selected, 0);

        panel.handle_key(press(KeyCode::Up));
        assert_eq!(panel.list.selected, 0); // Clamped
    }

    #[test]
    fn enter_shows_detail() {
        let mut panel = TenantsPanel::new();
        panel.set_data(sample_tenants());
        panel.handle_key(press(KeyCode::Enter));
        assert_eq!(panel.list.view, View::Detail(0));
    }

    #[test]
    fn c_opens_create_form() {
        let mut panel = TenantsPanel::new();
        panel.handle_key(press(KeyCode::Char('c')));
        assert_eq!(panel.list.view, View::Create);
    }

    #[test]
    fn e_opens_edit_form() {
        let mut panel = TenantsPanel::new();
        panel.set_data(sample_tenants());
        panel.handle_key(press(KeyCode::Char('e')));
        assert!(matches!(panel.list.view, View::Edit(0)));
        assert_eq!(panel.list.fields[0].text(), "acme");
        assert_eq!(panel.list.fields[1].text(), "Acme Corp");
    }

    #[test]
    fn create_form_submit() {
        let mut panel = TenantsPanel::new();
        panel.handle_key(press(KeyCode::Char('c')));

        // Type ID
        for c in "test-id".chars() {
            panel.handle_key(press(KeyCode::Char(c)));
        }
        // Tab to name
        panel.handle_key(press(KeyCode::Tab));
        // Type name
        for c in "Test Name".chars() {
            panel.handle_key(press(KeyCode::Char(c)));
        }
        panel.handle_key(press(KeyCode::Enter));

        assert!(panel.list.pending_action.is_some());
        if let Some(Mutation::CreateTenant { id, name }) = &panel.list.pending_action {
            assert_eq!(id, "test-id");
            assert_eq!(name, "Test Name");
        } else {
            panic!("Expected Create action");
        }
    }

    #[test]
    fn esc_cancels_form() {
        let mut panel = TenantsPanel::new();
        panel.handle_key(press(KeyCode::Char('c')));
        panel.handle_key(press(KeyCode::Esc));
        assert_eq!(panel.list.view, View::Empty);
    }

    #[test]
    fn selected_tenant_id_returns_id() {
        let mut panel = TenantsPanel::new();
        panel.set_data(sample_tenants());
        assert_eq!(panel.selected_tenant_id(), Some("acme".to_string()));
    }

    #[test]
    fn render_empty_list() {
        let mut terminal = Terminal::new(TestBackend::new(100, 15)).unwrap();
        let panel = TenantsPanel::new();
        terminal
            .draw(|frame| panel.render(frame, frame.area()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        assert!(content.contains("Tenants"));
        assert!(content.contains("Detail"));
    }

    #[test]
    fn render_with_data() {
        let mut terminal = Terminal::new(TestBackend::new(100, 15)).unwrap();
        let mut panel = TenantsPanel::new();
        panel.set_data(sample_tenants());
        terminal
            .draw(|frame| panel.render(frame, frame.area()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        assert!(content.contains("acme"));
        assert!(content.contains("Globex"));
    }

    #[test]
    fn snapshot_tenants_list() {
        let mut terminal = Terminal::new(TestBackend::new(100, 15)).unwrap();
        let mut panel = TenantsPanel::new();
        panel.set_data(sample_tenants());
        terminal
            .draw(|frame| panel.render(frame, frame.area()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        insta::assert_snapshot!("tenants_list", content);
    }

    #[test]
    fn snapshot_tenant_detail() {
        let mut terminal = Terminal::new(TestBackend::new(100, 15)).unwrap();
        let mut panel = TenantsPanel::new();
        panel.set_data(sample_tenants());
        panel.list.view = View::Detail(0);
        terminal
            .draw(|frame| panel.render(frame, frame.area()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        insta::assert_snapshot!("tenant_detail", content);
    }

    #[test]
    fn snapshot_tenant_create_form() {
        let mut terminal = Terminal::new(TestBackend::new(100, 15)).unwrap();
        let mut panel = TenantsPanel::new();
        panel.list.view = View::Create;
        terminal
            .draw(|frame| panel.render(frame, frame.area()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        insta::assert_snapshot!("tenant_create_form", content);
    }
}
