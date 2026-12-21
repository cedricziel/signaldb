//! API key CRUD sub-tab for the Admin panel.

use crossterm::event::KeyEvent;
use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table};

use super::{CrudListPanel, Mutation};

/// Mask an API key for display: `sk-****-{last4}`.
pub fn mask_api_key(key: &str) -> String {
    if key.len() <= 4 {
        return "sk-****".to_string();
    }
    let last4 = &key[key.len() - 4..];
    format!("sk-****-{last4}")
}

/// Split a space/comma-separated scope entry into distinct scopes.
pub fn parse_scopes(input: &str) -> Vec<String> {
    input
        .split(|c: char| c.is_whitespace() || c == ',')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// API key list sub-tab with create/revoke operations.
pub struct ApiKeysPanel {
    pub(super) list: CrudListPanel<3>,
}
impl ApiKeysPanel {
    pub fn new() -> Self {
        Self {
            list: CrudListPanel::new([
                "Key name",
                "traces:write logs:write metrics:write profiles:write schema:read schema:write processors:read processors:write evals:read evals:write",
                "optional dataset",
            ]),
        }
    }

    pub fn set_data(&mut self, items: Vec<serde_json::Value>) {
        self.list.set_data(items)
    }

    pub fn set_tenant(&mut self, tenant_id: Option<String>) {
        self.list.set_tenant(tenant_id)
    }

    pub fn selected_key_name(&self) -> Option<String> {
        self.list.items.get(self.list.selected).and_then(|k| {
            k.get("name")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
    }

    fn selected_key_id(&self) -> Option<String> {
        self.list.items.get(self.list.selected).and_then(|k| {
            k.get("id")
                .or_else(|| k.get("key_id"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
    }

    /// Request revocation of selected key (caller shows confirm dialog).
    pub(super) fn deletion(&self) -> Option<(String, Mutation)> {
        if self.list.editing() {
            return None;
        }
        Some((
            self.selected_key_name()?,
            Mutation::RevokeKey {
                tenant_id: self.list.tenant_id.clone()?,
                key_id: self.selected_key_id()?,
            },
        ))
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> bool {
        self.list
            .handle_key(key, self.list.tenant_id.is_some(), |list| {
                let name = list.fields[0].text().to_owned();
                let scopes = parse_scopes(list.fields[1].text());
                let dataset = list.fields[2].text().trim();
                if name.is_empty() || scopes.is_empty() {
                    return None;
                }
                Some(Mutation::CreateKey {
                    tenant_id: list.tenant_id.clone()?,
                    name,
                    scopes,
                    dataset_id: (!dataset.is_empty()).then(|| dataset.to_owned()),
                })
            })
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
        let tenant_label = self.list.tenant_id.as_deref().unwrap_or("none");

        let header = Row::new(vec![
            Cell::from("Name").style(Style::default().add_modifier(Modifier::BOLD)),
            Cell::from("Key").style(Style::default().add_modifier(Modifier::BOLD)),
            Cell::from("Scopes").style(Style::default().add_modifier(Modifier::BOLD)),
            Cell::from("Created").style(Style::default().add_modifier(Modifier::BOLD)),
        ])
        .height(1);

        let rows: Vec<Row> = self
            .list
            .items
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let name = k.get("name").and_then(|v| v.as_str()).unwrap_or("-");
                let key_val = k
                    .get("key")
                    .or_else(|| k.get("api_key"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let masked = mask_api_key(key_val);
                let scopes = k
                    .get("scopes")
                    .and_then(|v| v.as_array())
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|s| s.as_str())
                            .collect::<Vec<_>>()
                            .join(" ")
                    })
                    .unwrap_or_else(|| "unrestricted".to_string());
                let created = k.get("created_at").and_then(|v| v.as_str()).unwrap_or("-");

                let style = if i == self.list.selected {
                    Style::default()
                        .fg(Color::Black)
                        .bg(Color::Magenta)
                        .add_modifier(Modifier::BOLD)
                } else {
                    Style::default()
                };

                Row::new(vec![
                    Cell::from(name.to_string()),
                    Cell::from(masked),
                    Cell::from(scopes),
                    Cell::from(created.to_string()),
                ])
                .style(style)
            })
            .collect();

        let table = Table::new(
            rows,
            [
                Constraint::Percentage(30),
                Constraint::Percentage(20),
                Constraint::Percentage(30),
                Constraint::Percentage(20),
            ],
        )
        .header(header)
        .block(
            Block::default()
                .title(format!(
                    " API Keys [{tenant_label}] (c: create, d: revoke) "
                ))
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Magenta)),
        );

        frame.render_widget(table, area);
    }

    fn render_right_pane(&self, frame: &mut Frame, area: Rect) {
        if self.list.editing() {
            let block = Block::default()
                .title(" Create API Key (Tab: next field, Enter: submit, Esc: cancel) ")
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Yellow));

            let inner = block.inner(area);
            frame.render_widget(block, area);

            let form_chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Length(3),
                    Constraint::Length(3),
                    Constraint::Length(3),
                    Constraint::Min(0),
                ])
                .split(inner);

            self.list.fields[0].render(frame, form_chunks[0], "Key Name", self.list.focus == 0);
            self.list.fields[1].render(
                frame,
                form_chunks[1],
                "Scopes (space-separated, required)",
                self.list.focus == 1,
            );
            self.list.fields[2].render(frame, form_chunks[2], "Dataset", self.list.focus == 2);
        } else if self.list.tenant_id.is_none() {
            let msg = Paragraph::new("Select a tenant first (switch to Tenants tab)")
                .style(Style::default().fg(Color::DarkGray))
                .block(
                    Block::default()
                        .title(" Info ")
                        .borders(Borders::ALL)
                        .border_style(Style::default().fg(Color::DarkGray)),
                );
            frame.render_widget(msg, area);
        } else {
            let msg = Paragraph::new("Press 'c' to create a new API key")
                .style(Style::default().fg(Color::DarkGray))
                .block(
                    Block::default()
                        .title(" Info ")
                        .borders(Borders::ALL)
                        .border_style(Style::default().fg(Color::DarkGray)),
                );
            frame.render_widget(msg, area);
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

    fn sample_keys() -> Vec<serde_json::Value> {
        vec![
            serde_json::json!({"id": "key-1", "name": "Production Key", "key": "sk-acme-prod-key-123", "created_at": "2025-01-01"}),
            serde_json::json!({"id": "key-2", "name": "Staging Key", "key": "sk-acme-staging-456", "created_at": "2025-01-15"}),
        ]
    }

    #[test]
    fn mask_short_key() {
        assert_eq!(mask_api_key("abc"), "sk-****");
    }

    #[test]
    fn mask_normal_key() {
        assert_eq!(mask_api_key("sk-acme-prod-key-123"), "sk-****--123");
    }

    #[test]
    fn mask_another_key() {
        assert_eq!(mask_api_key("sk-acme-staging-456"), "sk-****--456");
    }

    #[test]
    fn new_panel_is_empty() {
        let panel = ApiKeysPanel::new();
        assert!(panel.list.items.is_empty());
        assert!(panel.list.tenant_id.is_none());
    }

    #[test]
    fn set_tenant_clears_keys() {
        let mut panel = ApiKeysPanel::new();
        panel.set_data(sample_keys());
        panel.set_tenant(Some("acme".to_string()));
        assert!(panel.list.items.is_empty());
    }

    #[test]
    fn set_data_populates_keys() {
        let mut panel = ApiKeysPanel::new();
        panel.set_data(sample_keys());
        assert_eq!(panel.list.items.len(), 2);
    }

    #[test]
    fn arrow_keys_navigate() {
        let mut panel = ApiKeysPanel::new();
        panel.set_data(sample_keys());
        panel.handle_key(press(KeyCode::Down));
        assert_eq!(panel.list.selected, 1);
        panel.handle_key(press(KeyCode::Up));
        assert_eq!(panel.list.selected, 0);
    }

    #[test]
    fn c_opens_create_when_tenant_set() {
        let mut panel = ApiKeysPanel::new();
        panel.list.tenant_id = Some("acme".to_string());
        panel.handle_key(press(KeyCode::Char('c')));
        assert!(panel.list.editing());
    }

    #[test]
    fn c_does_nothing_without_tenant() {
        let mut panel = ApiKeysPanel::new();
        panel.handle_key(press(KeyCode::Char('c')));
        assert!(!panel.list.editing());
    }

    #[test]
    fn create_form_submit_carries_scopes_and_dataset() {
        let mut panel = ApiKeysPanel::new();
        panel.list.tenant_id = Some("acme".to_string());
        panel.handle_key(press(KeyCode::Char('c')));

        for c in "new-key".chars() {
            panel.handle_key(press(KeyCode::Char(c)));
        }
        panel.handle_key(press(KeyCode::Tab));
        for c in "traces:write schema:read".chars() {
            panel.handle_key(press(KeyCode::Char(c)));
        }
        panel.handle_key(press(KeyCode::Tab));
        for c in "production".chars() {
            panel.handle_key(press(KeyCode::Char(c)));
        }
        panel.handle_key(press(KeyCode::Enter));

        assert!(!panel.list.editing());
        match panel.list.pending_action {
            Some(Mutation::CreateKey {
                ref name,
                ref scopes,
                ref dataset_id,
                ..
            }) => {
                assert_eq!(name, "new-key");
                assert_eq!(scopes, &["traces:write", "schema:read"]);
                assert_eq!(dataset_id.as_deref(), Some("production"));
            }
            ref other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn create_form_requires_scopes() {
        let mut panel = ApiKeysPanel::new();
        panel.list.tenant_id = Some("acme".to_string());
        panel.handle_key(press(KeyCode::Char('c')));
        for c in "new-key".chars() {
            panel.handle_key(press(KeyCode::Char(c)));
        }
        panel.handle_key(press(KeyCode::Enter));
        assert!(panel.list.editing(), "form stays open without scopes");
        assert!(panel.list.pending_action.is_none());
    }

    #[test]
    fn parse_scopes_splits_on_space_and_comma() {
        assert_eq!(
            parse_scopes(" traces:write,schema:read  logs:write "),
            vec!["traces:write", "schema:read", "logs:write"]
        );
        assert!(parse_scopes("").is_empty());
    }

    #[test]
    fn list_shows_scopes_column() {
        let mut terminal = Terminal::new(TestBackend::new(120, 15)).unwrap();
        let mut panel = ApiKeysPanel::new();
        panel.list.tenant_id = Some("acme".to_string());
        panel.set_data(vec![
            serde_json::json!({"id": "key-1", "name": "Scoped", "scopes": ["schema:read"], "created_at": "2025-01-01"}),
            serde_json::json!({"id": "key-2", "name": "Legacy", "created_at": "2025-01-01"}),
        ]);
        terminal
            .draw(|frame| panel.render(frame, frame.area()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        assert!(content.contains("schema:read"));
        assert!(content.contains("unrestricted"));
    }

    #[test]
    fn esc_cancels_create() {
        let mut panel = ApiKeysPanel::new();
        panel.list.tenant_id = Some("acme".to_string());
        panel.handle_key(press(KeyCode::Char('c')));
        panel.handle_key(press(KeyCode::Esc));
        assert!(!panel.list.editing());
    }

    #[test]
    fn render_no_tenant() {
        let mut terminal = Terminal::new(TestBackend::new(100, 15)).unwrap();
        let panel = ApiKeysPanel::new();
        terminal
            .draw(|frame| panel.render(frame, frame.area()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        assert!(content.contains("API Keys"));
        assert!(content.contains("Select a tenant first"));
    }

    #[test]
    fn render_with_keys() {
        let mut terminal = Terminal::new(TestBackend::new(100, 15)).unwrap();
        let mut panel = ApiKeysPanel::new();
        panel.list.tenant_id = Some("acme".to_string());
        panel.set_data(sample_keys());
        terminal
            .draw(|frame| panel.render(frame, frame.area()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        assert!(content.contains("Production Key"));
        assert!(content.contains("sk-****"));
    }

    #[test]
    fn snapshot_api_keys_list() {
        let mut terminal = Terminal::new(TestBackend::new(100, 15)).unwrap();
        let mut panel = ApiKeysPanel::new();
        panel.list.tenant_id = Some("acme".to_string());
        panel.set_data(sample_keys());
        terminal
            .draw(|frame| panel.render(frame, frame.area()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        insta::assert_snapshot!("api_keys_list", content);
    }

    #[test]
    fn snapshot_api_keys_create() {
        let mut terminal = Terminal::new(TestBackend::new(100, 15)).unwrap();
        let mut panel = ApiKeysPanel::new();
        panel.list.tenant_id = Some("acme".to_string());
        panel.handle_key(press(KeyCode::Char('c')));
        terminal
            .draw(|frame| panel.render(frame, frame.area()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        insta::assert_snapshot!("api_keys_create", content);
    }
}
