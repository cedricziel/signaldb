//! Query IR pipeline editor with per-tab history.
//!
//! Provides a single-line text editor with cursor support. Enter executes
//! the current query, Esc returns focus to the table.

use crate::tui::widgets::text_input::TextInput;
use crossterm::event::{KeyCode, KeyEvent};
use ratatui::Frame;
use ratatui::layout::Rect;

/// Default IR query shown when the Logs tab first loads.
pub const DEFAULT_QUERY: &str = r#"[{"order":[{"of":"timestamp","dir":"desc"}]},{"limit":100}]"#;

/// Editable query bar with cursor position tracking.
#[derive(Debug, Clone)]
pub struct QueryBar {
    input: TextInput,
    submitted: String,
    /// Whether the query bar currently has input focus.
    pub focused: bool,
    /// Query history (max 50 entries).
    history: Vec<String>,
    /// Current position in history (None = editing current, Some(n) = viewing history[n]).
    history_index: Option<usize>,
    /// Saved draft text when browsing history.
    draft: String,
}

impl QueryBar {
    /// Create a new query bar pre-filled with the default query.
    pub fn new() -> Self {
        Self::with_query(DEFAULT_QUERY)
    }

    pub fn with_query(text: &str) -> Self {
        Self {
            input: TextInput::with_text(text),
            submitted: text.to_owned(),
            focused: false,
            history: Vec::new(),
            history_index: None,
            draft: String::new(),
        }
    }

    /// Handle a key event while the query bar is focused.
    ///
    /// Up and Down browse submitted pipelines and restore the draft.
    pub fn handle_key(&mut self, key: KeyEvent) -> QueryBarAction {
        match key.code {
            KeyCode::Enter => {
                self.submitted.clone_from(&self.input.text);
                let query = self.input.text.trim();
                if !query.is_empty()
                    && (self.history.is_empty() || self.history.last() != Some(&self.input.text))
                {
                    self.history.push(self.input.text.clone());
                    if self.history.len() > 50 {
                        self.history.remove(0);
                    }
                }
                self.history_index = None;
                self.draft.clear();
                QueryBarAction::Execute
            }
            KeyCode::Up => {
                if !self.history.is_empty() {
                    match self.history_index {
                        None => {
                            self.draft = self.input.text.clone();
                            self.history_index = Some(self.history.len() - 1);
                            self.input.set_text(&self.history[self.history.len() - 1]);
                        }
                        Some(idx) if idx > 0 => {
                            let new_idx = idx - 1;
                            self.history_index = Some(new_idx);
                            self.input.set_text(&self.history[new_idx]);
                        }
                        _ => {}
                    }
                }
                QueryBarAction::None
            }
            KeyCode::Down => {
                if let Some(idx) = self.history_index {
                    if idx < self.history.len() - 1 {
                        self.history_index = Some(idx + 1);
                        self.input.set_text(&self.history[idx + 1]);
                    } else {
                        self.history_index = None;
                        self.input.set_text(&self.draft);
                    }
                }
                QueryBarAction::None
            }
            KeyCode::Esc => QueryBarAction::Blur,
            _ => {
                let editing = matches!(
                    key.code,
                    KeyCode::Char(_) | KeyCode::Backspace | KeyCode::Delete
                );
                self.input.handle_key(key);
                if editing {
                    self.history_index = None;
                }
                QueryBarAction::None
            }
        }
    }

    pub fn render_with_title(&self, frame: &mut Frame, area: Rect, time_hint: Option<&str>) {
        let mut title = String::from("IR pipeline (Enter: run, /: focus)");
        if let Some(hint) = time_hint {
            title.push_str(&format!(" [{hint}]"));
        }
        self.input.render(frame, area, &title, self.focused);
    }

    /// Refresh the last submitted pipeline while the user edits a draft.
    pub fn query(&self) -> &str {
        &self.submitted
    }
}

/// Actions produced by the query bar's key handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryBarAction {
    /// Execute the current query.
    Execute,
    /// Return focus to the table.
    Blur,
    /// Key was consumed but no special action needed.
    None,
}

#[cfg(test)]
mod tests {
    use crossterm::event::{KeyEventKind, KeyEventState, KeyModifiers};

    use super::*;

    fn press(code: KeyCode) -> KeyEvent {
        KeyEvent {
            code,
            modifiers: KeyModifiers::NONE,
            kind: KeyEventKind::Press,
            state: KeyEventState::NONE,
        }
    }

    fn press_ctrl(c: char) -> KeyEvent {
        KeyEvent {
            code: KeyCode::Char(c),
            modifiers: KeyModifiers::CONTROL,
            kind: KeyEventKind::Press,
            state: KeyEventState::NONE,
        }
    }

    /// Clear the bar's text via the public key-handling API (Home moves the
    /// cursor to 0, Ctrl-K truncates from the cursor onward) and optionally
    /// type replacement text, leaving the cursor at the end of it.
    fn set_text(bar: &mut QueryBar, text: &str) {
        bar.handle_key(press(KeyCode::Home));
        bar.handle_key(press_ctrl('k'));
        for c in text.chars() {
            bar.handle_key(press(KeyCode::Char(c)));
        }
    }

    #[test]
    fn new_has_default_query() {
        let bar = QueryBar::new();
        assert_eq!(bar.input.text, DEFAULT_QUERY);
        assert!(!bar.focused);
    }

    #[test]
    fn typing_inserts_chars() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "SEL");
        assert_eq!(bar.input.text, "SEL");
    }

    #[test]
    fn backspace_deletes_char_before_cursor() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "abc");
        bar.handle_key(press(KeyCode::Backspace));
        assert_eq!(bar.input.text, "ab");
    }

    #[test]
    fn backspace_at_start_is_noop() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "abc");
        bar.handle_key(press(KeyCode::Home));
        bar.handle_key(press(KeyCode::Backspace));
        assert_eq!(bar.input.text, "abc");
    }

    #[test]
    fn left_then_right_returns_cursor_to_original_position() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "abc");
        bar.handle_key(press(KeyCode::Home));
        bar.handle_key(press(KeyCode::Right)); // cursor between 'a' and 'b'
        bar.handle_key(press(KeyCode::Left)); // cursor back to start
        bar.handle_key(press(KeyCode::Right)); // cursor between 'a' and 'b' again
        bar.handle_key(press(KeyCode::Char('X')));
        assert_eq!(bar.input.text, "aXbc");
    }

    #[test]
    fn home_end_keys_move_cursor_to_boundaries() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "SELECT 1");
        bar.handle_key(press(KeyCode::Home));
        bar.handle_key(press(KeyCode::Char('X')));
        assert_eq!(bar.input.text, "XSELECT 1");

        bar.handle_key(press(KeyCode::End));
        bar.handle_key(press(KeyCode::Char('Y')));
        assert_eq!(bar.input.text, "XSELECT 1Y");
    }

    #[test]
    fn ctrl_a_moves_cursor_to_start() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "abc");
        bar.handle_key(press_ctrl('a'));
        bar.handle_key(press(KeyCode::Char('X')));
        assert_eq!(bar.input.text, "Xabc");
    }

    #[test]
    fn ctrl_e_moves_cursor_to_end() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "abc");
        bar.handle_key(press(KeyCode::Home));
        bar.handle_key(press_ctrl('e'));
        bar.handle_key(press(KeyCode::Char('X')));
        assert_eq!(bar.input.text, "abcX");
    }

    #[test]
    fn ctrl_u_clears_text_before_cursor() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "abcdef");
        bar.handle_key(press(KeyCode::Home));
        bar.handle_key(press(KeyCode::Right));
        bar.handle_key(press(KeyCode::Right));
        bar.handle_key(press(KeyCode::Right)); // cursor between 'c' and 'd'
        bar.handle_key(press_ctrl('u'));
        assert_eq!(bar.input.text, "def");
        // Cursor should now be at the start of the remaining text.
        bar.handle_key(press(KeyCode::Char('X')));
        assert_eq!(bar.input.text, "Xdef");
    }

    #[test]
    fn ctrl_k_clears_text_after_cursor() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "abcdef");
        bar.handle_key(press(KeyCode::Home));
        bar.handle_key(press(KeyCode::Right));
        bar.handle_key(press(KeyCode::Right));
        bar.handle_key(press(KeyCode::Right)); // cursor between 'c' and 'd'
        bar.handle_key(press_ctrl('k'));
        assert_eq!(bar.input.text, "abc");
    }

    #[test]
    fn refresh_uses_the_submitted_pipeline_during_edits() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "[]");
        bar.handle_key(press(KeyCode::Enter));
        bar.handle_key(press(KeyCode::Backspace));
        assert_eq!(bar.query(), "[]");
    }

    #[test]
    fn enter_returns_execute() {
        let mut bar = QueryBar::new();
        assert_eq!(
            bar.handle_key(press(KeyCode::Enter)),
            QueryBarAction::Execute
        );
    }

    #[test]
    fn esc_returns_blur() {
        let mut bar = QueryBar::new();
        assert_eq!(bar.handle_key(press(KeyCode::Esc)), QueryBarAction::Blur);
    }

    #[test]
    fn delete_removes_char_after_cursor() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "abc");
        bar.handle_key(press(KeyCode::Home));
        bar.handle_key(press(KeyCode::Right)); // cursor between 'a' and 'b'
        bar.handle_key(press(KeyCode::Delete));
        assert_eq!(bar.input.text, "ac");
    }

    #[test]
    fn render_focused_shows_cursor() {
        use ratatui::Terminal;
        use ratatui::backend::TestBackend;

        let mut terminal = Terminal::new(TestBackend::new(80, 3)).unwrap();
        let mut bar = QueryBar::new();
        bar.focused = true;
        set_text(&mut bar, "SELECT 1");
        terminal
            .draw(|frame| bar.render_with_title(frame, frame.area(), None))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        assert!(content.contains("SELECT 1"));
        assert!(content.contains("IR pipeline"));
    }

    #[test]
    fn render_unfocused() {
        use ratatui::Terminal;
        use ratatui::backend::TestBackend;

        let mut terminal = Terminal::new(TestBackend::new(120, 3)).unwrap();
        let bar = QueryBar::new();
        terminal
            .draw(|frame| bar.render_with_title(frame, frame.area(), None))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let content: String = buffer.content().iter().map(|c| c.symbol()).collect();
        assert!(content.contains("order"));
    }

    #[test]
    fn history_navigation_cycles_through_entries_and_restores_draft() {
        let mut bar = QueryBar::new();

        for query in ["Q1", "Q2", "Q3"] {
            set_text(&mut bar, query);
            assert_eq!(
                bar.handle_key(press(KeyCode::Enter)),
                QueryBarAction::Execute
            );
        }

        set_text(&mut bar, "current");

        bar.handle_key(press(KeyCode::Up));
        assert_eq!(bar.input.text, "Q3");

        bar.handle_key(press(KeyCode::Up));
        assert_eq!(bar.input.text, "Q2");

        bar.handle_key(press(KeyCode::Up));
        assert_eq!(bar.input.text, "Q1");

        bar.handle_key(press(KeyCode::Down));
        assert_eq!(bar.input.text, "Q2");

        bar.handle_key(press(KeyCode::Down));
        assert_eq!(bar.input.text, "Q3");

        // One Down past the newest entry restores the pre-browsing draft.
        bar.handle_key(press(KeyCode::Down));
        assert_eq!(bar.input.text, "current");
    }

    #[test]
    fn history_skips_consecutive_duplicate_entries() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "Q");
        assert_eq!(
            bar.handle_key(press(KeyCode::Enter)),
            QueryBarAction::Execute
        );

        // Submitting the exact same text again must not add a duplicate
        // history entry.
        assert_eq!(
            bar.handle_key(press(KeyCode::Enter)),
            QueryBarAction::Execute
        );

        set_text(&mut bar, "Q2");
        assert_eq!(
            bar.handle_key(press(KeyCode::Enter)),
            QueryBarAction::Execute
        );

        // History should contain exactly two entries ("Q", "Q2"): Up twice
        // reaches the oldest one, and a third Up is a no-op.
        bar.handle_key(press(KeyCode::Up));
        bar.handle_key(press(KeyCode::Up));
        assert_eq!(bar.input.text, "Q");

        bar.handle_key(press(KeyCode::Up));
        assert_eq!(bar.input.text, "Q");
    }

    #[test]
    fn history_caps_at_50_entries_evicting_oldest() {
        let mut bar = QueryBar::new();

        for i in 0..60 {
            set_text(&mut bar, &format!("Q{i}"));
            bar.handle_key(press(KeyCode::Enter));
        }

        // Navigate to the oldest surviving entry (Up 50 times from the
        // most recently submitted query).
        for _ in 0..50 {
            bar.handle_key(press(KeyCode::Up));
        }
        assert_eq!(
            bar.input.text, "Q10",
            "oldest entries Q0..Q9 should be evicted"
        );

        // A 51st Up is a no-op: there is no earlier entry than the 50 kept.
        bar.handle_key(press(KeyCode::Up));
        assert_eq!(bar.input.text, "Q10");
    }

    #[test]
    fn editing_while_browsing_history_exits_history_mode() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "Q1");
        bar.handle_key(press(KeyCode::Enter));

        set_text(&mut bar, "current");
        bar.handle_key(press(KeyCode::Up));
        assert_eq!(bar.input.text, "Q1");

        // Typing exits history-browsing mode: Down (which only acts while
        // browsing) becomes a no-op afterward instead of restoring a draft.
        bar.handle_key(press(KeyCode::Char('X')));
        assert_eq!(bar.input.text, "Q1X");
        bar.handle_key(press(KeyCode::Down));
        assert_eq!(bar.input.text, "Q1X");

        // Backspace also exits history-browsing mode.
        set_text(&mut bar, "Q1");
        bar.handle_key(press(KeyCode::Up));
        assert_eq!(bar.input.text, "Q1");
        bar.handle_key(press(KeyCode::Backspace));
        bar.handle_key(press(KeyCode::Down));
        assert_eq!(bar.input.text, "Q");

        // Delete also exits history-browsing mode.
        set_text(&mut bar, "Q1");
        bar.handle_key(press(KeyCode::Up));
        assert_eq!(bar.input.text, "Q1");
        bar.handle_key(press(KeyCode::Home));
        bar.handle_key(press(KeyCode::Delete));
        bar.handle_key(press(KeyCode::Down));
        assert_eq!(bar.input.text, "1");
    }

    #[test]
    fn history_skips_empty_and_whitespace_only_entries() {
        let mut bar = QueryBar::new();
        set_text(&mut bar, "");
        bar.handle_key(press(KeyCode::Enter));
        set_text(&mut bar, "draft");
        bar.handle_key(press(KeyCode::Up));
        assert_eq!(
            bar.input.text, "draft",
            "empty text must not become a history entry"
        );

        set_text(&mut bar, "   ");
        bar.handle_key(press(KeyCode::Enter));
        set_text(&mut bar, "draft2");
        bar.handle_key(press(KeyCode::Up));
        assert_eq!(
            bar.input.text, "draft2",
            "whitespace-only text must not become a history entry"
        );

        set_text(&mut bar, "Q1");
        bar.handle_key(press(KeyCode::Enter));
        set_text(&mut bar, "draft3");
        bar.handle_key(press(KeyCode::Up));
        assert_eq!(bar.input.text, "Q1");
    }
}
