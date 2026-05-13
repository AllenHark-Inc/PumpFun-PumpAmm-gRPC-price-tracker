use std::io::{self, Stdout};
use std::time::{Duration, Instant};

use anyhow::Result;
use crossterm::{
    event::{Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use futures::StreamExt;
use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Paragraph, Row, Table, TableState},
};
use tokio::sync::watch;

use crate::config::DisplayCfg;
use crate::status::{self, GrpcState, SharedStatus, Status};
use crate::tracker::{Source, TokenRow};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortKey {
    Recency,
    PriceDesc,
    AgeAsc,
}

impl SortKey {
    fn cycle(self) -> Self {
        match self {
            Self::Recency => Self::PriceDesc,
            Self::PriceDesc => Self::AgeAsc,
            Self::AgeAsc => Self::Recency,
        }
    }
    fn label(&self) -> &'static str {
        match self {
            Self::Recency => "recency",
            Self::PriceDesc => "price↓",
            Self::AgeAsc => "age↑",
        }
    }
}

struct TerminalGuard;
impl TerminalGuard {
    fn install() -> Result<Self> {
        enable_raw_mode()?;
        execute!(io::stdout(), EnterAlternateScreen, crossterm::cursor::Hide)?;
        Ok(Self)
    }
}
impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), LeaveAlternateScreen, crossterm::cursor::Show);
        let _ = disable_raw_mode();
    }
}

pub async fn run(
    cfg: DisplayCfg,
    mut snapshot_rx: watch::Receiver<Vec<TokenRow>>,
    status_handle: SharedStatus,
) -> Result<()> {
    let _guard = TerminalGuard::install()?;
    let backend = CrosstermBackend::new(io::stdout());
    let mut terminal: Terminal<CrosstermBackend<Stdout>> = Terminal::new(backend)?;

    let mut rows: Vec<TokenRow> = snapshot_rx.borrow().clone();
    let mut sort = SortKey::Recency;
    let mut table_state = TableState::default();
    table_state.select(Some(0));

    let mut events = EventStream::new();
    let mut tick = tokio::time::interval(Duration::from_millis(cfg.refresh_ms));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let status_snapshot = status::snapshot(&status_handle);
        terminal.draw(|f| draw(f, &cfg, &rows, &mut table_state, sort, &status_snapshot))?;

        tokio::select! {
            _ = tick.tick() => {}
            res = snapshot_rx.changed() => {
                if res.is_err() { break; }
                rows = snapshot_rx.borrow().clone();
            }
            maybe_event = events.next() => {
                match maybe_event {
                    Some(Ok(Event::Key(key))) => {
                        if key.kind != KeyEventKind::Release && handle_key(key, &mut sort, &mut table_state, rows.len()) {
                            break;
                        }
                    }
                    Some(Err(_)) | None => break,
                    _ => {}
                }
            }
        }

        if matches!(sort, SortKey::PriceDesc) {
            rows.sort_by(|a, b| b.price.partial_cmp(&a.price).unwrap_or(std::cmp::Ordering::Equal));
        } else if matches!(sort, SortKey::AgeAsc) {
            rows.sort_by_key(|r| std::cmp::Reverse(r.last_seen_local));
        }
    }
    Ok(())
}

fn handle_key(
    key: KeyEvent,
    sort: &mut SortKey,
    state: &mut TableState,
    n: usize,
) -> bool {
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    match key.code {
        KeyCode::Char('q') | KeyCode::Esc => return true,
        KeyCode::Char('c') if ctrl => return true,
        KeyCode::Down | KeyCode::Char('j') => {
            let cur = state.selected().unwrap_or(0);
            if n > 0 {
                state.select(Some((cur + 1).min(n - 1)));
            }
        }
        KeyCode::Up | KeyCode::Char('k') => {
            let cur = state.selected().unwrap_or(0);
            state.select(Some(cur.saturating_sub(1)));
        }
        KeyCode::PageDown => {
            let cur = state.selected().unwrap_or(0);
            if n > 0 {
                state.select(Some((cur + 10).min(n - 1)));
            }
        }
        KeyCode::PageUp => {
            let cur = state.selected().unwrap_or(0);
            state.select(Some(cur.saturating_sub(10)));
        }
        KeyCode::Char('g') => state.select(Some(0)),
        KeyCode::Char('G') => {
            if n > 0 {
                state.select(Some(n - 1));
            }
        }
        KeyCode::Char('s') => *sort = sort.cycle(),
        _ => {}
    }
    false
}

fn draw(
    f: &mut ratatui::Frame,
    cfg: &DisplayCfg,
    rows: &[TokenRow],
    state: &mut TableState,
    sort: SortKey,
    status: &Status,
) {
    let area = f.area();
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(1), // status bar (top)
            Constraint::Min(1),    // table
            Constraint::Length(1), // legend (bottom)
        ])
        .split(area);

    let now = Instant::now();
    let flash = Duration::from_millis(cfg.flash_ms);

    // ---- top status bar ----
    let (grpc_label, grpc_style) = render_grpc(&status.grpc, now);
    let (flow_label, flow_style) = render_flow(status, now);
    let rpc_label = render_rpc(status, now);
    let drops_text = if status.events_dropped > 0 {
        format!("  drops {}", status.events_dropped)
    } else {
        String::new()
    };

    let status_line = Paragraph::new(Line::from(vec![
        Span::styled("gRPC ", Style::default().fg(Color::Gray)),
        Span::styled(grpc_label, grpc_style),
        Span::raw("   "),
        Span::styled("RPC ", Style::default().fg(Color::Gray)),
        Span::raw(rpc_label),
        Span::raw("   "),
        Span::styled("data ", Style::default().fg(Color::Gray)),
        Span::styled(flow_label, flow_style),
        Span::styled(drops_text, Style::default().fg(Color::LightRed)),
    ]));
    f.render_widget(status_line, chunks[0]);

    let header_cells = [
        "Symbol", "Mint", "Src", "Price", "Quote", "Age", "Side",
    ]
    .iter()
    .map(|h| Cell::from(*h).style(Style::default().add_modifier(Modifier::BOLD)));
    let header = Row::new(header_cells).style(Style::default().fg(Color::Gray)).height(1);

    let visible = rows.iter().take(cfg.max_rows);

    let body: Vec<Row> = visible
        .map(|r| {
            let age = now.saturating_duration_since(r.last_seen_local);
            let src_style = match r.source {
                Source::BondingCurve => Style::default().fg(Color::Cyan),
                Source::AmmPool => Style::default().fg(Color::Green),
                Source::Migrated => Style::default().fg(Color::Yellow),
            };
            let src = match r.source {
                Source::BondingCurve => "BC",
                Source::AmmPool => "AMM",
                Source::Migrated => "MIG",
            };
            let (side, side_style) = match r.last_is_buy {
                Some(true) => ("▲", Style::default().fg(Color::LightGreen)),
                Some(false) => ("▼", Style::default().fg(Color::LightRed)),
                None => ("·", Style::default().fg(Color::DarkGray)),
            };

            let row_style = if age < flash {
                Style::default().bg(Color::Indexed(236))
            } else {
                Style::default()
            };

            Row::new(vec![
                Cell::from(r.symbol.clone().unwrap_or_else(|| "—".into())),
                Cell::from(truncate_pk(&r.mint)),
                Cell::from(src).style(src_style),
                Cell::from(format_price(r.price)),
                Cell::from(
                    r.quote_symbol.clone().unwrap_or_else(|| truncate_pk(&r.quote_mint)),
                ),
                Cell::from(format_age(age)),
                Cell::from(side).style(side_style),
            ])
            .style(row_style)
        })
        .collect();

    let widths = [
        Constraint::Length(10),
        Constraint::Length(15),
        Constraint::Length(4),
        Constraint::Length(18),
        Constraint::Length(8),
        Constraint::Length(8),
        Constraint::Length(4),
    ];

    let title = format!(
        " pump.fun + PumpSwap  ·  rows {}  ·  sort: {} ",
        rows.len().min(cfg.max_rows),
        sort.label()
    );
    let table = Table::new(body, widths)
        .header(header)
        .block(Block::default().borders(Borders::ALL).title(title))
        .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED));

    f.render_stateful_widget(table, chunks[1], state);

    let legend = Paragraph::new(Line::from(vec![
        Span::styled("BC", Style::default().fg(Color::Cyan)),
        Span::raw(" bonding curve  "),
        Span::styled("AMM", Style::default().fg(Color::Green)),
        Span::raw(" PumpSwap  "),
        Span::styled("MIG", Style::default().fg(Color::Yellow)),
        Span::raw(" migrated  ·  q quit  s sort  ↑↓ move  g/G top/bottom"),
    ]));
    f.render_widget(legend, chunks[2]);
}

fn render_grpc(state: &GrpcState, now: Instant) -> (String, Style) {
    match state {
        GrpcState::Idle => ("● idle".into(), Style::default().fg(Color::DarkGray)),
        GrpcState::Connecting => {
            ("⟳ connecting".into(), Style::default().fg(Color::Yellow))
        }
        GrpcState::Connected { since } => {
            let dur = now.saturating_duration_since(*since);
            (
                format!("● connected ({})", format_age(dur)),
                Style::default().fg(Color::Green),
            )
        }
        GrpcState::Backoff { reason, retry_at } => {
            let wait = retry_at.saturating_duration_since(now);
            let trimmed: String = reason.chars().take(40).collect();
            (
                format!("✕ backoff in {} — {}", format_age(wait), trimmed),
                Style::default().fg(Color::Red),
            )
        }
    }
}

fn render_rpc(status: &Status, now: Instant) -> String {
    let mut s = format!(
        "ok {} · err {} · inflight {}",
        status.rpc.ok_count, status.rpc.err_count, status.rpc.inflight
    );
    if let Some(last_err) = status.rpc.last_err {
        let age = now.saturating_duration_since(last_err);
        s.push_str(&format!(" · last err {} ago", format_age(age)));
    }
    s
}

fn render_flow(status: &Status, now: Instant) -> (String, Style) {
    match status.last_event_at {
        None => (
            format!("waiting · {} total", status.events_total),
            Style::default().fg(Color::DarkGray),
        ),
        Some(t) => {
            let age = now.saturating_duration_since(t);
            let color = if age < Duration::from_secs(5) {
                Color::LightGreen
            } else if age < Duration::from_secs(30) {
                Color::Yellow
            } else {
                Color::Red
            };
            (
                format!("{} total · last {} ago", status.events_total, format_age(age)),
                Style::default().fg(color),
            )
        }
    }
}

fn truncate_pk(pk: &[u8; 32]) -> String {
    let s = bs58::encode(pk).into_string();
    if s.len() <= 13 {
        s
    } else {
        format!("{}…{}", &s[..6], &s[s.len() - 6..])
    }
}

fn format_price(p: f64) -> String {
    if p == 0.0 || !p.is_finite() {
        "—".into()
    } else if p >= 1.0 {
        format!("{p:.6}")
    } else if p >= 1e-6 {
        format!("{p:.9}")
    } else {
        format!("{p:.3e}")
    }
}

fn format_age(d: Duration) -> String {
    let secs = d.as_secs();
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3_600 {
        format!("{}m{}s", secs / 60, secs % 60)
    } else {
        format!("{}h{}m", secs / 3_600, (secs % 3_600) / 60)
    }
}
