//! A terminal dashboard: a client of a view server that shows the four views.

use std::collections::BTreeMap;
use std::io;
use std::time::Duration;

use anyhow::Context;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use diff_table::client::{Change, Event, Events, ViewportId, connect};
use ratatui::crossterm::event::{self, KeyCode, KeyEventKind};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::Line;
use ratatui::widgets::{Block, Cell, Row, Table};
use ratatui::{DefaultTerminal, Frame};
use tokio::sync::mpsc;

use crate::views;

/// The time between two draws.
const FRAME: Duration = Duration::from_millis(250);

/// The rows of one viewport.
#[derive(Debug, Default)]
struct Panel {
    title: &'static str,
    columns: Vec<String>,
    ordered: bool,
    /// The text of each column, by key.
    rows: BTreeMap<Vec<u8>, Vec<String>>,
    error: Option<String>,
}

/// What the dashboard shows.
#[derive(Debug, Default)]
struct State {
    panels: Vec<Panel>,
    live: bool,
    time: u64,
    /// The changes since the last tick, which apply together.
    pending: Vec<Change>,
}

impl State {
    fn apply(&mut self) -> anyhow::Result<()> {
        let options = FormatOptions::default().with_null("");
        for change in self.pending.drain(..) {
            let i = usize::try_from(change.viewport.get()).unwrap_or(usize::MAX);
            let Some(panel) = self.panels.get_mut(i) else {
                continue;
            };
            if change.snapshot {
                panel.rows.clear();
            }
            if let Some(keys) = change.removed_batch().context("removed keys")? {
                for key in keys.column(0).as_binary::<i32>().iter().flatten() {
                    panel.rows.remove(key);
                }
            }
            if let Some(rows) = change.rows_batch().context("rows")? {
                insert(&mut panel.rows, &rows, &options)?;
            }
        }
        Ok(())
    }
}

fn insert(
    out: &mut BTreeMap<Vec<u8>, Vec<String>>,
    rows: &RecordBatch,
    options: &FormatOptions<'_>,
) -> anyhow::Result<()> {
    let keys = rows.column(0).as_binary::<i32>();
    let columns = rows.columns()[1..]
        .iter()
        .map(|c| ArrayFormatter::try_new(c.as_ref(), options))
        .collect::<Result<Vec<_>, _>>()?;
    for i in 0..rows.num_rows() {
        let row = columns
            .iter()
            .map(|c| short(&c.value(i).to_string()))
            .collect();
        out.insert(keys.value(i).to_vec(), row);
    }
    Ok(())
}

/// Shortens a number to at most four decimals, and a time to its time of day.
fn short(text: &str) -> String {
    if let Some((_, time)) = text.split_once('T') {
        return time.trim_end_matches('Z').chars().take(12).collect();
    }
    match text.split_once('.') {
        Some((whole, frac)) if frac.len() > 4 && frac.bytes().all(|b| b.is_ascii_digit()) => {
            format!("{whole}.{}", &frac[..4])
        }
        _ => text.to_owned(),
    }
}

/// Defines the views and opens a viewport on each.
async fn open(url: &str) -> anyhow::Result<(diff_table::client::Client, Events, State)> {
    let (client, mut events) = connect(url)
        .await
        .with_context(|| format!("connect to {url}"))?;
    let mut state = State::default();
    let mut requests = BTreeMap::new();
    for (title, plan) in views::all() {
        let request = client.define(plan, None).await?;
        requests.insert(request, state.panels.len());
        state.panels.push(Panel {
            title,
            ..Panel::default()
        });
    }
    while !requests.is_empty() {
        match events.next().await?.context("the session closed")? {
            Event::Defined {
                request,
                node,
                schema,
                ..
            } => {
                let Some(i) = requests.remove(&request) else {
                    continue;
                };
                let panel = &mut state.panels[i];
                panel.columns = schema.fields.iter().map(|f| f.name.clone()).collect();
                panel.ordered = schema.ordered;
                let viewport = ViewportId::new(u32::try_from(i).expect("four viewports"));
                client.open(viewport, node, Vec::new()).await?;
            }
            Event::Error {
                request: Some(request),
                message,
                ..
            } => {
                if let Some(i) = requests.remove(&request) {
                    state.panels[i].error = Some(message);
                }
            }
            Event::Status { live } => state.live = live,
            _ => {}
        }
    }
    Ok((client, events, state))
}

/// Runs the dashboard on the view server at `url`, until the user presses `q`.
///
/// # Errors
///
/// Returns an error if the session does not open, or if the terminal fails.
pub async fn run(url: &str) -> anyhow::Result<()> {
    let (_client, mut events, mut state) = open(url).await?;
    let (keys, mut pressed) = mpsc::channel(8);
    // Crossterm reads keys with blocking calls, so they get a thread of their own.
    std::thread::Builder::new()
        .name("keys".into())
        .spawn(move || read_keys(&keys))?;
    let mut terminal = ratatui::init();
    let result = show(&mut terminal, &mut events, &mut state, &mut pressed).await;
    ratatui::restore();
    result
}

async fn show(
    terminal: &mut DefaultTerminal,
    events: &mut Events,
    state: &mut State,
    pressed: &mut mpsc::Receiver<KeyCode>,
) -> anyhow::Result<()> {
    let mut frames = tokio::time::interval(FRAME);
    loop {
        tokio::select! {
            event = events.next() => match event?.context("the session closed")? {
                Event::Change(change) => state.pending.push(change),
                Event::Tick { time } => {
                    state.time = time;
                    state.apply()?;
                }
                Event::Status { live } => state.live = live,
                Event::Failed { node, reason } => {
                    anyhow::bail!("the node {node} failed: {reason}");
                }
                _ => {}
            },
            key = pressed.recv() => match key {
                Some(KeyCode::Char('q') | KeyCode::Esc) | None => return Ok(()),
                Some(_) => {}
            },
            _ = frames.tick() => {
                terminal.draw(|frame| draw(frame, state))?;
            }
        }
    }
}

fn read_keys(keys: &mpsc::Sender<KeyCode>) -> io::Result<()> {
    loop {
        if let event::Event::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
            && keys.blocking_send(key.code).is_err()
        {
            return Ok(());
        }
    }
}

fn draw(frame: &mut Frame<'_>, state: &State) {
    let [header, top, bottom] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Percentage(40),
        Constraint::Fill(1),
    ])
    .areas(frame.area());
    let status = if state.live { "live" } else { "connecting" };
    frame.render_widget(
        Line::from(format!(
            " diff-table demo · {status} · tick {} · q to quit",
            state.time
        ))
        .style(Style::new().add_modifier(Modifier::BOLD)),
        header,
    );
    let [a, b] = Layout::horizontal([Constraint::Percentage(50); 2]).areas(top);
    let [c, d] = Layout::vertical([Constraint::Percentage(50); 2]).areas(bottom);
    for (panel, area) in state.panels.iter().zip([a, b, c, d]) {
        frame.render_widget(table(panel), area);
    }
}

fn table(panel: &Panel) -> Table<'_> {
    let block = Block::bordered().title(panel.title);
    if let Some(error) = &panel.error {
        return Table::new(
            [Row::new([Cell::from(error.as_str())])],
            [Constraint::Fill(1)],
        )
        .block(block);
    }
    let mut rows: Vec<&Vec<String>> = panel.rows.values().collect();
    // The keys of a sorted view give its order. Other views show their rows by the first
    // column.
    if !panel.ordered {
        rows.sort();
    }
    let widths: Vec<Constraint> = panel
        .columns
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let widest = rows.iter().map(|r| r[i].len()).max().unwrap_or(0);
            Constraint::Length(u16::try_from(widest.max(name.len())).unwrap_or(u16::MAX))
        })
        .collect();
    Table::new(
        rows.into_iter()
            .map(|r| Row::new(r.iter().map(String::as_str))),
        widths,
    )
    .header(
        Row::new(panel.columns.iter().map(String::as_str))
            .style(Style::new().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    )
    .block(block)
}
