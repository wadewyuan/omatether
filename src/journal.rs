//! A thread's own record of what was asked and what each agent did, kept so
//! another agent can pick the work up.
//!
//! The conversation proper lives in each agent's private store, and reading
//! eight of those would be eight readers that break whenever a CLI moves — the
//! same reason an inbound file is a path rather than an upload. And the agent
//! being left is often the one that *cannot* be asked for a summary: it hit
//! its usage limit. So the core writes down what it already sees anyway — the
//! request, and the turn as `/log` shows it — one markdown file per thread.
//!
//! It is not a transcript and cannot resume anything: tool *output* is not in
//! it, only which tools ran on what. What it is for is the moment of
//! `/handoff`, when it is cut into a file the next agent is told to read. The
//! working tree carries the rest.
//!
//! 0600 in a 0700 directory, like the inbox: it holds whatever was typed from a
//! phone, and the file names are thread keys, which on Photon are phone numbers.

use std::io::{self, Write as _};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

use crate::channel::ThreadKey;

/// The most of the journal one handoff file carries. The newest part is kept,
/// since that is where the work stopped; the full file is named alongside it.
pub const HANDOFF_BUDGET: usize = 120_000;

pub struct Journal {
    dir: PathBuf,
}

impl Journal {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    pub fn path(&self, key: &ThreadKey) -> PathBuf {
        self.dir
            .join(format!("{}.md", key.to_string().replace([':', '/'], "-")))
    }

    /// How far the journal has got, as a position a later [`Self::since`] can
    /// start from.
    pub fn len(&self, key: &ThreadKey) -> u64 {
        std::fs::metadata(self.path(key))
            .map(|m| m.len())
            .unwrap_or(0)
    }

    /// The request that started a turn.
    pub fn request(&self, key: &ThreadKey, agent: &str, text: &str) {
        let entry = format!("## {} · to {agent}\n\n{}\n\n", utc_now(), quote(text));
        self.append(key, &entry);
    }

    /// What the agent did with it: the turn as `/log` shows it. `how` says
    /// whether it ended on its own or was cut off, which matters to whoever
    /// picks it up — an interrupted turn may have left work half done.
    pub fn outcome(&self, key: &ThreadKey, agent: &str, log: &str, how: &str) {
        let body = if log.trim().is_empty() {
            "(nothing written)".to_string()
        } else {
            log.trim().to_string()
        };
        let entry = format!("### {agent} ({how})\n\n{body}\n\n");
        self.append(key, &entry);
    }

    /// A line of its own, for things that happened to the thread rather than
    /// in a turn: an agent switch, a directory change.
    pub fn note(&self, key: &ThreadKey, text: &str) {
        self.append(key, &format!("_{} · {text}_\n\n", utc_now()));
    }

    /// Start over. `/new` is "begin something else", and handing the next
    /// agent the last task's history would be handing it someone else's.
    pub fn reset(&self, key: &ThreadKey) {
        let _ = std::fs::remove_file(self.path(key));
    }

    /// Everything from `from` on, cut to `budget` from the end at an entry
    /// boundary. `None` when there is nothing new. A `from` past the end — a
    /// journal reset since — reads as the whole journal.
    pub fn since(&self, key: &ThreadKey, from: u64, budget: usize) -> Option<Slice> {
        let all = std::fs::read(self.path(key)).ok()?;
        let start = if (from as usize) <= all.len() {
            from as usize
        } else {
            0
        };
        let text = String::from_utf8_lossy(&all[start..]).into_owned();
        if text.trim().is_empty() {
            return None;
        }
        if text.len() <= budget {
            return Some(Slice {
                text,
                clipped: false,
            });
        }
        // Keep the newest `budget` bytes, starting at the first entry heading
        // inside them so the file never opens mid-sentence.
        let mut cut = text.len() - budget;
        while !text.is_char_boundary(cut) {
            cut += 1;
        }
        let tail = &text[cut..];
        let tail = match tail.find("\n## ") {
            Some(at) => &tail[at + 1..],
            None => tail,
        };
        Some(Slice {
            text: tail.to_string(),
            clipped: true,
        })
    }

    fn append(&self, key: &ThreadKey, text: &str) {
        if let Err(e) = self.try_append(key, text) {
            // Never worth failing a turn over: the journal is for later.
            tracing::warn!("writing journal for {key}: {e:#}");
        }
    }

    fn try_append(&self, key: &ThreadKey, text: &str) -> io::Result<()> {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&self.dir)?;
        // Tightened even when it already existed, for the reason the spill
        // directory is: chmod what is there, not only what you create.
        let _ = std::fs::set_permissions(&self.dir, std::fs::Permissions::from_mode(0o700));
        let path = self.path(key);
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .mode(0o600)
            .open(&path)?;
        file.write_all(text.as_bytes())
    }
}

pub struct Slice {
    pub text: String,
    /// Older entries were left out to fit.
    pub clipped: bool,
}

/// The request as a blockquote, so a request that is itself markdown — headings,
/// a pasted `## ` — cannot be mistaken for the journal's own structure.
fn quote(text: &str) -> String {
    text.trim()
        .lines()
        .map(|line| {
            if line.is_empty() {
                ">".to_string()
            } else {
                format!("> {line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// `2026-11-30 14:02 UTC`, with no time crate. Days-to-civil is Howard
/// Hinnant's algorithm.
pub fn utc_now() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    utc(secs)
}

fn utc(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02} UTC",
        rem / 3600,
        rem % 3600 / 60
    )
}

/// The file the next agent is pointed at, written into the thread's inbox so it
/// is pruned with everything else that arrived there.
pub fn write_handoff(
    inbox: &Path,
    key: &ThreadKey,
    from: &str,
    slice: &Slice,
    journal: &Path,
) -> io::Result<PathBuf> {
    let mut body = format!(
        "# Handoff from {from}\n\n\
         What omatether saw of this thread: each request, and what the agent \
         wrote and which tools it ran (not their output). Lines starting `▸` \
         are tool calls.\n\n"
    );
    if slice.clipped {
        body.push_str(&format!(
            "Older entries were left out to keep this short; the whole record \
             is in {}.\n\n",
            journal.display()
        ));
    }
    body.push_str(&slice.text);
    crate::channel::inbox::save(
        inbox,
        key,
        &format!("handoff-from-{from}.md"),
        body.as_bytes(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("om-journal-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn key() -> ThreadKey {
        ThreadKey {
            channel: "telegram",
            chat_id: "42".into(),
            topic_id: None,
            task_id: None,
        }
    }

    #[test]
    fn a_turn_is_written_down_request_then_outcome() {
        let dir = scratch("turn");
        let journal = Journal::new(dir.clone());
        journal.request(&key(), "claude", "fix the login\n\n## not a heading");
        journal.outcome(
            &key(),
            "claude",
            "Looking.\n▸ Bash  cargo test\nDone.",
            "finished",
        );

        let text = std::fs::read_to_string(journal.path(&key())).unwrap();
        assert!(text.contains("to claude\n\n> fix the login\n>\n> ## not a heading"));
        assert!(text.contains("### claude (finished)\n\nLooking.\n▸ Bash  cargo test\nDone."));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn since_reads_only_what_came_after() {
        let dir = scratch("since");
        let journal = Journal::new(dir.clone());
        journal.request(&key(), "claude", "first");
        let mark = journal.len(&key());
        journal.request(&key(), "codex", "second");

        let slice = journal.since(&key(), mark, HANDOFF_BUDGET).unwrap();
        assert!(!slice.text.contains("first"));
        assert!(slice.text.contains("second"));
        assert!(journal
            .since(&key(), journal.len(&key()), HANDOFF_BUDGET)
            .is_none());
        // Reset since the mark was taken: the whole journal, not nothing.
        journal.reset(&key());
        journal.request(&key(), "pi", "third");
        assert!(journal
            .since(&key(), 10_000, HANDOFF_BUDGET)
            .unwrap()
            .text
            .contains("third"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_long_journal_keeps_its_newest_entries_whole() {
        let dir = scratch("clip");
        let journal = Journal::new(dir.clone());
        for n in 0..50 {
            journal.request(
                &key(),
                "claude",
                &format!("request {n} {}", "x".repeat(100)),
            );
        }
        let slice = journal.since(&key(), 0, 1000).unwrap();
        assert!(slice.clipped);
        assert!(
            slice.text.starts_with("## "),
            "starts at an entry: {:?}",
            &slice.text[..20]
        );
        assert!(slice.text.contains("request 49"));
        assert!(!slice.text.contains("request 0 "));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn the_journal_is_not_readable_by_anyone_else() {
        let dir = scratch("mode");
        let journal = Journal::new(dir.clone());
        journal.note(&key(), "hello");
        let file = std::fs::metadata(journal.path(&key()))
            .unwrap()
            .permissions()
            .mode();
        let folder = std::fs::metadata(&dir).unwrap().permissions().mode();
        assert_eq!(file & 0o077, 0);
        assert_eq!(folder & 0o077, 0);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn utc_is_formatted_without_a_time_crate() {
        assert_eq!(utc(0), "1970-01-01 00:00 UTC");
        // 2026-11-30 14:02:09 UTC
        assert_eq!(utc(1_796_047_329), "2026-11-30 14:02 UTC");
        assert_eq!(utc(951_782_400), "2000-02-29 00:00 UTC");
    }
}
