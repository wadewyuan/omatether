//! Scheduled jobs: adding, listing, cancelling, firing and misfires.

use super::*;

impl Core {
    /// Recompute the earliest active schedule time across enabled channels.
    ///
    /// Called only when schedules change (startup, add, cancel, fire, task
    /// close, `/new`) — never on a timer. When `None`, the event loop's
    /// schedule branch awaits `std::future::pending()` with zero wakeups.
    pub(super) fn refresh_next_schedule(&mut self) {
        let enabled: Vec<&str> = self.channels.keys().copied().collect();
        self.next_schedule_at = self
            .store
            .next_active_schedule_time_for_channels(&enabled)
            .unwrap_or(None);
    }

    /// `/schedules` [cancel <id ...|all>] from chat.
    pub(super) fn on_schedules(&mut self, key: &ThreadKey, arg: &str) -> Result<()> {
        let platform = key.platform();
        let arg = arg.trim();
        if arg.is_empty() || arg.eq_ignore_ascii_case("list") {
            let text = self.format_schedule_list(&platform, schedule::unix_now())?;
            return self.say(key, &text);
        }

        let (sub, rest) = match arg.split_once(char::is_whitespace) {
            Some((s, r)) => (s, r.trim()),
            None => (arg, ""),
        };
        if matches!(
            sub.to_ascii_lowercase().as_str(),
            "cancel" | "del" | "delete" | "rm" | "remove"
        ) {
            if rest.is_empty() {
                return self.say(
                    key,
                    "Say which schedule id to cancel, e.g. `/schedules cancel 1` or `/schedules cancel all`.",
                );
            }
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            let all = tokens.iter().any(|t| t.eq_ignore_ascii_case("all"));
            let mut ids = Vec::new();
            if !all {
                for tok in tokens {
                    match tok.trim_start_matches('#').parse::<i64>() {
                        Ok(id) => ids.push(id),
                        Err(_) => {
                            return self.say(
                                key,
                                &format!(
                                    "'{tok}' is not a schedule id. Run `/schedules` to see active ids."
                                ),
                            );
                        }
                    }
                }
            }
            match self.schedule_cancel(&platform, &ids, all) {
                Ok(text) => self.say(key, &text),
                Err(e) => self.say(key, &format!("{e:#}")),
            }
        } else {
            self.say(
                key,
                "Usage: `/schedules` to list, or `/schedules cancel <id|all>` to cancel.",
            )
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn schedule_add(
        &mut self,
        key: &ThreadKey,
        after: Option<&str>,
        at: Option<&str>,
        cron: Option<&str>,
        max_runs: Option<u32>,
        misfire_secs: Option<i64>,
        prompt: &str,
        now_utc: i64,
        zone: &schedule::Zone,
    ) -> Result<String> {
        let prompt = prompt.trim();
        if prompt.is_empty() {
            anyhow::bail!("say what prompt should run when the schedule fires");
        }
        let chosen = after.is_some() as u8 + at.is_some() as u8 + cron.is_some() as u8;
        if chosen != 1 {
            anyhow::bail!("specify exactly one of --in, --at, or --cron");
        }
        if max_runs.is_some() && cron.is_none() {
            anyhow::bail!("--max-runs only applies to --cron schedules");
        }
        let misfire = misfire_secs.unwrap_or(schedule::DEFAULT_MISFIRE_SECS);
        if misfire < 0 {
            anyhow::bail!("--misfire-secs must be >= 0");
        }

        let parsed = if let Some(delay) = after {
            schedule::parse_in(delay, now_utc, zone)?
        } else if let Some(when) = at {
            schedule::parse_at(when, now_utc, zone)?
        } else if let Some(expr) = cron {
            schedule::parse_cron_spec(expr, now_utc, zone, max_runs)?
        } else {
            unreachable!()
        };

        let job = self.store.add_schedule(&NewSchedule {
            thread_key: key.to_string(),
            channel: key.channel.to_string(),
            chat_id: key.chat_id.clone(),
            topic_id: key.topic_id.clone(),
            task_id: key.task_id.clone(),
            kind: parsed.kind.as_str().to_string(),
            spec: parsed.spec,
            tz: parsed.tz,
            prompt: prompt.to_string(),
            remaining_runs: parsed.remaining_runs,
            next_run_at: parsed.next_run_at,
            misfire_secs: misfire,
            created_at: now_utc,
        })?;
        self.refresh_next_schedule();

        let when = schedule::format_timestamp(job.next_run_at, &schedule::Zone::named(&job.tz));
        let delta = schedule::format_duration(job.next_run_at.saturating_sub(now_utc));
        let kind_note = match parsed.kind {
            schedule::Kind::Once => "one-shot".to_string(),
            schedule::Kind::Cron => match job.remaining_runs {
                Some(1) => format!("cron `{}` (1 run)", job.spec),
                Some(n) => format!("cron `{}` ({n} runs)", job.spec),
                None => format!("cron `{}` (recurring)", job.spec),
            },
        };
        Ok(format!(
            "Scheduled #{id} ({kind_note}) for {when} (in {delta}).",
            id = job.id
        ))
    }

    pub(super) fn schedule_cancel(
        &mut self,
        platform: &ThreadKey,
        ids: &[i64],
        all: bool,
    ) -> Result<String> {
        let chat = platform.to_string();
        if all {
            let count = self.store.cancel_schedules_for_chat(&chat)?;
            self.refresh_next_schedule();
            self.prune_queued_schedules();
            return if count == 0 {
                Ok("No active schedules to cancel.".to_string())
            } else if count == 1 {
                Ok("Cancelled 1 schedule.".to_string())
            } else {
                Ok(format!("Cancelled {count} schedules."))
            };
        }
        if ids.is_empty() {
            anyhow::bail!("say which schedule id to cancel (or 'all')");
        }
        let mut cancelled = Vec::new();
        let mut missing = Vec::new();
        for &id in ids {
            if self.store.cancel_schedule(id, &chat)?.is_some() {
                cancelled.push(format!("#{id}"));
            } else {
                missing.push(format!("#{id}"));
            }
        }
        self.refresh_next_schedule();
        self.prune_queued_schedules();
        if cancelled.is_empty() {
            anyhow::bail!("no active schedule {} in this chat", missing.join(", "));
        }
        let mut msg = format!("Cancelled {}.", cancelled.join(", "));
        if !missing.is_empty() {
            msg.push_str(&format!(" Not found: {}.", missing.join(", ")));
        }
        Ok(msg)
    }

    pub(super) fn format_schedule_list(
        &mut self,
        platform: &ThreadKey,
        now_utc: i64,
    ) -> Result<String> {
        let chat = platform.to_string();
        let jobs = self.store.list_active_schedules_for_chat(&chat)?;
        if jobs.is_empty() {
            return Ok("No active schedules in this chat.".to_string());
        }
        let many_tasks = self.store.thread_keys(&chat)?.len() > 1;
        let mut lines = Vec::with_capacity(jobs.len() + 1);
        for job in &jobs {
            let when = schedule::format_timestamp(job.next_run_at, &schedule::Zone::named(&job.tz));
            let rel = if job.status == "queued" {
                "queued behind a turn".to_string()
            } else if job.next_run_at > now_utc {
                format!(
                    "in {}",
                    schedule::format_duration(job.next_run_at - now_utc)
                )
            } else {
                "due now".to_string()
            };
            let kind = if job.kind == "cron" {
                match job.remaining_runs {
                    Some(n) => format!("cron `{}` ({n} left)", job.spec),
                    None => format!("cron `{}`", job.spec),
                }
            } else {
                "once".to_string()
            };
            let task_tag = if many_tasks {
                let target = ThreadKey {
                    channel: platform.channel,
                    chat_id: job.chat_id.clone(),
                    topic_id: job.topic_id.clone(),
                    task_id: job.task_id.clone(),
                };
                format!(" [{}] {}", task_number(&target), self.task_title(&target))
            } else {
                String::new()
            };
            let preview = task_title_from(&job.prompt, &[]);
            lines.push(format!(
                "#{id}{task_tag} · {when} ({rel}) · {kind} — {preview}",
                id = job.id
            ));
        }
        lines.push("Cancel with `/schedules cancel <id|all>`.".to_string());
        Ok(lines.join("\n"))
    }

    /// Fire every due scheduled job whose channel is enabled in this process.
    ///
    /// Persists the schedule's next state *before* invoking the agent so a
    /// crash mid-turn never causes an infinite replay loop. If the target task
    /// has no live session (e.g. after a service restart), [`Self::start_turn`]
    /// spawns and resumes it automatically; if the task is busy, the prompt is
    /// queued behind the active turn.
    pub(super) async fn fire_due_schedules(&mut self, now_utc: i64) -> Result<()> {
        let due = self.store.due_schedules(now_utc)?;
        for job in due {
            let Some(&channel) = self
                .channels
                .keys()
                .find(|&&name| name == job.channel.as_str())
            else {
                // Channel not enabled in this `serve` run; keep the row intact.
                continue;
            };

            let key = ThreadKey {
                channel,
                chat_id: job.chat_id.clone(),
                topic_id: job.topic_id.clone(),
                task_id: job.task_id.clone(),
            };

            // If this job targeted a subtask that was deleted, retire it quietly.
            if key.task_id.is_some() && self.store.get(&job.thread_key)?.is_none() {
                self.store.update_schedule_state(
                    job.id,
                    job.last_run_at,
                    job.next_run_at,
                    job.remaining_runs,
                    "cancelled",
                )?;
                continue;
            }

            let kind = schedule::Kind::parse(&job.kind).unwrap_or(schedule::Kind::Once);
            let late_secs = now_utc.saturating_sub(job.next_run_at);

            if job.misfire_secs > 0 && late_secs > job.misfire_secs {
                self.handle_misfired_schedule(&key, &job, kind, now_utc, late_secs)?;
                continue;
            }

            let zone = schedule::Zone::named(&job.tz);
            let prompt = if late_secs >= 60 {
                format!(
                    "[Scheduled job #{} — scheduled for {}, running {} late after restart/sleep]\n{}",
                    job.id,
                    schedule::format_timestamp(job.next_run_at, &zone),
                    schedule::format_duration(late_secs),
                    job.prompt
                )
            } else {
                format!("[Scheduled job #{}]\n{}", job.id, job.prompt)
            };
            let record = format!("[scheduled #{}] {}", job.id, job.prompt);

            let busy = self.is_busy(&key)
                || self
                    .threads
                    .get(&key)
                    .is_some_and(|t| t.session.is_busy() || t.pending.is_some());
            if busy {
                tracing::info!(
                    thread = %key,
                    schedule_id = job.id,
                    "task busy; queueing due scheduled job"
                );
                self.queue_schedule(&key, job.id, prompt, record)?;
                continue;
            }

            tracing::info!(thread = %key, schedule_id = job.id, "firing scheduled job");
            // The row advances as soon as the prompt is handed over, not
            // before: a job that could not start yet stays recoverable, and a
            // crash later in the turn does not run it again.
            match self.start_turn(&key, &prompt, &record).await {
                Ok(true) => self.advance_fired_schedule(&job, kind, schedule::unix_now())?,
                Ok(false) => self.queue_schedule(&key, job.id, prompt, record)?,
                Err(e) => {
                    self.advance_fired_schedule(&job, kind, schedule::unix_now())?;
                    tracing::error!(
                        thread = %key,
                        schedule_id = job.id,
                        "starting scheduled job: {e:#}"
                    );
                    let _ = self.say(
                        &key,
                        &format!("Scheduled job #{} failed to start: {e:#}", job.id),
                    );
                }
            }
        }

        self.refresh_next_schedule();
        Ok(())
    }

    /// Park a due job behind the task's running turn: its row becomes
    /// `queued`, so it is neither fired twice nor lost by a restart.
    pub(super) fn queue_schedule(
        &mut self,
        key: &ThreadKey,
        id: i64,
        prompt: String,
        record: String,
    ) -> Result<()> {
        self.store.mark_schedule_queued(id)?;
        self.queued
            .entry(key.clone())
            .or_default()
            .push_back(QueuedPrompt {
                prompt: prompt.into(),
                record,
                schedule: Some(id),
            });
        Ok(())
    }

    /// A queued job has run, failed to start or been stopped: its row moves
    /// on (done, or a cron's next time) and the scheduler is re-armed.
    pub(super) fn consume_queued_schedule(&mut self, id: i64) {
        let result = self.store.schedule(id).and_then(|job| match job {
            Some(job) if job.status == "queued" => {
                let kind = schedule::Kind::parse(&job.kind).unwrap_or(schedule::Kind::Once);
                self.advance_fired_schedule(&job, kind, schedule::unix_now())
            }
            _ => Ok(()),
        });
        if let Err(e) = result {
            tracing::error!(schedule_id = id, "advancing a queued scheduled job: {e:#}");
        }
        self.refresh_next_schedule();
    }

    /// Drop queued prompts whose scheduled job is no longer waiting
    /// (cancelled), so a cancel also reaches one already in the queue.
    pub(super) fn prune_queued_schedules(&mut self) {
        let store = &self.store;
        for queue in self.queued.values_mut() {
            queue.retain(|item| match item.schedule {
                None => true,
                Some(id) => store
                    .schedule(id)
                    .ok()
                    .flatten()
                    .is_some_and(|job| job.status == "queued"),
            });
        }
        self.queued.retain(|_, queue| !queue.is_empty());
    }

    pub(super) fn advance_fired_schedule(
        &self,
        job: &ScheduledJob,
        kind: schedule::Kind,
        now_utc: i64,
    ) -> Result<()> {
        if kind == schedule::Kind::Once || job.remaining_runs == Some(1) {
            self.store.update_schedule_state(
                job.id,
                Some(now_utc),
                job.next_run_at,
                Some(0),
                "done",
            )?;
            return Ok(());
        }

        let next_rem = job.remaining_runs.map(|n| n.saturating_sub(1));
        let next_ts = schedule::CronExpr::parse(&job.spec)
            .ok()
            .and_then(|c| c.next_after(now_utc, &schedule::Zone::named(&job.tz)));
        match next_ts {
            Some(ts) => {
                self.store
                    .update_schedule_state(job.id, Some(now_utc), ts, next_rem, "active")?;
            }
            None => {
                self.store.update_schedule_state(
                    job.id,
                    Some(now_utc),
                    job.next_run_at,
                    next_rem,
                    "done",
                )?;
            }
        }
        Ok(())
    }

    pub(super) fn handle_misfired_schedule(
        &mut self,
        key: &ThreadKey,
        job: &ScheduledJob,
        kind: schedule::Kind,
        now_utc: i64,
        late_secs: i64,
    ) -> Result<()> {
        if kind == schedule::Kind::Once || job.remaining_runs == Some(1) {
            self.store.update_schedule_state(
                job.id,
                job.last_run_at,
                job.next_run_at,
                job.remaining_runs,
                "expired",
            )?;
            let preview = task_title_from(&job.prompt, &[]);
            let _ = self.say(
                key,
                &format!(
                    "Scheduled job #{} expired (missed by {} while offline): {}",
                    job.id,
                    schedule::format_duration(late_secs),
                    preview
                ),
            );
            return Ok(());
        }

        // Recurring cron: skip missed ticks and jump straight to the next future run.
        let next_ts = schedule::CronExpr::parse(&job.spec)
            .ok()
            .and_then(|c| c.next_after(now_utc, &schedule::Zone::named(&job.tz)));
        match next_ts {
            Some(ts) => {
                self.store.update_schedule_state(
                    job.id,
                    job.last_run_at,
                    ts,
                    job.remaining_runs,
                    "active",
                )?;
                tracing::info!(
                    thread = %key,
                    schedule_id = job.id,
                    late_secs,
                    next_run_at = ts,
                    "skipped missed cron run(s) beyond misfire window"
                );
            }
            None => {
                self.store.update_schedule_state(
                    job.id,
                    job.last_run_at,
                    job.next_run_at,
                    job.remaining_runs,
                    "done",
                )?;
            }
        }
        Ok(())
    }

    // ---- control -------------------------------------------------------
}
