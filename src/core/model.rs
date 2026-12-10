//! /model and /effort: reading, changing and reporting a thread's model and reasoning effort.

use super::*;

impl Core {
    /// Read or change the model this thread's agent runs.
    ///
    /// The one switch here that keeps the conversation. `/cd` and `/agent`
    /// start a fresh session because a directory is fixed when a process
    /// starts and a transcript cannot move between agents; a model is neither.
    /// A long-lived session (Claude Code, ACP) changes it in place, and an
    /// agent that runs a process per turn passes a different flag to the next.
    pub(super) async fn on_model(&mut self, key: &ThreadKey, want: ModelRequest) -> Result<()> {
        let state = self.state(key)?;
        if matches!(want, ModelRequest::Report) {
            return self.report_model(key, state).await;
        }
        match self.apply_model_change(key, want).await? {
            Ok(note) | Err(note) => self.say(key, &note),
        }
    }

    pub(super) async fn apply_model_change(
        &mut self,
        key: &ThreadKey,
        want: ModelRequest,
    ) -> Result<std::result::Result<String, String>> {
        let mut state = self.state(key)?;

        let wanted = match want {
            ModelRequest::Report => unreachable!("handled by caller"),
            ModelRequest::Reset => None,
            // Never a valid name in any of the vocabularies, and the
            // shape of a sentence typed at a command: "/model use opus please".
            ModelRequest::Set(name) if name.split_whitespace().count() > 1 => {
                return Ok(Err(format!(
                    "Usage: /model <name>\n\nNo model is called '{name}'. \
                     /model on its own says what is running."
                )));
            }
            ModelRequest::Set(name) => Some(name),
        };

        // Tell the session, when one is up. This is also the only place a name
        // is checked: Claude Code answers a bad one with a reason, while
        // `--model` at spawn takes anything and fails a turn later instead.
        let (confirmed, live_effort) = match self.threads.get_mut(key) {
            Some(thread) => match thread.session.set_model(wanted.as_deref()).await {
                Ok(resolved) => (Some(resolved), Some(thread.session.current_effort())),
                Err(e) => {
                    return Ok(Err(format!("{} would not take that: {e}", state.agent)));
                }
            },
            None => (None, None),
        };

        // What the agent resolved it to, else what was typed, else nothing —
        // and nothing is the right answer after a reset nobody confirmed,
        // because the default is the agent's to know, not ours to guess.
        let checked = confirmed.is_some();
        state.model = confirmed.flatten().or_else(|| wanted.clone());
        state.requested_model = wanted.clone();
        if let Some(effort) = live_effort {
            state.effort = effort;
        }
        self.store.put(&state)?;

        let effort_display = state
            .effort
            .as_deref()
            .or(state.requested_effort.as_deref());
        let mut note = match (&wanted, &state.model) {
            (Some(_), Some(model)) => format!(
                "From the next turn, {} runs {}.",
                state.agent,
                format_model_and_effort(model, effort_display)
            ),
            (None, Some(model)) => format!(
                "{} picks its own model again ({}).",
                state.agent,
                format_model_and_effort(model, effort_display)
            ),
            (_, None) => format!("{} picks its own model again.", state.agent),
        };

        // Said only when it is true. A name nobody checked is a turn that fails
        // later for a reason nothing here will have mentioned.
        if !checked && wanted.is_some() {
            note.push_str(
                "\n\nNothing is running to check the name against — if the agent \
                 does not know it, the next turn is where that shows up.",
            );
        }
        Ok(Ok(note))
    }

    /// Read or change the reasoning/thinking effort level for this thread.
    pub(super) async fn on_effort(&mut self, key: &ThreadKey, want: EffortRequest) -> Result<()> {
        let state = self.state(key)?;
        if matches!(want, EffortRequest::Report) {
            return self.report_effort(key, state).await;
        }
        match self.apply_effort_change(key, want).await? {
            Ok(note) | Err(note) => self.say(key, &note),
        }
    }

    pub(super) async fn apply_effort_change(
        &mut self,
        key: &ThreadKey,
        want: EffortRequest,
    ) -> Result<std::result::Result<String, String>> {
        let mut state = self.state(key)?;

        let wanted = match want {
            EffortRequest::Report => unreachable!("handled by caller"),
            EffortRequest::Reset => None,
            EffortRequest::Set(level) if level.split_whitespace().count() > 1 => {
                return Ok(Err(format!(
                    "Usage: /effort <level>\n\nNo effort level is called '{level}'. \
                     /effort on its own says what is running."
                )));
            }
            EffortRequest::Set(level) => Some(level),
        };

        // For long-lived sessions (Claude, ACP) in live mode, prewarm so the
        // agent validates and applies the effort level immediately rather than
        // accepting an unverified string.
        if !self.threads.contains_key(key)
            && self.model_probe.is_live()
            && agent::supports_session_prewarm(&state.agent)
            && PathBuf::from(&state.cwd).is_dir()
        {
            if let Err(e) = self.ensure_thread(key).await {
                return Ok(Err(format!("could not start {}: {e:#}", state.agent)));
            }
        }

        let resolved = match self.threads.get_mut(key) {
            Some(thread) => match thread.session.set_effort(wanted.as_deref()).await {
                Ok(resolved) => {
                    if let Some(model) = thread.session.current_model() {
                        state.model = Some(model);
                    }
                    resolved
                }
                Err(e) => {
                    return Ok(Err(format!("{} would not take that: {e}", state.agent)));
                }
            },
            None => match wanted.as_deref() {
                Some(level) => match agent::backend_for(&state.agent) {
                    Some(agent::Backend::Pi) => match crate::pi::validate_thinking_level(level) {
                        Ok(canonical) => Some(canonical),
                        Err(e) => {
                            return Ok(Err(format!("{} would not take that: {e}", state.agent)));
                        }
                    },
                    Some(agent::Backend::Codex) if self.model_probe.is_live() => {
                        let cwd = PathBuf::from(&state.cwd);
                        let active_model =
                            state.model.as_deref().or(state.requested_model.as_deref());
                        match crate::codex::validate_effort(&cwd, active_model, level).await {
                            Ok(canonical) => Some(canonical),
                            Err(e) => {
                                return Ok(Err(format!(
                                    "{} would not take that: {e}",
                                    state.agent
                                )));
                            }
                        }
                    }
                    _ => Some(level.to_string()),
                },
                None => {
                    let cwd = PathBuf::from(&state.cwd);
                    if self.model_probe.is_live() && cwd.is_dir() {
                        agent::probe_defaults(
                            &state.agent,
                            &cwd,
                            state.requested_model.as_deref(),
                            None,
                        )
                        .await
                        .effort
                    } else {
                        None
                    }
                }
            },
        };

        state.requested_effort = wanted.as_ref().map(|_| {
            resolved
                .clone()
                .unwrap_or_else(|| wanted.clone().unwrap_or_default())
        });
        state.effort = resolved.clone();
        self.store.put(&state)?;

        let model_name = state.model.as_deref().or(state.requested_model.as_deref());
        let note = match (&wanted, &state.effort) {
            (Some(_), Some(effort)) => match model_name {
                Some(m) => format!(
                    "From the next turn, {} runs {}.",
                    state.agent,
                    format_model_and_effort(m, Some(effort))
                ),
                None => format!("From the next turn, {} effort is {effort}.", state.agent),
            },
            (None, Some(effort)) => match model_name {
                Some(m) => format!(
                    "{} is back on its default effort ({}).",
                    state.agent,
                    format_model_and_effort(m, Some(effort))
                ),
                None => format!("{} is back on its default effort ({effort}).", state.agent),
            },
            (_, None) => format!("{} is back on its default effort.", state.agent),
        };
        Ok(Ok(note))
    }

    pub(super) async fn report_effort(
        &mut self,
        key: &ThreadKey,
        mut state: crate::store::ThreadState,
    ) -> Result<()> {
        if !self.threads.contains_key(key)
            && self.model_probe.is_live()
            && agent::supports_session_prewarm(&state.agent)
            && PathBuf::from(&state.cwd).is_dir()
        {
            if let Err(e) = self.ensure_thread(key).await {
                let mut note = format_effort_header(
                    &state.agent,
                    state.model.as_deref().or(state.requested_model.as_deref()),
                    state.effort.as_deref(),
                    state.requested_effort.as_deref(),
                );
                note.push_str(
                    "\n\n/effort <level> switches; /effort default hands the choice back.",
                );
                note.push_str(&format!("\n{e:#}"));
                return self.say(key, &note);
            }
        }

        if let Some(thread) = self.threads.get(key) {
            let live_model = thread.session.current_model();
            let live_effort = thread.session.current_effort();
            let offered = thread.session.efforts();
            let mut dirty = false;
            if let Some(model) = live_model {
                if state.model.as_deref() != Some(model.as_str()) {
                    state.model = Some(model);
                    dirty = true;
                }
            }
            if let Some(effort) = live_effort {
                if state.effort.as_deref() != Some(effort.as_str()) {
                    state.effort = Some(effort);
                    dirty = true;
                }
            }
            if dirty {
                self.store.put(&state)?;
            }
            if !offered.is_empty() || agent::supports_session_prewarm(&state.agent) {
                let mut note = format_effort_header(
                    &state.agent,
                    state.model.as_deref().or(state.requested_model.as_deref()),
                    state.effort.as_deref(),
                    state.requested_effort.as_deref(),
                );
                if offered.is_empty() {
                    note.push_str("\n\nThis model does not expose configurable effort levels.");
                } else {
                    note.push_str(
                        "\n\n/effort <level> switches; /effort default hands the choice back.",
                    );
                    note.push_str(&format!("\nIt offers: {}", offered.join(", ")));
                }
                return self.say(key, &note);
            }
        }

        let heading = (self.chat_is_labeled(key) && !self.main_needs_no_heading(key))
            .then(|| self.task_heading(key));
        let Some(outbox) = self.outbox(key).cloned() else {
            return Ok(());
        };
        let key_clone = key.clone();
        let name = state.agent.clone();
        let cwd = PathBuf::from(&state.cwd);
        let stored_model = state.model.clone();
        let requested_model = state.requested_model.clone();
        let stored_effort = state.effort.clone();
        let requested_effort = state.requested_effort.clone();
        let probe_mode = self.model_probe.clone();
        let probe_tx = self.model_probe_tx.clone();

        tokio::spawn(async move {
            let probed = probe_mode
                .catalog(
                    &name,
                    &cwd,
                    requested_model.as_deref(),
                    requested_effort.as_deref(),
                )
                .await;

            let (discovered_model, discovered_effort, tail) = match probed {
                Ok(catalog) => {
                    if (stored_model.is_none() && catalog.current.is_some())
                        || (stored_effort.is_none() && catalog.current_effort.is_some())
                    {
                        let _ = probe_tx.send((
                            key_clone,
                            name.clone(),
                            catalog.current.clone(),
                            catalog.current_effort.clone(),
                        ));
                    }
                    let tail = if catalog.efforts.is_empty() {
                        String::new()
                    } else {
                        format!("\nIt offers: {}", catalog.efforts.join(", "))
                    };
                    (catalog.current, catalog.current_effort, tail)
                }
                Err(e) => (None, None, format!("\n{e:#}")),
            };

            let effective_model = stored_model
                .as_deref()
                .or(discovered_model.as_deref())
                .or(requested_model.as_deref());
            let effective_effort = stored_effort.as_deref().or(discovered_effort.as_deref());
            let mut note = format_effort_header(
                &name,
                effective_model,
                effective_effort,
                requested_effort.as_deref(),
            );
            note.push_str("\n\n/effort <level> switches; /effort default hands the choice back.");
            note.push_str(&tail);
            let note = match heading {
                Some(h) => prefix_title(&h, &note),
                None => note,
            };
            outbox.queue(OutJob::Say(note));
        });
        Ok(())
    }

    /// What `/model` says when asked nothing: what is running, and what else
    /// this agent has said it will take.
    pub(super) async fn report_model(
        &mut self,
        key: &ThreadKey,
        mut state: crate::store::ThreadState,
    ) -> Result<()> {
        // Agents whose CLIs have no standalone model-list command (Claude Code,
        // Copilot) report both their current model and full catalog during the
        // session handshake (no prompt / no token spend). Prewarm the live
        // session on first `/model` so the first check answers completely.
        if !self.threads.contains_key(key)
            && self.model_probe.is_live()
            && agent::needs_session_for_models(&state.agent)
        {
            match self.ensure_thread(key).await {
                Ok(()) => {}
                Err(e) => {
                    let cwd = PathBuf::from(&state.cwd);
                    if state.model.is_none() || state.effort.is_none() {
                        let defaults = agent::probe_defaults(
                            &state.agent,
                            &cwd,
                            state.requested_model.as_deref(),
                            state.requested_effort.as_deref(),
                        )
                        .await;
                        if state.model.is_none() {
                            state.model = defaults.model;
                        }
                        if state.effort.is_none() {
                            state.effort = defaults.effort;
                        }
                    }
                    let mut note = format_model_header(
                        &state.agent,
                        state.model.as_deref(),
                        state.requested_model.as_deref(),
                        state
                            .effort
                            .as_deref()
                            .or(state.requested_effort.as_deref()),
                    );
                    note.push_str(
                        "\n\n/model <name> switches; /model default hands the choice back.",
                    );
                    note.push_str(&format!("\n{e:#}"));
                    return self.say(key, &note);
                }
            }
        }

        // A live session that volunteered its catalog (Claude, ACP) already has
        // both what is running and what else it accepts.
        if let Some(thread) = self.threads.get(key) {
            let live_model = thread.session.current_model();
            let live_effort = thread.session.current_effort();
            let offered = thread.session.models();
            let mut dirty = false;
            if let Some(model) = live_model {
                if state.model.as_deref() != Some(model.as_str()) {
                    state.model = Some(model);
                    dirty = true;
                }
            }
            if let Some(effort) = live_effort {
                if state.effort.as_deref() != Some(effort.as_str()) {
                    state.effort = Some(effort);
                    dirty = true;
                }
            }
            if dirty {
                self.store.put(&state)?;
            }
            if !offered.is_empty() {
                let mut note = format_model_header(
                    &state.agent,
                    state.model.as_deref(),
                    state.requested_model.as_deref(),
                    state
                        .effort
                        .as_deref()
                        .or(state.requested_effort.as_deref()),
                );
                note.push_str("\n\n/model <name> switches; /model default hands the choice back.");
                note.push_str(&format!("\nIt offers: {}", offered.join(", ")));
                return self.say(key, &note);
            }
        }

        // Nothing volunteered from a live session, so probe the CLI — on a task
        // of its own so a slow process never stalls other threads. Probing gets
        // both the active default model and the offered list before formatting
        // the single reply.
        let heading = (self.chat_is_labeled(key) && !self.main_needs_no_heading(key))
            .then(|| self.task_heading(key));
        let Some(outbox) = self.outbox(key).cloned() else {
            return Ok(());
        };
        let key_clone = key.clone();
        let name = state.agent.clone();
        let cwd = PathBuf::from(&state.cwd);
        let stored_model = state.model.clone();
        let requested_model = state.requested_model.clone();
        let stored_effort = state.effort.clone();
        let requested_effort = state.requested_effort.clone();
        let probe_mode = self.model_probe.clone();
        let probe_tx = self.model_probe_tx.clone();

        tokio::spawn(async move {
            let probed = probe_mode
                .catalog(
                    &name,
                    &cwd,
                    requested_model.as_deref(),
                    requested_effort.as_deref(),
                )
                .await;

            let (discovered_model, discovered_effort, tail) = match probed {
                Ok(catalog) => {
                    if (stored_model.is_none() && catalog.current.is_some())
                        || (stored_effort.is_none() && catalog.current_effort.is_some())
                    {
                        let _ = probe_tx.send((
                            key_clone,
                            name.clone(),
                            catalog.current.clone(),
                            catalog.current_effort.clone(),
                        ));
                    }
                    let tail = if catalog.models.is_empty() {
                        String::new()
                    } else {
                        format!("\nIt offers: {}", catalog.models.join(", "))
                    };
                    (catalog.current, catalog.current_effort, tail)
                }
                // `{e:#}` and not `{e}`: the outermost context is the command
                // that was run, and the reason it failed is behind it.
                Err(e) => (None, None, format!("\n{e:#}")),
            };

            let effective = stored_model.as_deref().or(discovered_model.as_deref());
            let effective_effort = stored_effort
                .as_deref()
                .or(discovered_effort.as_deref())
                .or(requested_effort.as_deref());
            let mut note = format_model_header(
                &name,
                effective,
                requested_model.as_deref(),
                effective_effort,
            );
            note.push_str("\n\n/model <name> switches; /model default hands the choice back.");
            note.push_str(&tail);
            let note = match heading {
                Some(h) => prefix_title(&h, &note),
                None => note,
            };
            outbox.queue(OutJob::Say(note));
        });
        Ok(())
    }
}
