//! Requests from agents over the control socket (`omatether task …`).

use super::*;

impl Core {
    /// One `omatether task …` from an agent this core spawned.
    pub(super) async fn on_control(&mut self, request: control::Request) -> control::Reply {
        let Some(key) = self.spawned.get(&request.thread).cloned() else {
            return control::Reply::err(format!(
                "omatether has no thread '{}'. This works from an agent omatether \
                 started, while omatether is still running.",
                request.thread
            ));
        };
        match self.control_op(&key, request.op).await {
            Ok(reply) => reply,
            Err(e) => control::Reply::err(format!("{e:#}")),
        }
    }

    pub(super) async fn control_op(&mut self, key: &ThreadKey, op: control::Op) -> Result<Reply> {
        let platform = key.platform();
        match op {
            Op::TaskList => self.control_task_list(key).await,

            Op::TaskNew { prompt, title } => self.control_task_new(key, prompt, title).await,

            Op::TaskSwitch { number } => self.control_task_switch(key, number).await,

            Op::TaskClose { numbers } => self.control_task_close(key, numbers).await,

            Op::Cd { path } => self.control_cd(key, path).await,

            // Looked up off this task: see `start_control_resume`. Here only
            // if something calls `on_control` around it.
            Op::ResumeList { .. } | Op::Resume { .. } | Op::TakeOver { .. } => Ok(Reply::err(
                "resume is answered when its lookup is back, not here",
            )),

            Op::AgentList => self.control_agent_list(key).await,

            Op::Send { text, file } => self.control_send(key, text, file).await,

            Op::ScheduleAdd {
                after,
                at,
                cron,
                max_runs,
                misfire_secs,
                prompt,
            } => {
                let text = self.schedule_add(
                    key,
                    after.as_deref(),
                    at.as_deref(),
                    cron.as_deref(),
                    max_runs,
                    misfire_secs,
                    &prompt,
                    schedule::unix_now(),
                    &schedule::Zone::system(),
                )?;
                Ok(Reply::ok(text))
            }

            Op::ScheduleList => {
                let text = self.format_schedule_list(&platform, schedule::unix_now())?;
                Ok(Reply::ok(text))
            }

            Op::ScheduleCancel { ids, all } => {
                let text = self.schedule_cancel(&platform, &ids, all)?;
                Ok(Reply::ok(text))
            }

            Op::Agent { ref name }
            | Op::Handoff {
                agent: ref name, ..
            } => {
                let name = name.clone();
                self.control_agent_change(key, &name, op).await
            }

            Op::ModelReport => self.control_model_report(key).await,

            Op::Model { name } => self.control_model(key, name).await,

            Op::EffortReport => self.control_effort_report(key).await,

            Op::Effort { level } => self.control_effort(key, level).await,
        }
    }

    pub(super) async fn control_task_list(&mut self, key: &ThreadKey) -> Result<Reply> {
        let platform = key.platform();
        let focus = self.focused_key(&platform)?;
        let mut lines = Vec::new();
        for task in self.tasks_of(&platform)? {
            let mut line = format!(
                "{}. {} — {}",
                task_number(&task),
                self.task_title(&task),
                self.task_phase(&task)
            );
            if task == *key {
                line.push_str(" · you");
            }
            if task == focus {
                line.push_str(" · the chat is here");
            }
            lines.push(line);
        }
        Ok(Reply::ok(lines.join("\n")))
    }

    pub(super) async fn control_task_new(
        &mut self,
        key: &ThreadKey,
        prompt: String,
        title: Option<String>,
    ) -> Result<Reply> {
        let prompt = prompt.trim();
        if prompt.is_empty() {
            return Ok(Reply::err("say what the task is for"));
        }
        let title = task_title_from(title.as_deref().unwrap_or(prompt), &[]);
        let task = self.create_task(key, title)?;
        let (number, title) = (task_number(&task), self.task_title(&task));
        let from = format!("[{}] {}", task_number(key), self.task_title(key));
        self.say(&task, &format!("Started from {from}."))?;
        if let Err(e) = self.start_turn(&task, prompt, prompt).await {
            self.say(&task, &format!("Could not start: {e:#}"))?;
            return Ok(Reply::err(format!(
                "task [{number}] was made but its agent did not start: {e:#}"
            )));
        }
        Ok(Reply::ok(format!(
            "Started task [{number}] {title}. It runs alongside this one, and \
             its replies reach the chat under that heading. The person's next \
             message still comes to you unless they switch, or you run \
             `omatether task switch {number}`."
        )))
    }

    pub(super) async fn control_task_switch(
        &mut self,
        key: &ThreadKey,
        number: u32,
    ) -> Result<Reply> {
        let platform = key.platform();
        let Some(target) = self
            .tasks_of(&platform)?
            .into_iter()
            .find(|task| task_number(task) == number)
        else {
            return Ok(Reply::err(format!(
                "there is no task {number}; `omatether task list` shows them"
            )));
        };
        self.armed.remove(&platform.to_string());
        self.focus_task(&platform, target.task_id.clone())?;
        Ok(Reply::ok(format!(
            "The chat is on [{number}] {} now: the person's next message goes there.",
            self.task_title(&target)
        )))
    }

    pub(super) async fn control_task_close(
        &mut self,
        key: &ThreadKey,
        numbers: Vec<u32>,
    ) -> Result<Reply> {
        let platform = key.platform();
        let mut unique = Vec::new();
        for n in numbers {
            if !unique.contains(&n) {
                unique.push(n);
            }
        }
        if unique.is_empty() {
            return Ok(Reply::err(
                "say which task number to close; `omatether task list` shows them",
            ));
        }
        let self_number = task_number(key);
        let self_busy =
            self.threads.get(key).is_some_and(|t| t.turn_running) || self.wakeups.contains_key(key);
        let mut now = Vec::new();
        let mut close_self = false;
        for &n in &unique {
            if n == 1 {
                return Ok(Reply::err(
                    "cannot close task 1 (main); use /new to reset it instead",
                ));
            }
            if n == self_number && self_busy {
                close_self = true;
            } else {
                now.push(n);
            }
        }

        let mut parts = Vec::new();
        if !now.is_empty() {
            match self.close_tasks(&platform, &now).await {
                Ok((closed, returned_to_main)) => {
                    let mut line = format!("Closed {}.", closed.join(", "));
                    if returned_to_main {
                        line.push_str(" The chat is back on [1] main.");
                    }
                    parts.push(line);
                }
                Err(reason) => return Ok(Reply::err(reason)),
            }
        }
        if close_self {
            self.deferred
                .entry(key.clone())
                .or_default()
                .push(Op::TaskClose {
                    numbers: vec![self_number],
                });
            parts.push(format!(
                "Queued closing [{self_number}] {} for when this turn ends.",
                self.task_title(key)
            ));
        }
        Ok(Reply::ok(parts.join(" ")))
    }

    pub(super) async fn control_cd(&mut self, key: &ThreadKey, path: String) -> Result<Reply> {
        let path = path.trim();
        if path.is_empty() {
            return Ok(Reply::err("say which directory to change to"));
        }
        let current_cwd = PathBuf::from(&self.state(key)?.cwd);
        let mut expanded = expand_home(path);
        if expanded.is_relative() {
            expanded = current_cwd.join(expanded);
        }
        expanded = std::path::absolute(&expanded).unwrap_or(expanded);
        if !expanded.is_dir() {
            return Ok(Reply::err(format!(
                "not a directory: {}",
                crate::platform::display_path(&expanded)
            )));
        }
        let same = expanded == current_cwd
            || expanded
                .canonicalize()
                .ok()
                .zip(current_cwd.canonicalize().ok())
                .is_some_and(|(a, b)| a == b);
        if same {
            return Ok(Reply::err(format!(
                "already working in {}",
                crate::platform::display_path(&current_cwd)
            )));
        }
        let target = expanded.to_string_lossy().to_string();
        let what = format!(
            "changing directory to {}",
            crate::platform::display_path_str(&target)
        );
        let op = Op::Cd { path: target };
        if self.threads.get(key).is_some_and(|t| t.turn_running) || self.wakeups.contains_key(key) {
            self.deferred.entry(key.clone()).or_default().push(op);
            return Ok(Reply::ok(format!(
                "Queued: {what} when this turn ends (new session). Finish your \
                 reply now; this session ends after it. /stop calls it off."
            )));
        }
        self.control_switch(key, op).await?;
        Ok(Reply::ok(format!("Done: {what}.")))
    }

    pub(super) async fn control_agent_list(&mut self, key: &ThreadKey) -> Result<Reply> {
        let current = self.state(key)?.agent;
        let lines: Vec<String> = agent::available_agents()
            .into_iter()
            .map(|name| {
                let mut line = format!(
                    "{name} — {}",
                    if agent::gates(name) {
                        "can ask before running tools"
                    } else {
                        "runs its tools without asking"
                    }
                );
                if name == current {
                    line.push_str(" · this task's agent");
                }
                line
            })
            .collect();
        Ok(Reply::ok(lines.join("\n")))
    }

    pub(super) async fn control_send(
        &mut self,
        key: &ThreadKey,
        text: String,
        file: Option<String>,
    ) -> Result<Reply> {
        let text = text.trim();
        let Some(file) = file else {
            if text.is_empty() {
                return Ok(Reply::err("nothing to send"));
            }
            self.say(key, text)?;
            return Ok(Reply::ok("Sent."));
        };
        if !self
            .channel(key)
            .is_some_and(|channel| channel.can_send_files())
        {
            return Ok(Reply::err("this chat cannot carry a file"));
        }
        // Refused here, not in the chat: the agent asked, so the
        // agent hears why and can say it in its own words.
        let path = match sendfile::resolve(&file, &self.send_roots(key)) {
            Ok(path) => path,
            Err(why) => return Ok(Reply::err(format!("won't send {file}: {why}"))),
        };
        tracing::info!(thread = %key, "sending {} on request", path.display());
        self.queue(
            key,
            OutJob::SendFile {
                path: path.clone(),
                caption: text.to_string(),
            },
        );
        Ok(Reply::ok(format!("Sending {}.", path.display())))
    }

    pub(super) async fn control_agent_change(
        &mut self,
        key: &ThreadKey,
        name: &str,
        op: Op,
    ) -> Result<Reply> {
        let name = agent::canonical_name(name).unwrap_or(name).to_string();
        if let Some(reason) = agent::unavailable_reason(&name) {
            return Ok(Reply::err(reason));
        }
        let current = self.state(key)?.agent;
        if name == current {
            return Ok(Reply::err(format!("{current} already has this task")));
        }
        let what = match &op {
            Op::Handoff { .. } => format!("handing this task to {name}"),
            _ => format!("switching this task to {name}"),
        };
        // The agent asking is in the middle of a turn, almost always:
        // it ran this command. Switching now would kill it before it
        // has finished its reply, so the switch waits for the end.
        if self.threads.get(key).is_some_and(|t| t.turn_running) || self.wakeups.contains_key(key) {
            self.deferred.entry(key.clone()).or_default().push(op);
            return Ok(Reply::ok(format!(
                "Queued: {what} when this turn ends. Finish your reply now; \
                 it is the last thing you say in this task. /stop calls it off."
            )));
        }
        self.control_switch(key, op).await?;
        Ok(Reply::ok(format!("Done: {what}.")))
    }

    pub(super) async fn control_model_report(&mut self, key: &ThreadKey) -> Result<Reply> {
        let state = self.state(key)?;
        let (mut active_model, mut active_effort, mut offered) = match self.threads.get(key) {
            Some(thread) => (
                thread.session.current_model().or(state.model.clone()),
                thread.session.current_effort().or(state.effort.clone()),
                thread.session.models(),
            ),
            None => (state.model.clone(), state.effort.clone(), Vec::new()),
        };
        if offered.is_empty() {
            let cwd = PathBuf::from(&state.cwd);
            let probed = self
                .model_probe
                .catalog(
                    &state.agent,
                    &cwd,
                    state.requested_model.as_deref(),
                    state.requested_effort.as_deref(),
                )
                .await
                .ok();
            if let Some(catalog) = probed {
                if active_model.is_none() {
                    active_model = catalog.current;
                }
                if active_effort.is_none() {
                    active_effort = catalog.current_effort;
                }
                offered = catalog.models;
            }
        }
        let mut note = format_model_header(
            &state.agent,
            active_model.as_deref(),
            state.requested_model.as_deref(),
            active_effort
                .as_deref()
                .or(state.requested_effort.as_deref()),
        );
        if !offered.is_empty() {
            note.push_str(&format!("\nAvailable: {}", offered.join(", ")));
        }
        Ok(Reply::ok(note))
    }

    pub(super) async fn control_model(
        &mut self,
        key: &ThreadKey,
        name: Option<String>,
    ) -> Result<Reply> {
        let state = self.state(key)?;
        let want = match name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            None => ModelRequest::Reset,
            Some(s) if s.eq_ignore_ascii_case("default") || s.eq_ignore_ascii_case("reset") => {
                ModelRequest::Reset
            }
            Some(s) if s.split_whitespace().count() > 1 => {
                return Ok(Reply::err(format!("no model is called '{s}'")));
            }
            Some(s) => ModelRequest::Set(s.to_string()),
        };
        let normalized = match &want {
            ModelRequest::Reset => None,
            ModelRequest::Set(s) => Some(s.clone()),
            ModelRequest::Report => unreachable!(),
        };
        if self.threads.get(key).is_some_and(|t| t.turn_running) || self.wakeups.contains_key(key) {
            let what = match &normalized {
                Some(m) => format!("switching {} model to {m}", state.agent),
                None => format!("resetting {} model to default", state.agent),
            };
            self.deferred
                .entry(key.clone())
                .or_default()
                .push(Op::Model { name: normalized });
            return Ok(Reply::ok(format!(
                "Queued: {what} when this turn ends. Your session stays open and \
                 uses it from the next turn. /stop calls it off."
            )));
        }
        match self.apply_model_change(key, want).await? {
            Ok(note) => {
                self.say(key, &note)?;
                Ok(Reply::ok(note))
            }
            Err(err) => Ok(Reply::err(err)),
        }
    }

    pub(super) async fn control_effort_report(&mut self, key: &ThreadKey) -> Result<Reply> {
        let state = self.state(key)?;
        let (mut active_model, mut active_effort, mut offered) = match self.threads.get(key) {
            Some(thread) => (
                thread.session.current_model().or(state.model.clone()),
                thread.session.current_effort().or(state.effort.clone()),
                thread.session.efforts(),
            ),
            None => (state.model.clone(), state.effort.clone(), Vec::new()),
        };
        if offered.is_empty() && !self.threads.contains_key(key) {
            let cwd = PathBuf::from(&state.cwd);
            let probed = self
                .model_probe
                .catalog(
                    &state.agent,
                    &cwd,
                    state.requested_model.as_deref(),
                    state.requested_effort.as_deref(),
                )
                .await
                .ok();
            if let Some(catalog) = probed {
                if active_model.is_none() {
                    active_model = catalog.current;
                }
                if active_effort.is_none() {
                    active_effort = catalog.current_effort;
                }
                offered = catalog.efforts;
            }
        }
        let mut note = format_effort_header(
            &state.agent,
            active_model.as_deref().or(state.requested_model.as_deref()),
            active_effort.as_deref(),
            state.requested_effort.as_deref(),
        );
        if !offered.is_empty() {
            note.push_str(&format!("\nAvailable: {}", offered.join(", ")));
        }
        Ok(Reply::ok(note))
    }

    pub(super) async fn control_effort(
        &mut self,
        key: &ThreadKey,
        level: Option<String>,
    ) -> Result<Reply> {
        let state = self.state(key)?;
        let want = match level.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            None => EffortRequest::Reset,
            Some(s)
                if s.eq_ignore_ascii_case("default")
                    || s.eq_ignore_ascii_case("reset")
                    || s.eq_ignore_ascii_case("auto") =>
            {
                EffortRequest::Reset
            }
            Some(s) if s.split_whitespace().count() > 1 => {
                return Ok(Reply::err(format!("no effort level is called '{s}'")));
            }
            Some(s) => EffortRequest::Set(s.to_string()),
        };
        let normalized = match &want {
            EffortRequest::Reset => None,
            EffortRequest::Set(s) => {
                // Validate upfront against any known catalog so typos
                // fail immediately even when queued mid-turn.
                if let Some(thread) = self.threads.get(key) {
                    let offered = thread.session.efforts();
                    if !offered.is_empty() {
                        match offered.iter().find(|e| e.eq_ignore_ascii_case(s)) {
                            Some(matched) => Some(matched.clone()),
                            None => {
                                return Ok(Reply::err(format!(
                                    "{} does not accept effort '{s}' — available: {}",
                                    state.agent,
                                    offered.join(", ")
                                )));
                            }
                        }
                    } else {
                        Some(s.clone())
                    }
                } else if matches!(agent::backend_for(&state.agent), Some(agent::Backend::Pi)) {
                    match crate::pi::validate_thinking_level(s) {
                        Ok(canonical) => Some(canonical),
                        Err(e) => return Ok(Reply::err(e.to_string())),
                    }
                } else {
                    Some(s.clone())
                }
            }
            EffortRequest::Report => unreachable!(),
        };
        if self.threads.get(key).is_some_and(|t| t.turn_running) || self.wakeups.contains_key(key) {
            let what = match &normalized {
                Some(lvl) => format!("setting {} effort to {lvl}", state.agent),
                None => format!("resetting {} effort to default", state.agent),
            };
            self.deferred
                .entry(key.clone())
                .or_default()
                .push(Op::Effort { level: normalized });
            return Ok(Reply::ok(format!(
                "Queued: {what} when this turn ends. Your session stays open and \
                 uses it from the next turn. /stop calls it off."
            )));
        }
        let final_want = match normalized {
            Some(lvl) => EffortRequest::Set(lvl),
            None => EffortRequest::Reset,
        };
        match self.apply_effort_change(key, final_want).await? {
            Ok(note) => {
                self.say(key, &note)?;
                Ok(Reply::ok(note))
            }
            Err(err) => Ok(Reply::err(err)),
        }
    }

    /// What an agent queued for the end of its turn.
    pub(super) async fn run_deferred(&mut self, key: &ThreadKey) -> Result<()> {
        for op in self.deferred.remove(key).unwrap_or_default() {
            self.control_switch(key, op).await?;
        }
        Ok(())
    }

    pub(super) async fn control_switch(&mut self, key: &ThreadKey, op: control::Op) -> Result<()> {
        match op {
            control::Op::Agent { name } => self.on_agent(key, &name).await,
            control::Op::Handoff { agent, words } => self.on_handoff(key, &agent, &words).await,
            control::Op::Cd { path } => self.on_cd(key, &path).await,
            control::Op::TakeOver {
                agent,
                id,
                cwd,
                title,
            } => {
                let target = agent::canonical_name(&agent)
                    .filter(|_| Path::new(&cwd).is_dir())
                    .map(|agent| takeover::Found {
                        agent,
                        id,
                        cwd: PathBuf::from(&cwd),
                        title,
                        // Warned when it was queued; not again.
                        modified: std::time::UNIX_EPOCH,
                    });
                match target {
                    Some(target) => self.take_over(key, &target).await,
                    None => self.say(
                        key,
                        "The session that was to be taken over has gone (its folder \
                         is not there any more); staying where we are.",
                    ),
                }
            }
            control::Op::ResumeList { .. } | control::Op::Resume { .. } => Ok(()),
            control::Op::Model { name } => {
                let want = match name {
                    Some(n) => ModelRequest::Set(n),
                    None => ModelRequest::Reset,
                };
                self.on_model(key, want).await
            }
            control::Op::Effort { level } => {
                let want = match level {
                    Some(l) => EffortRequest::Set(l),
                    None => EffortRequest::Reset,
                };
                self.on_effort(key, want).await
            }
            control::Op::TaskClose { numbers } => {
                let platform = key.platform();
                if let Ok((closed, returned_to_main)) = self.close_tasks(&platform, &numbers).await
                {
                    let mut msg = format!("Closed {}.", closed.join(", "));
                    if returned_to_main {
                        msg.push_str(" Back on [1] main.");
                    }
                    self.say(&platform, &msg)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    // ---- sessions ------------------------------------------------------
}
