//! Tasks within a chat: focus, numbering, titles, headings and phases.

use super::*;

impl Core {
    /// The task a plain reply goes to. Absent in the store means the original
    /// conversation, which is also what a chat has before anyone starts a second.
    pub(super) fn focused_key(&self, platform: &ThreadKey) -> Result<ThreadKey> {
        match self.store.focus(&platform.to_string())? {
            Some(id) if !id.is_empty() => Ok(platform.with_task(Some(id))),
            _ => Ok(platform.clone()),
        }
    }

    pub(super) fn arm(&mut self, platform: &ThreadKey) -> Result<()> {
        let chat = platform.to_string();
        self.armed.insert(chat.clone());
        self.picks.remove(&chat);
        let key = self.focused_key(platform)?;
        self.say(
            &key,
            "Send the next message and it starts a new task. /task again cancels.",
        )
    }

    /// Focus the task a reply points at, if it is one of this chat's.
    pub(super) fn follow_reply(&mut self, platform: &ThreadKey, target: &ThreadKey) -> Result<()> {
        if !target.same_chat(platform) {
            return Ok(());
        }
        if target.task_id.is_some() && self.store.get(&target.to_string())?.is_none() {
            return Ok(());
        }
        let chat = platform.to_string();
        self.armed.remove(&chat);
        if self.focused_key(platform)? != *target {
            tracing::info!(thread = %target, "reply switched task");
            self.store.set_focus(&chat, target.task_id.as_deref())?;
        }
        Ok(())
    }

    /// Point the chat at this task. `None` is the original conversation.
    pub(super) fn focus_task(
        &mut self,
        platform: &ThreadKey,
        task_id: Option<String>,
    ) -> Result<ThreadKey> {
        let key = platform.with_task(task_id.clone());
        if task_id.is_some() && self.store.get(&key.to_string())?.is_none() {
            let current = self.focused_key(platform)?;
            self.say(&current, "That task is gone. Send /tasks again.")?;
            return Ok(current);
        }
        self.store
            .set_focus(&platform.to_string(), task_id.as_deref())?;
        let title = self.task_title(&key);
        let number = task_number(&key);
        self.say(&key, &format!("Now on [{number}] {title}."))?;
        Ok(key)
    }

    /// Open a task, copy the conversation it was started from, and focus it.
    ///
    /// The copy is the directory, the agent, the model that was asked for and
    /// whether tool calls ask first. Not the session: this is a new
    /// conversation, and the agent assigns its own id on the first turn.
    pub(super) fn begin_task(
        &mut self,
        platform: &ThreadKey,
        text: &str,
        files: &[Attachment],
    ) -> Result<ThreadKey> {
        let parent = self.focused_key(platform)?;
        let key = self.create_task(&parent, task_title_from(text, files))?;
        self.store
            .set_focus(&platform.to_string(), key.task_id.as_deref())?;
        self.armed.remove(&platform.to_string());
        Ok(key)
    }

    /// A new task copied from `parent`, as [`Core::begin_task`] describes,
    /// without moving the chat's focus to it.
    pub(super) fn create_task(
        &mut self,
        parent_key: &ThreadKey,
        title: String,
    ) -> Result<ThreadKey> {
        let platform = parent_key.platform();
        let parent = self.state(parent_key)?;
        let id = self.next_task_id(&platform)?;
        let key = platform.with_task(Some(id));
        self.store.put(&crate::store::ThreadState {
            key: key.to_string(),
            session_id: None,
            cwd: parent.cwd,
            agent: parent.agent,
            model: None,
            requested_model: parent.requested_model,
            effort: None,
            requested_effort: parent.requested_effort,
            auto: parent.auto,
            title: Some(title.clone()),
        })?;
        self.titles.insert(key.clone(), title.clone());
        self.labeled.insert(platform.to_string(), true);
        tracing::info!(thread = %key, %title, "new task");
        Ok(key)
    }

    pub(super) fn next_task_id(&self, platform: &ThreadKey) -> Result<String> {
        let chat = platform.to_string();
        let prefix = format!("{chat}#t");
        let max = self
            .store
            .thread_keys(&chat)?
            .iter()
            .filter_map(|key| key.strip_prefix(&prefix))
            .filter_map(|n| n.parse::<u32>().ok())
            .max()
            .unwrap_or(0);
        Ok(format!("t{}", max + 1))
    }

    pub(super) fn tasks_of(&self, platform: &ThreadKey) -> Result<Vec<ThreadKey>> {
        let mut keys = self.chat_thread_keys(platform);
        if !keys.iter().any(|key| key.task_id.is_none()) {
            keys.push(platform.clone());
        }
        keys.sort_by_key(task_ord);
        Ok(keys)
    }

    pub(super) fn chat_thread_keys(&self, platform: &ThreadKey) -> Vec<ThreadKey> {
        self.store
            .thread_keys(&platform.to_string())
            .unwrap_or_default()
            .into_iter()
            .map(|stored| key_from_stored(platform, &stored))
            .collect()
    }

    /// Main, in focus, with every other task in the chat quiet.
    pub(super) fn main_needs_no_heading(&self, key: &ThreadKey) -> bool {
        if key.task_id.is_some() {
            return false;
        }
        if self.focused_key(&key.platform()).ok().as_ref() != Some(key) {
            return false;
        }
        !self
            .chat_thread_keys(&key.platform())
            .iter()
            .filter(|other| *other != key)
            .any(|other| {
                self.held.contains_key(other)
                    || self.wakeups.contains_key(other)
                    || self
                        .threads
                        .get(other)
                        .is_some_and(|t| t.turn_running || t.pending.is_some())
            })
    }

    pub(super) fn chat_is_labeled(&mut self, key: &ThreadKey) -> bool {
        let chat = key.platform().to_string();
        if let Some(known) = self.labeled.get(&chat) {
            return *known;
        }
        let many = self
            .store
            .thread_keys(&chat)
            .map(|keys| keys.len() > 1)
            .unwrap_or(false);
        self.labeled.insert(chat, many);
        many
    }

    /// The first line of a labeled message: the task's number, the same one
    /// `/tasks` lists it under, and its name.
    ///
    /// The number is what makes two tasks' replies tell apart at a glance in a
    /// chat where they interleave, and it is what you type to switch. A task
    /// you are not in also says how to get back to it, where replying works —
    /// otherwise its question or answer reads as though a plain message would
    /// reach it, and a plain message goes to the task in focus.
    pub(super) fn task_heading(&mut self, key: &ThreadKey) -> String {
        let mut heading = format!("[{}] {}", task_number(key), self.task_title(key));
        let routes = self
            .channel(key)
            .is_some_and(|channel| channel.routes_replies());
        if routes && self.focused_key(&key.platform()).ok().as_ref() != Some(key) {
            heading.push_str(" · reply to this to continue it");
        }
        heading
    }

    pub(super) fn task_title(&mut self, key: &ThreadKey) -> String {
        if let Some(title) = self.titles.get(key) {
            return title.clone();
        }
        let title = self
            .store
            .get(&key.to_string())
            .ok()
            .flatten()
            .and_then(|state| state.title)
            .filter(|title| !title.is_empty())
            .unwrap_or_else(|| match &key.task_id {
                Some(id) => id.clone(),
                None => "main".to_string(),
            });
        self.titles.insert(key.clone(), title.clone());
        title
    }

    pub(super) fn task_phase(&self, key: &ThreadKey) -> &'static str {
        if self.held.contains_key(key) {
            return "running";
        }
        match self.threads.get(key) {
            Some(thread)
                if (thread.turn_running || self.wakeups.contains_key(key))
                    && thread.pending.is_none() =>
            {
                "running"
            }
            _ => "waiting",
        }
    }

    // ---- schedules -----------------------------------------------------
}
