//! `omatether skill install`: put the skill that teaches agents the control
//! CLI where each installed agent looks for skills.
//!
//! One copy, symlinked into every skills directory that already exists, the
//! way the other skills on an Omarchy machine are installed. A directory that
//! does not exist means that agent is not installed (or keeps skills
//! elsewhere), and creating it would be guessing.

use std::path::Path;

use anyhow::{Context, Result};

/// The skill, compiled in so a packaged binary needs no source tree.
const SKILL: &str = include_str!("../contrib/skill/omatether/SKILL.md");
const NAME: &str = "omatether";

/// Where agents look for skills, relative to `$HOME`. Every agent but
/// Claude Code reads the shared `.agents/skills`; Claude reads only its own.
const SKILL_DIRS: &[&str] = &[".agents/skills", ".claude/skills"];

pub fn install(data_home: &Path) -> Result<()> {
    let home = crate::platform::home_dir().context("home directory is not set")?;
    let source = data_home.join("omatether").join("skill").join(NAME);
    std::fs::create_dir_all(&source).with_context(|| format!("creating {}", source.display()))?;
    std::fs::write(source.join("SKILL.md"), SKILL)?;
    println!("skill    {}", source.display());

    let mut linked = 0;
    for dir in SKILL_DIRS.iter().map(|dir| home.join(dir)) {
        if !dir.is_dir() {
            continue;
        }
        let target = dir.join(NAME);
        #[cfg(unix)]
        {
            match std::fs::symlink_metadata(&target) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    if std::fs::read_link(&target).ok().as_deref() == Some(source.as_path()) {
                        println!("present  {}", target.display());
                        linked += 1;
                        continue;
                    }
                    std::fs::remove_file(&target)?;
                }
                Ok(_) => {
                    println!(
                        "skipped  {} — something that is not our link is already there",
                        target.display()
                    );
                    continue;
                }
                Err(_) => {}
            }
            std::os::unix::fs::symlink(&source, &target)
                .with_context(|| format!("linking {}", target.display()))?;
            println!("linked   {}", target.display());
            linked += 1;
        }
        #[cfg(not(unix))]
        {
            // Symlinks on Windows require Developer Mode or elevation; write
            // SKILL.md directly into each discovered skills directory.
            std::fs::create_dir_all(&target)
                .with_context(|| format!("creating {}", target.display()))?;
            std::fs::write(target.join("SKILL.md"), SKILL)
                .with_context(|| format!("writing {}", target.join("SKILL.md").display()))?;
            println!("copied   {}", target.display());
            linked += 1;
        }
    }
    if linked == 0 {
        println!(
            "No agent skills directory found under {}. Copy or link {} into your agent's \
             skills directory by hand.",
            home.display(),
            source.display()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_skill_names_itself_and_the_commands_it_teaches() {
        let mut lines = SKILL.lines();
        assert_eq!(lines.next(), Some("---"));
        assert_eq!(lines.next(), Some("name: omatether"));
        for command in [
            "task list",
            "task new",
            "task switch",
            "task close",
            "cd",
            "agent list",
            "model",
            "effort",
            "handoff",
            "send",
            "schedule add",
            "schedule list",
            "schedule cancel",
        ] {
            assert!(SKILL.contains(&format!("omatether {command}")), "{command}");
        }
    }

    /// The Agent Skills spec caps `description` at 1024 characters, and an
    /// agent that enforces it drops the whole skill: crush 0.105 logged
    /// "description exceeds 1024 characters" for every turn and never loaded
    /// it, so its agents could not reach `omatether task …` at all.
    #[test]
    fn the_description_fits_the_skills_spec() {
        let description = SKILL
            .lines()
            .find_map(|line| line.strip_prefix("description: "))
            .expect("a description line");
        let length = description.chars().count();
        assert!(length <= 1024, "description is {length} characters");
    }
}
