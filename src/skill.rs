//! `omatether skill install`: put the skill that teaches agents the control
//! CLI where each installed agent looks for skills.
//!
//! One copy, symlinked into every skills directory that already exists, the
//! way the other skills on an Omarchy machine are installed. A directory that
//! does not exist means that agent is not installed (or keeps skills
//! elsewhere), and creating it would be guessing.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

/// The skill, compiled in so a packaged binary needs no source tree.
const SKILL: &str = include_str!("../contrib/skill/omatether/SKILL.md");
const NAME: &str = "omatether";

/// Where agents look for skills, relative to `$HOME`. Every agent but
/// Claude Code reads the shared `.agents/skills`; Claude reads only its own.
const SKILL_DIRS: &[&str] = &[".agents/skills", ".claude/skills"];

pub fn install(data_home: &Path) -> Result<()> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .context("HOME is not set")?;
    let source = data_home.join("omatether/skill").join(NAME);
    std::fs::create_dir_all(&source).with_context(|| format!("creating {}", source.display()))?;
    std::fs::write(source.join("SKILL.md"), SKILL)?;
    println!("skill    {}", source.display());

    let mut linked = 0;
    for dir in SKILL_DIRS.iter().map(|dir| home.join(dir)) {
        if !dir.is_dir() {
            continue;
        }
        let link = dir.join(NAME);
        match std::fs::symlink_metadata(&link) {
            Ok(meta) if meta.file_type().is_symlink() => {
                if std::fs::read_link(&link).ok().as_deref() == Some(source.as_path()) {
                    println!("present  {}", link.display());
                    linked += 1;
                    continue;
                }
                std::fs::remove_file(&link)?;
            }
            Ok(_) => {
                println!(
                    "skipped  {} — something that is not our link is already there",
                    link.display()
                );
                continue;
            }
            Err(_) => {}
        }
        std::os::unix::fs::symlink(&source, &link)
            .with_context(|| format!("linking {}", link.display()))?;
        println!("linked   {}", link.display());
        linked += 1;
    }
    if linked == 0 {
        println!(
            "No agent skills directory found under {}. Link {} into your agent's \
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
        assert!(SKILL.starts_with("---\nname: omatether\n"));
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
