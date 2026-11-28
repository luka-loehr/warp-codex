use std::path::{Path, PathBuf};

use serde_json::Value;
use warp_completer::parsers::simple::{command_without_leading_env_vars, decompose_command};
use warp_multi_agent_api::message::tool_call::{ApplyFileDiffs, apply_file_diffs};
use warp_util::path::EscapeChar;

use crate::ai::execution_profiles::{
    AIExecutionProfile, ActionPermission, AskUserQuestionPermission,
};
use crate::ai::mcp::mcp_provider_from_file_path;

/// Snapshot of Warp's active `AIExecutionProfile` and conversation auto-approve state captured on
/// the UI thread when `RequestParams` is constructed.
#[derive(Clone, Debug)]
pub struct CodexTurnPermissions {
    pub autoexecute_any_action: bool,
    pub bypass_user_denylist_on_auto_approve: bool,
    pub is_sandboxed: bool,
    pub profile: AIExecutionProfile,
}

impl Default for CodexTurnPermissions {
    fn default() -> Self {
        Self {
            autoexecute_any_action: false,
            bypass_user_denylist_on_auto_approve: true,
            is_sandboxed: false,
            profile: AIExecutionProfile::default(),
        }
    }
}

impl CodexTurnPermissions {
    /// Evaluates whether a shell command may run without prompting the user, matching
    /// `BlocklistAIPermissions::can_autoexecute_command` 1:1.
    pub fn should_autoapprove_command(&self, clean_command: &str, is_read_only: bool) -> bool {
        let escape_char = EscapeChar::Backslash;
        let normalized = clean_command.replace("\\\n", " ");
        let (subcommands, contains_redirection) = decompose_command(&normalized, escape_char);
        let denylist_targets: Vec<String> = subcommands
            .iter()
            .map(|sub| {
                command_without_leading_env_vars(sub, escape_char)
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| sub.clone())
            })
            .collect();

        let bypass_denylist = self.autoexecute_any_action
            && !self.is_sandboxed
            && self.bypass_user_denylist_on_auto_approve;

        if !bypass_denylist
            && denylist_targets.iter().any(|cmd| {
                self.profile
                    .command_denylist
                    .iter()
                    .any(|pred| pred.matches(cmd))
            })
        {
            return false;
        }

        if self.autoexecute_any_action {
            return true;
        }

        let all_allowlisted = !subcommands.is_empty()
            && subcommands.iter().all(|sub| {
                self.profile
                    .command_allowlist
                    .iter()
                    .any(|allow| allow.matches(sub))
            });

        match self.profile.execute_commands {
            ActionPermission::AlwaysAllow => true,
            ActionPermission::AlwaysAsk => all_allowlisted,
            ActionPermission::AgentDecides | ActionPermission::Unknown => {
                if contains_redirection {
                    return false;
                }
                all_allowlisted || is_read_only
            }
        }
    }

    /// Evaluates whether file changes may be written without prompting via `CodeDiffView`,
    /// matching `BlocklistAIPermissions::can_write_files` 1:1.
    pub fn should_autoapprove_file_changes(&self, paths: &[PathBuf]) -> bool {
        if !self.is_sandboxed
            && paths
                .iter()
                .any(|p| mcp_provider_from_file_path(p).is_some())
        {
            return false;
        }

        if self.autoexecute_any_action {
            return true;
        }

        matches!(self.profile.apply_code_diffs, ActionPermission::AlwaysAllow)
    }

    /// Evaluates whether Codex is permitted to pause and ask the user interactive questions via
    /// `AskUserQuestionView`.
    pub fn should_ask_user_question(&self) -> bool {
        match self.profile.ask_user_question {
            AskUserQuestionPermission::Never => false,
            AskUserQuestionPermission::AskExceptInAutoApprove => !self.autoexecute_any_action,
            AskUserQuestionPermission::AlwaysAsk | AskUserQuestionPermission::Unknown => true,
        }
    }
}

/// Strips outer POSIX login-shell wrappers injected by Codex (`/bin/zsh -lc '...'`,
/// `/bin/bash -c "..."`, `/usr/bin/env zsh -lc '...'`) so Warp's command card displays the actual
/// command and Warp's default shell denylist (`zsh`, `bash`, `sh`) evaluates the inner command.
pub fn unwrap_shell_wrapper(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }

    let Ok(tokens) = shell_words::split(trimmed) else {
        return trimmed.to_owned();
    };
    if tokens.len() < 3 {
        return trimmed.to_owned();
    }

    let mut idx = 0;
    if Path::new(&tokens[idx]).file_name().and_then(|s| s.to_str()) == Some("env") {
        idx += 1;
        while idx < tokens.len() && tokens[idx].contains('=') && !tokens[idx].starts_with('-') {
            idx += 1;
        }
    }
    if idx >= tokens.len() {
        return trimmed.to_owned();
    }

    let bin_name = Path::new(&tokens[idx])
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    if !matches!(bin_name, "zsh" | "bash" | "sh" | "dash" | "fish" | "ksh") {
        return trimmed.to_owned();
    }
    idx += 1;

    let mut saw_c_flag = false;
    while idx < tokens.len() {
        let arg = tokens[idx].as_str();
        if arg == "-c" || arg == "-lc" || arg == "-cl" || arg == "-ic" || arg == "-ilc" {
            saw_c_flag = true;
            idx += 1;
            break;
        } else if arg == "-l" || arg == "-i" {
            idx += 1;
        } else {
            return trimmed.to_owned();
        }
    }

    if saw_c_flag && idx + 1 == tokens.len() && !tokens[idx].trim().is_empty() {
        tokens[idx].clone()
    } else {
        trimmed.to_owned()
    }
}

/// Determines whether a Codex command is strictly read-only using Codex's structured
/// `commandActions` parse plus Warp's redirection check.
pub fn is_codex_command_read_only(clean_cmd: &str, command_actions: Option<&[Value]>) -> bool {
    let normalized = clean_cmd.replace("\\\n", " ");
    let (_, contains_redirection) = decompose_command(&normalized, EscapeChar::Backslash);
    if contains_redirection {
        return false;
    }

    if let Some(actions) = command_actions
        && !actions.is_empty()
    {
        return actions.iter().all(|a| {
            matches!(
                a.get("type").and_then(Value::as_str),
                Some("read" | "listFiles" | "search")
            )
        });
    }

    false
}

/// Converts Codex `fileChange` entries (`add`, `delete`, and `update` unified diffs) into Warp's
/// `ApplyFileDiffs` proto (including `V4aFileUpdate` hunks with `LineData` so `CodeDiffView`
/// highlights, edits, saves, and reverts cleanly).
pub fn build_apply_file_diffs_from_codex_changes(
    changes: &[Value],
    cwd: &str,
) -> (ApplyFileDiffs, Vec<PathBuf>) {
    let mut out = ApplyFileDiffs {
        summary: "Proposed file changes".to_owned(),
        ..Default::default()
    };
    let mut paths = Vec::new();
    let base_dir = Path::new(cwd);

    for ch in changes {
        let raw_path = ch["path"].as_str().unwrap_or_default().trim();
        if raw_path.is_empty() {
            continue;
        }
        let resolved_path = resolve_change_path(raw_path, base_dir);
        let resolved_str = resolved_path.to_string_lossy().into_owned();
        paths.push(resolved_path);

        let kind_obj = &ch["kind"];
        let kind_type = kind_obj
            .get("type")
            .and_then(Value::as_str)
            .or_else(|| kind_obj.as_str())
            .unwrap_or("update");
        let move_to = kind_obj
            .get("move_path")
            .or_else(|| kind_obj.get("movePath"))
            .and_then(Value::as_str)
            .map(|p| {
                resolve_change_path(p, base_dir)
                    .to_string_lossy()
                    .into_owned()
            })
            .unwrap_or_default();
        if !move_to.is_empty() {
            paths.push(PathBuf::from(&move_to));
        }

        let diff_text = ch["diff"].as_str().unwrap_or_default();

        match kind_type {
            "add" => {
                out.new_files.push(apply_file_diffs::NewFile {
                    file_path: resolved_str,
                    content: strip_added_unified_diff_markers(diff_text),
                    allow_overwrite: true,
                });
            }
            "delete" => {
                out.deleted_files.push(apply_file_diffs::DeleteFile {
                    file_path: resolved_str,
                });
            }
            _ => {
                let hunks = parse_unified_diff_to_v4a_hunks(diff_text);
                if !hunks.is_empty() {
                    out.v4a_updates.push(apply_file_diffs::V4aFileUpdate {
                        file_path: resolved_str,
                        move_to,
                        hunks,
                    });
                } else {
                    out.diffs.push(apply_file_diffs::FileDiff {
                        file_path: resolved_str,
                        search: String::new(),
                        replace: diff_text.to_owned(),
                    });
                }
            }
        }
    }

    (out, paths)
}

fn resolve_change_path(raw: &str, base_dir: &Path) -> PathBuf {
    let p = Path::new(raw);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        base_dir.join(p)
    }
}

fn strip_added_unified_diff_markers(diff_text: &str) -> String {
    let lines: Vec<&str> = diff_text.lines().collect();
    if lines.first().is_some_and(|l| l.starts_with("@@")) {
        let mut out = String::new();
        for line in lines.into_iter().skip(1) {
            if line.starts_with("\\ No newline") {
                continue;
            }
            let clean = line.strip_prefix('+').unwrap_or(line);
            out.push_str(clean);
            out.push('\n');
        }
        if !diff_text.ends_with('\n') && out.ends_with('\n') {
            out.pop();
        }
        out
    } else {
        diff_text.to_owned()
    }
}

/// Parses standard unified diff hunks (`@@ -l,s +l,s @@ optional_ctx`) emitted by `codex
/// app-server` into Warp's `V4aFileUpdate::Hunk` entries. If a unified hunk contains multiple
/// non-contiguous `-`/`+` edits separated by context lines, splits them into crisp sub-hunks so
/// `V4AHunk` (`pre_context` -> `old` -> `new` -> `post_context`) matches 100% accurately.
pub fn parse_unified_diff_to_v4a_hunks(
    diff_text: &str,
) -> Vec<apply_file_diffs::v4a_file_update::Hunk> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum DiffLineKind {
        Context,
        Remove,
        Add,
    }

    let mut raw_hunks: Vec<(Option<String>, Vec<(DiffLineKind, String)>)> = Vec::new();
    for line in diff_text.lines() {
        if line.starts_with("--- ") || line.starts_with("+++ ") {
            continue;
        }
        if let Some(rest) = line.strip_prefix("@@") {
            let header_ctx = rest
                .find("@@")
                .map(|idx| rest[idx + 2..].trim().to_owned())
                .filter(|s| !s.is_empty());
            raw_hunks.push((header_ctx, Vec::new()));
            continue;
        }
        if line.starts_with("\\ No newline") {
            continue;
        }
        if raw_hunks.is_empty() {
            raw_hunks.push((None, Vec::new()));
        }
        let Some((_, entries)) = raw_hunks.last_mut() else {
            continue;
        };
        if let Some(removed) = line.strip_prefix('-') {
            entries.push((DiffLineKind::Remove, removed.to_owned()));
        } else if let Some(added) = line.strip_prefix('+') {
            entries.push((DiffLineKind::Add, added.to_owned()));
        } else {
            let ctx_line = line.strip_prefix(' ').unwrap_or(line);
            entries.push((DiffLineKind::Context, ctx_line.to_owned()));
        }
    }

    let mut v4a_hunks = Vec::new();
    for (header_ctx, entries) in raw_hunks {
        let mut idx = 0;
        let mut pre_ctx: Vec<String> = Vec::new();
        let mut first_in_group = true;

        while idx < entries.len() {
            while idx < entries.len() && entries[idx].0 == DiffLineKind::Context {
                pre_ctx.push(entries[idx].1.clone());
                idx += 1;
            }
            if idx >= entries.len() {
                break;
            }

            let mut old_lines: Vec<String> = Vec::new();
            let mut new_lines: Vec<String> = Vec::new();
            while idx < entries.len() && entries[idx].0 != DiffLineKind::Context {
                match entries[idx].0 {
                    DiffLineKind::Remove => old_lines.push(entries[idx].1.clone()),
                    DiffLineKind::Add => new_lines.push(entries[idx].1.clone()),
                    DiffLineKind::Context => unreachable!(),
                }
                idx += 1;
            }

            let mut post_ctx: Vec<String> = Vec::new();
            let mut lookahead = idx;
            while lookahead < entries.len() && entries[lookahead].0 == DiffLineKind::Context {
                post_ctx.push(entries[lookahead].1.clone());
                lookahead += 1;
            }

            // Keep up to 3 lines of surrounding context so consecutive sub-edits anchor cleanly.
            let pre_slice: Vec<String> = if pre_ctx.len() > 3 {
                pre_ctx[pre_ctx.len() - 3..].to_vec()
            } else {
                pre_ctx.clone()
            };
            let post_slice: Vec<String> = post_ctx.iter().take(3).cloned().collect();

            let change_context = if first_in_group {
                header_ctx.iter().cloned().collect()
            } else {
                Vec::new()
            };
            first_in_group = false;

            v4a_hunks.push(apply_file_diffs::v4a_file_update::Hunk {
                change_context,
                pre_context: pre_slice.join("\n"),
                old: old_lines.join("\n"),
                new: new_lines.join("\n"),
                post_context: post_slice.join("\n"),
                line_data: Some(apply_file_diffs::v4a_file_update::hunk::LineData {
                    pre_context: pre_slice,
                    old: old_lines,
                    new: new_lines.clone(),
                    post_context: post_slice,
                }),
            });

            // Advance pre_ctx as if the replacement has already been applied on disk.
            pre_ctx.extend(new_lines);
        }
    }

    v4a_hunks
}

#[cfg(test)]
#[path = "permissions_tests.rs"]
mod tests;
