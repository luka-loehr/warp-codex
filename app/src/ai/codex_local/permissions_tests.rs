use std::path::PathBuf;

use serde_json::json;

use super::*;
use crate::settings::AgentModeCommandExecutionPredicate;

#[test]
fn unwraps_zsh_and_bash_login_wrappers() {
    assert_eq!(
        unwrap_shell_wrapper("/bin/zsh -lc 'python3 -c \"print(42)\"'"),
        "python3 -c \"print(42)\""
    );
    assert_eq!(
        unwrap_shell_wrapper("/bin/bash -c \"cargo test --workspace\""),
        "cargo test --workspace"
    );
    assert_eq!(
        unwrap_shell_wrapper("git status --short"),
        "git status --short"
    );
}

#[test]
fn evaluates_command_permissions_and_denylist_accurately() {
    let mut perms = CodexTurnPermissions::default();
    // Default GUI profile has execute_commands == AlwaysAsk
    assert!(!perms.should_autoapprove_command("ls -la", true));

    // AgentDecides allows read-only commands without redirection, denies unknown/mutating ones
    perms.profile.execute_commands = ActionPermission::AgentDecides;
    assert!(perms.should_autoapprove_command("git status", true));
    assert!(!perms.should_autoapprove_command("git status > out.txt", true));
    assert!(!perms.should_autoapprove_command("npm install", false));

    // Denylist blocks `rm` even under AlwaysAllow unless conversation auto-approve bypasses it
    perms.profile.execute_commands = ActionPermission::AlwaysAllow;
    assert!(perms.should_autoapprove_command("cargo check", false));
    assert!(!perms.should_autoapprove_command("rm -rf build", false));

    // Allowlist permits matching commands even under AlwaysAsk
    perms.profile.execute_commands = ActionPermission::AlwaysAsk;
    perms.profile.command_allowlist =
        vec![AgentModeCommandExecutionPredicate::new_regex("^cargo test").unwrap()];
    assert!(perms.should_autoapprove_command("cargo test --lib", false));
    assert!(!perms.should_autoapprove_command("cargo publish", false));

    // Conversation auto-approve (`Cmd+Shift+Enter`) overrides prompts when unsandboxed
    perms.autoexecute_any_action = true;
    assert!(perms.should_autoapprove_command("python3 build.py", false));
}

#[test]
fn evaluates_file_diff_permissions_accurately() {
    let mut perms = CodexTurnPermissions::default();
    let normal = vec![PathBuf::from("/tmp/src/main.rs")];
    // Default GUI profile has apply_code_diffs == AgentDecides, which prompts in CodeDiffView
    assert!(!perms.should_autoapprove_file_changes(&normal));

    perms.profile.apply_code_diffs = ActionPermission::AlwaysAllow;
    assert!(perms.should_autoapprove_file_changes(&normal));

    // Protected MCP config paths always prompt even under AlwaysAllow
    let mcp_cfg = vec![PathBuf::from("/Users/luka/.mcp.json")];
    assert!(!perms.should_autoapprove_file_changes(&mcp_cfg));
}

#[test]
fn parses_unified_diff_into_v4a_hunks() {
    let diff = "@@ -1,5 +1,5 @@ fn demo()\n line one\n-line two\n+LINE TWO UPDATED\n line three\n-line four\n+LINE FOUR UPDATED\n line five\n";
    let hunks = parse_unified_diff_to_v4a_hunks(diff);
    assert_eq!(hunks.len(), 2);
    assert_eq!(hunks[0].change_context, vec!["fn demo()".to_owned()]);
    assert_eq!(hunks[0].pre_context, "line one");
    assert_eq!(hunks[0].old, "line two");
    assert_eq!(hunks[0].new, "LINE TWO UPDATED");
    assert_eq!(hunks[0].post_context, "line three");

    assert_eq!(hunks[1].old, "line four");
    assert_eq!(hunks[1].new, "LINE FOUR UPDATED");
    assert_eq!(hunks[1].post_context, "line five");

    let changes = vec![json!({
        "path": "hello.txt",
        "kind": { "type": "update", "move_path": null },
        "diff": diff,
    })];
    let (proto, paths) = build_apply_file_diffs_from_codex_changes(&changes, "/tmp/demo");
    assert_eq!(paths, vec![PathBuf::from("/tmp/demo/hello.txt")]);
    assert_eq!(proto.v4a_updates.len(), 1);
    assert_eq!(proto.v4a_updates[0].hunks.len(), 2);
}
