use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;

use ::ai::agent::action_result::{
    AIAgentActionResultType, AskUserQuestionAnswerItem, AskUserQuestionResult,
    RequestCommandOutputResult, RequestFileEditsResult,
};
use base64::Engine as _;
use futures::FutureExt;
use futures::future::BoxFuture;
use prost_types::FieldMask;
use serde_json::{Value, json};
use uuid::Uuid;
use warp_multi_agent_api::client_action::{AddMessagesToTask, AppendToMessageContent, CreateTask};
use warp_multi_agent_api::message::tool_call::{
    CallMcpTool, RunShellCommand, Subagent, Tool, subagent,
};
use warp_multi_agent_api::message::tool_call_result::Result as ToolResult;
use warp_multi_agent_api::message::update_todos::Operation as TodoOperation;
use warp_multi_agent_api::message::{
    AgentOutput, AgentReasoning, Message as MessageKind, RequestMetadata as ProtoRequestMetadata,
    ToolCall, ToolCallResult, UpdateTodos,
};
use warp_multi_agent_api::response_event::stream_finished::ConversationUsageMetadata;
use warp_multi_agent_api::response_event::{
    ClientActions, StreamFinished, StreamInit, Type as EventType, stream_finished,
};
use warp_multi_agent_api::{
    ApplyFileDiffsResult, AskUserQuestion, CallMcpToolResult, ChargedUsage, ClientAction,
    CreateTodoList, InferenceUsage, MarkTodosCompleted, Message, RequestCharges, ResponseEvent,
    RunShellCommandResult, ShellCommandFinished, Task, TodoItem, TokenCount,
    apply_file_diffs_result, ask_user_question, call_mcp_tool_result, client_action,
    run_shell_command_result,
};

use super::permissions::{
    CodexTurnPermissions, build_apply_file_diffs_from_codex_changes, is_codex_command_read_only,
    unwrap_shell_wrapper,
};
use super::rpc::{
    ActiveTurnGuard, CodexClient, ThreadEvent, ThreadSubscription, acquire_agent_client,
    bind_thread_affinity,
};
use super::split_model_and_effort;
use crate::ai::agent::api::{RequestParams, ResponseStream, serde_json_to_prost};
use crate::ai::agent::{AIAgentAttachment, AIAgentContext, AIAgentInput, UserQueryMode};
use crate::server::server_api::AIApiError;

const AGENT_OUTPUT_TEXT_PATH: &str = "agent_output.text";
const AGENT_REASONING_TEXT_PATH: &str = "agent_reasoning.reasoning";

#[derive(Clone, Copy, PartialEq, Eq)]
enum ActiveTextKind {
    Output,
    Reasoning,
}

struct OpenTextState {
    kind: ActiveTextKind,
    codex_item_id: String,
    warp_message_id: String,
}

#[derive(Clone)]
struct TrackedItem {
    warp_action_id: String,
    clean_command: Option<String>,
    is_read_only: bool,
}

/// Live turn state preserved across stream segments whenever Codex pauses on a Warp UI approval
/// card (`RequestedCommandView`, `CodeDiffView`, or `AskUserQuestionView`).
struct TurnCarryState {
    client: Arc<CodexClient>,
    _turn_guard: ActiveTurnGuard,
    sub: ThreadSubscription,
    buffered_events: VecDeque<ThreadEvent>,
    thread_id: String,
    turn_id: String,
    resolved_model: String,
    selected_model: Option<String>,
    cwd: String,
    tracked_items: HashMap<String, TrackedItem>,
    tracked_file_changes: HashMap<String, Vec<Value>>,
    todo_list_id: Option<String>,
    last_in_tokens: u64,
    last_cached_tokens: u64,
    last_out_tokens: u64,
    context_window: u64,
}

struct ParkedCommandApproval {
    req_id: Value,
    codex_item_id: String,
    clean_command: String,
    carry: TurnCarryState,
}

struct ParkedFileChangeApproval {
    req_id: Value,
    codex_item_id: String,
    carry: TurnCarryState,
}

enum QuestionCallbackKind {
    UserInput,
    Permissions { requested_permissions: Value },
    McpElicitation,
}

struct ParkedQuestionApproval {
    action_id: String,
    req_id: Value,
    kind: QuestionCallbackKind,
    carry: TurnCarryState,
}

static PARKED_COMMANDS: OnceLock<Mutex<HashMap<String, ParkedCommandApproval>>> = OnceLock::new();
static PARKED_FILE_CHANGES: OnceLock<Mutex<HashMap<String, ParkedFileChangeApproval>>> =
    OnceLock::new();
static PARKED_QUESTIONS_BY_THREAD: OnceLock<Mutex<HashMap<String, ParkedQuestionApproval>>> =
    OnceLock::new();
static RESUMABLE_TURNS: OnceLock<Mutex<HashMap<String, TurnCarryState>>> = OnceLock::new();

fn parked_commands() -> &'static Mutex<HashMap<String, ParkedCommandApproval>> {
    PARKED_COMMANDS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn parked_file_changes() -> &'static Mutex<HashMap<String, ParkedFileChangeApproval>> {
    PARKED_FILE_CHANGES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn parked_questions_by_thread() -> &'static Mutex<HashMap<String, ParkedQuestionApproval>> {
    PARKED_QUESTIONS_BY_THREAD.get_or_init(|| Mutex::new(HashMap::new()))
}

static LIVE_COMMAND_OUTPUTS: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();

fn resumable_turns() -> &'static Mutex<HashMap<String, TurnCarryState>> {
    RESUMABLE_TURNS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn live_command_outputs() -> &'static Mutex<HashMap<String, String>> {
    LIVE_COMMAND_OUTPUTS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn live_command_output(action_id: &str) -> Option<String> {
    live_command_outputs()
        .lock()
        .ok()
        .and_then(|map| map.get(action_id).cloned())
}

/// Returns `true` if `action_id` is an interactive Codex shell command waiting for user approval.
pub fn has_parked_command(action_id: &str) -> bool {
    parked_commands()
        .lock()
        .ok()
        .is_some_and(|m| m.contains_key(action_id))
}

/// Returns `true` if `action_id` is an interactive Codex file diff waiting for user approval.
pub fn has_parked_file_change(action_id: &str) -> bool {
    parked_file_changes()
        .lock()
        .ok()
        .is_some_and(|m| m.contains_key(action_id))
}

/// Invoked by `ShellCommandExecutor::execute` when the user clicks `Run` (or `Run & Auto-approve`)
/// on a command card proposed by Codex.
/// - Returns `Some(fut)` if the command is unedited: approves the waiting `codex app-server`
///   request, streams until the command finishes inside Codex, parks the resumed turn for the
///   follow-up stream segment, and resolves with `(output, exit_code)`.
/// - Returns `None` if no parked Codex command matches `action_id`, OR if the user edited the
///   command in Warp (`Cmd+E`), in which case we decline + interrupt Codex's original command so
///   Warp executes the user's edited command in Warp's PTY and sends its output in the next turn.
pub fn try_execute_parked_command(
    action_id: &str,
    accepted_command: &str,
) -> Option<BoxFuture<'static, (String, i32)>> {
    let parked = parked_commands().lock().ok()?.remove(action_id)?;

    if accepted_command.trim() != parked.clean_command.trim() {
        std::thread::Builder::new()
            .name("warp-codex-edit-decline".to_owned())
            .spawn(move || {
                let _ = parked
                    .carry
                    .client
                    .reply_to_server_request(parked.req_id, json!({ "decision": "decline" }));
                let _ = futures::executor::block_on(interrupt_turn(
                    &parked.carry.client,
                    &parked.carry.thread_id,
                    &parked.carry.turn_id,
                ));
            })
            .ok();
        return None;
    }

    let action_id_owned = action_id.to_owned();
    Some(Box::pin(async move {
        let mut carry = parked.carry;
        carry.tracked_items.remove(&parked.codex_item_id);

        if let Err(err) = carry
            .client
            .reply_to_server_request(parked.req_id, json!({ "decision": "accept" }))
        {
            return (format!("Failed to approve Codex command: {err}"), 1);
        }

        if let Ok(mut out_map) = live_command_outputs().lock() {
            out_map.insert(action_id_owned.clone(), String::new());
        }

        let mut streamed_delta = String::new();
        let mut final_output: Option<String> = None;
        let mut exit_code: i32 = 0;
        let mut deferred: VecDeque<ThreadEvent> = VecDeque::new();

        loop {
            let Some(ev) = next_carry_event(&mut carry).await else {
                break;
            };
            match ev {
                ThreadEvent::ServerRequest { id, method, params } => {
                    let same_item = params.get("itemId").and_then(Value::as_str)
                        == Some(parked.codex_item_id.as_str());
                    if same_item
                        && matches!(
                            method.as_str(),
                            "item/commandExecution/requestApproval" | "execCommandApproval"
                        )
                    {
                        let _ = carry
                            .client
                            .reply_to_server_request(id, json!({ "decision": "accept" }));
                    } else {
                        deferred.push_back(ThreadEvent::ServerRequest { id, method, params });
                    }
                }
                ThreadEvent::Notification { method, params } => match method.as_str() {
                    "item/commandExecution/outputDelta"
                        if params["itemId"].as_str() == Some(parked.codex_item_id.as_str()) =>
                    {
                        if let Some(d) = params["delta"].as_str() {
                            streamed_delta.push_str(d);
                            if let Ok(mut out_map) = live_command_outputs().lock() {
                                out_map.insert(action_id_owned.clone(), streamed_delta.clone());
                            }
                        }
                    }
                    "item/completed"
                        if params["item"]["id"].as_str() == Some(parked.codex_item_id.as_str()) =>
                    {
                        let item = &params["item"];
                        if let Some(agg) = item["aggregatedOutput"].as_str() {
                            final_output = Some(agg.to_owned());
                        }
                        exit_code =
                            item["exitCode"]
                                .as_i64()
                                .map(|c| c as i32)
                                .unwrap_or_else(|| {
                                    i32::from(item["status"].as_str() == Some("failed"))
                                });
                        break;
                    }
                    "turn/completed" => {
                        deferred.push_back(ThreadEvent::Notification { method, params });
                        break;
                    }
                    _ => {
                        deferred.push_back(ThreadEvent::Notification { method, params });
                    }
                },
            }
        }

        if let Ok(mut out_map) = live_command_outputs().lock() {
            out_map.remove(&action_id_owned);
        }

        deferred.append(&mut carry.buffered_events);
        carry.buffered_events = deferred;

        let tid = carry.thread_id.clone();
        if let Ok(mut map) = resumable_turns().lock() {
            map.insert(tid, carry);
        }

        (final_output.unwrap_or(streamed_delta), exit_code)
    }))
}

/// Invoked by `RequestFileEditsExecutor::execute` when the user accepts a `CodeDiffView` card.
/// Approves Codex's pending `fileChange` request against the untouched file first (~15ms), parks
/// the resumed turn for `Stream 2`, and resolves so `CodeDiffView::accept_and_save` persists any
/// user buffer edits and records pre-edit base snapshots for `Revert`.
pub fn accept_parked_file_change(action_id: &str) -> Option<BoxFuture<'static, ()>> {
    let parked = parked_file_changes().lock().ok()?.remove(action_id)?;

    Some(Box::pin(async move {
        let mut carry = parked.carry;
        carry.tracked_file_changes.remove(&parked.codex_item_id);

        if carry
            .client
            .reply_to_server_request(parked.req_id, json!({ "decision": "accept" }))
            .is_err()
        {
            return;
        }

        let mut deferred: VecDeque<ThreadEvent> = VecDeque::new();
        loop {
            let Some(ev) = next_carry_event(&mut carry).await else {
                break;
            };
            match ev {
                ThreadEvent::Notification { method, params }
                    if method == "item/completed"
                        && params["item"]["id"].as_str() == Some(parked.codex_item_id.as_str()) =>
                {
                    break;
                }
                ThreadEvent::Notification { method, params } if method == "turn/completed" => {
                    deferred.push_back(ThreadEvent::Notification { method, params });
                    break;
                }
                other => {
                    deferred.push_back(other);
                }
            }
        }
        deferred.append(&mut carry.buffered_events);
        carry.buffered_events = deferred;

        let tid = carry.thread_id.clone();
        if let Ok(mut map) = resumable_turns().lock() {
            map.insert(tid, carry);
        }
    }))
}

/// Invoked when the user rejects (`Ctrl+C`) or cancels a pending Warp action card. Replies
/// `"cancel"` to the waiting Codex approval callback and interrupts the paused Codex turn cleanly.
pub fn cancel_parked_action(action_id: &str) {
    if let Some(parked) = parked_commands()
        .lock()
        .ok()
        .and_then(|mut m| m.remove(action_id))
    {
        spawn_cancel_cleanup(
            parked.carry.client.clone(),
            Some((parked.req_id, json!({ "decision": "cancel" }))),
            parked.carry.thread_id.clone(),
            parked.carry.turn_id.clone(),
        );
        return;
    }

    if let Some(parked) = parked_file_changes()
        .lock()
        .ok()
        .and_then(|mut m| m.remove(action_id))
    {
        spawn_cancel_cleanup(
            parked.carry.client.clone(),
            Some((parked.req_id, json!({ "decision": "cancel" }))),
            parked.carry.thread_id.clone(),
            parked.carry.turn_id.clone(),
        );
        return;
    }

    let maybe_question = parked_questions_by_thread().lock().ok().and_then(|mut m| {
        let tid = m
            .iter()
            .find(|(_, q)| q.action_id == action_id)
            .map(|(k, _)| k.clone())?;
        m.remove(&tid)
    });
    if let Some(parked) = maybe_question {
        let fallback = match parked.kind {
            QuestionCallbackKind::UserInput => json!({ "answers": {} }),
            QuestionCallbackKind::Permissions { .. } => {
                json!({ "permissions": {}, "scope": "turn" })
            }
            QuestionCallbackKind::McpElicitation => json!({ "action": "cancel" }),
        };
        spawn_cancel_cleanup(
            parked.carry.client.clone(),
            Some((parked.req_id, fallback)),
            parked.carry.thread_id.clone(),
            parked.carry.turn_id.clone(),
        );
    }
}

fn spawn_cancel_cleanup(
    client: Arc<CodexClient>,
    reply: Option<(Value, Value)>,
    thread_id: String,
    turn_id: String,
) {
    std::thread::Builder::new()
        .name("warp-codex-cancel".to_owned())
        .spawn(move || {
            if let Some((req_id, payload)) = reply {
                let _ = client.reply_to_server_request(req_id, payload);
            }
            let _ = futures::executor::block_on(interrupt_turn(&client, &thread_id, &turn_id));
        })
        .ok();
}

async fn next_carry_event(carry: &mut TurnCarryState) -> Option<ThreadEvent> {
    if let Some(ev) = carry.buffered_events.pop_front() {
        return Some(ev);
    }
    carry.sub.rx.recv().await.ok()
}

pub async fn generate_codex_multi_agent_output(
    params: RequestParams,
    cancellation_rx: futures::channel::oneshot::Receiver<()>,
) -> ResponseStream {
    let (tx, rx) = async_channel::unbounded::<Result<ResponseEvent, Arc<AIApiError>>>();

    std::thread::Builder::new()
        .name("warp-codex-turn".to_owned())
        .spawn(move || {
            futures::executor::block_on(drive_codex_turn(params, cancellation_rx, tx));
        })
        .ok();

    Box::pin(rx)
}

async fn drive_codex_turn(
    params: RequestParams,
    cancellation_rx: futures::channel::oneshot::Receiver<()>,
    tx: async_channel::Sender<Result<ResponseEvent, Arc<AIApiError>>>,
) {
    let is_new_conversation = params.conversation_token.is_none();
    let existing_tid = params
        .conversation_token
        .as_ref()
        .map(|t| t.as_str().to_owned())
        .filter(|s| !s.is_empty());
    let forked_from_tid = params
        .forked_from_conversation_token
        .as_ref()
        .map(|t| t.as_str().to_owned())
        .filter(|s| !s.is_empty());

    let root_task_id = params
        .tasks
        .first()
        .map(|t| t.id.clone())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let mut permissions = params.codex_permissions.clone().unwrap_or_default();
    if params.autonomy_level == warp_multi_agent_api::AutonomyLevel::Unsupervised {
        permissions.autoexecute_any_action = true;
    }

    let extracted = extract_turn_inputs(&params);
    let (selected_model, selected_effort) = split_model_and_effort(params.model.as_str());
    let request_id = Uuid::new_v4().to_string();

    // 1. Check if this request is continuing an in-flight parked turn (after command execution,
    //    file diff acceptance, or user question submission).
    if let Some(ref tid) = existing_tid {
        if !extracted.has_explicit_user_query {
            if let Some(parked_q) = parked_questions_by_thread()
                .lock()
                .ok()
                .and_then(|mut m| m.remove(tid))
            {
                let carry = parked_q.carry;
                let reply = build_question_callback_reply(
                    &parked_q.kind,
                    extracted.question_result.as_ref(),
                );
                let _ = carry.client.reply_to_server_request(parked_q.req_id, reply);

                let init = StreamInit {
                    conversation_id: carry.thread_id.clone(),
                    request_id: request_id.clone(),
                    run_id: carry.turn_id.clone(),
                };
                if tx
                    .send(Ok(ResponseEvent {
                        r#type: Some(EventType::Init(init)),
                    }))
                    .await
                    .is_err()
                {
                    let _ = interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id).await;
                    return;
                }
                stream_carry_until_pause_or_done(
                    carry,
                    &permissions,
                    &root_task_id,
                    &request_id,
                    cancellation_rx,
                    &tx,
                )
                .await;
                return;
            }

            if let Some(mut carry) = resumable_turns()
                .lock()
                .ok()
                .and_then(|mut m| m.remove(tid))
            {
                // If the user hand-edited a file inside CodeDiffView before clicking Accept, steer
                // the active Codex turn so Codex knows about the user's edits.
                if let Some(ref edit_note) = extracted.user_edited_diff_note {
                    let _ = carry
                        .client
                        .call(
                            "turn/start",
                            json!({
                                "threadId": carry.thread_id,
                                "input": [{
                                    "type": "text",
                                    "text": edit_note,
                                    "text_elements": [],
                                }],
                            }),
                        )
                        .await;
                }

                let init = StreamInit {
                    conversation_id: carry.thread_id.clone(),
                    request_id: request_id.clone(),
                    run_id: carry.turn_id.clone(),
                };
                if tx
                    .send(Ok(ResponseEvent {
                        r#type: Some(EventType::Init(init)),
                    }))
                    .await
                    .is_err()
                {
                    let _ = interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id).await;
                    return;
                }
                if let Some(ref m) = selected_model {
                    carry.selected_model = Some(m.clone());
                }
                stream_carry_until_pause_or_done(
                    carry,
                    &permissions,
                    &root_task_id,
                    &request_id,
                    cancellation_rx,
                    &tx,
                )
                .await;
                return;
            }
        } else {
            // A fresh user query arrived on this conversation: clean up any stale parked state.
            evict_stale_thread_state(tid);
        }
    }

    // 2. Acquire a worker from the multi-process Agent pool (scales up to 6 parallel daemons).
    let lookup_tid = existing_tid.as_deref().or(forked_from_tid.as_deref());
    let (client, turn_guard) = match acquire_agent_client(lookup_tid).await {
        Ok(pair) => pair,
        Err(err) => {
            let _ = tx
                .send(Err(Arc::new(AIApiError::Other(anyhow::anyhow!("{err}")))))
                .await;
            return;
        }
    };

    // Determine thread execution & approval mode:
    // - Never force a macOS Seatbelt `read-only` sandbox on interactive turns: commands approved in
    //   Warp must run with full normal host access (`danger-full-access`) just like the user's
    //   terminal (unless the user explicitly selected Warp's `IsolationLevel::Sandbox`).
    // - When conversation auto-approve (`Cmd+Shift+I`) is active and unsandboxed, pass
    //   `approvalPolicy: "never"`; otherwise pass `"untrusted"` so Codex pauses before running any
    //   command or applying any file patch and checks Warp's live `AIExecutionProfile`!
    let full_auto = permissions.autoexecute_any_action
        && !permissions.is_sandboxed
        && permissions.bypass_user_denylist_on_auto_approve;
    let approval_policy = if extracted.is_passive || full_auto {
        "never"
    } else {
        "untrusted"
    };
    let sandbox_mode = if extracted.is_passive {
        "read-only"
    } else {
        match params.isolation_level {
            warp_multi_agent_api::IsolationLevel::Sandbox => "workspace-write",
            _ => "danger-full-access",
        }
    };

    // 3. Start, resume, or fork the Codex thread
    let (thread_id, resolved_model) = match setup_thread(
        &client,
        existing_tid.as_deref(),
        forked_from_tid.as_deref(),
        &extracted.cwd,
        selected_model.as_deref(),
        approval_policy,
        sandbox_mode,
        extracted.is_passive,
    )
    .await
    {
        Ok(res) => res,
        Err(err) => {
            let friendly = format_codex_turn_error(&err);
            let _ = tx
                .send(Err(Arc::new(AIApiError::Other(anyhow::anyhow!(
                    "{friendly}"
                )))))
                .await;
            return;
        }
    };
    bind_thread_affinity(&thread_id, &client);

    // Subscribe to `thread_id` BEFORE calling `turn/start` so zero notifications or approval
    // callbacks can race ahead of our listener.
    let sub = client.subscribe_thread(&thread_id);

    // 4. Build `turn/start` input items
    let mut input_items = Vec::new();
    if !extracted.prompt_text.trim().is_empty() || extracted.image_paths.is_empty() {
        input_items.push(json!({
            "type": "text",
            "text": if extracted.prompt_text.trim().is_empty() {
                "Continue."
            } else {
                &extracted.prompt_text
            },
            "text_elements": [],
        }));
    }
    for img in extracted.image_paths {
        input_items.push(json!({
            "type": "localImage",
            "path": img,
        }));
    }

    let mut turn_params = json!({
        "threadId": thread_id,
        "cwd": extracted.cwd,
        "approvalPolicy": approval_policy,
        "input": input_items,
    });
    if let Some(ref m) = selected_model {
        turn_params["model"] = Value::String(m.clone());
    }
    if let Some(ref eff) = selected_effort {
        turn_params["effort"] = Value::String(eff.clone());
    }
    if extracted.query_mode == UserQueryMode::Plan {
        let model_for_plan = selected_model
            .clone()
            .unwrap_or_else(|| resolved_model.clone());
        turn_params["collaborationMode"] = json!({
            "mode": "plan",
            "settings": {
                "model": model_for_plan,
                "reasoning_effort": selected_effort,
                "developer_instructions": null,
            }
        });
    }

    let turn_res = match client.call("turn/start", turn_params).await {
        Ok(r) => r,
        Err(err) => {
            let friendly = format_codex_turn_error(&err);
            let _ = tx
                .send(Err(Arc::new(AIApiError::Other(anyhow::anyhow!(
                    "{friendly}"
                )))))
                .await;
            return;
        }
    };
    let turn_id = turn_res["turn"]["id"]
        .as_str()
        .unwrap_or_default()
        .to_owned();

    // 5. Emit StreamInit + initial CreateTask (on first turn of a new conversation)
    let init = StreamInit {
        conversation_id: thread_id.clone(),
        request_id: request_id.clone(),
        run_id: turn_id.clone(),
    };
    if tx
        .send(Ok(ResponseEvent {
            r#type: Some(EventType::Init(init)),
        }))
        .await
        .is_err()
    {
        let _ = interrupt_turn(&client, &thread_id, &turn_id).await;
        return;
    }

    if is_new_conversation {
        let create = ClientAction {
            action: Some(client_action::Action::CreateTask(CreateTask {
                task: Some(Task {
                    id: root_task_id.clone(),
                    ..Default::default()
                }),
            })),
        };
        let _ = send_actions(&tx, vec![create]).await;
    }

    let carry = TurnCarryState {
        client,
        _turn_guard: turn_guard,
        sub,
        buffered_events: VecDeque::new(),
        thread_id,
        turn_id,
        resolved_model,
        selected_model,
        cwd: extracted.cwd,
        tracked_items: HashMap::new(),
        tracked_file_changes: HashMap::new(),
        todo_list_id: None,
        last_in_tokens: 0,
        last_cached_tokens: 0,
        last_out_tokens: 0,
        context_window: 272_000,
    };

    stream_carry_until_pause_or_done(
        carry,
        &permissions,
        &root_task_id,
        &request_id,
        cancellation_rx,
        &tx,
    )
    .await;
}

async fn stream_carry_until_pause_or_done(
    mut carry: TurnCarryState,
    permissions: &CodexTurnPermissions,
    root_task_id: &str,
    request_id: &str,
    cancellation_rx: futures::channel::oneshot::Receiver<()>,
    tx: &async_channel::Sender<Result<ResponseEvent, Arc<AIApiError>>>,
) {
    let mut cancel_fused = cancellation_rx.fuse();
    let mut open_text: Option<OpenTextState> = None;
    let mut turn_error: Option<String> = None;

    loop {
        let ev = if let Some(buffered) = carry.buffered_events.pop_front() {
            buffered
        } else {
            futures::select! {
                _ = cancel_fused => {
                    let _ = interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id).await;
                    return;
                }
                maybe_ev = carry.sub.rx.recv().fuse() => {
                    match maybe_ev {
                        Ok(ev) => ev,
                        Err(_) => {
                            turn_error = Some("Codex app-server disconnected during turn".to_owned());
                            break;
                        }
                    }
                }
            }
        };

        match ev {
            ThreadEvent::ServerRequest { id, method, params } => {
                match method.as_str() {
                    "item/commandExecution/requestApproval" | "execCommandApproval" => {
                        let codex_item_id = params["itemId"]
                            .as_str()
                            .or_else(|| params["callId"].as_str())
                            .unwrap_or_default()
                            .to_owned();
                        let raw_cmd = params["command"].as_str().unwrap_or_default();
                        let clean_from_req = unwrap_shell_wrapper(raw_cmd);
                        let req_read_only = is_codex_command_read_only(
                            &clean_from_req,
                            params["commandActions"].as_array().map(Vec::as_slice),
                        );

                        // Ensure a `ToolCall(RunShellCommand)` exists for this itemId
                        let (warp_action_id, clean_cmd, is_read_only) = if let Some(existing) =
                            carry.tracked_items.get(&codex_item_id)
                        {
                            (
                                existing.warp_action_id.clone(),
                                existing
                                    .clean_command
                                    .clone()
                                    .unwrap_or_else(|| clean_from_req.clone()),
                                existing.is_read_only || req_read_only,
                            )
                        } else {
                            open_text = None;
                            let action_id = Uuid::new_v4().to_string();
                            carry.tracked_items.insert(
                                codex_item_id.clone(),
                                TrackedItem {
                                    warp_action_id: action_id.clone(),
                                    clean_command: Some(clean_from_req.clone()),
                                    is_read_only: req_read_only,
                                },
                            );
                            let msg = make_message(
                                root_task_id,
                                request_id,
                                MessageKind::ToolCall(ToolCall {
                                    tool_call_id: action_id.clone(),
                                    tool: Some(Tool::RunShellCommand(RunShellCommand {
                                        command: clean_from_req.clone(),
                                        is_read_only: req_read_only,
                                        is_risky: !req_read_only,
                                        ..Default::default()
                                    })),
                                }),
                            );
                            if send_actions(tx, vec![add_messages_action(root_task_id, vec![msg])])
                                .await
                                .is_err()
                            {
                                let _ = carry
                                    .client
                                    .reply_to_server_request(id, json!({ "decision": "cancel" }));
                                let _ =
                                    interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id)
                                        .await;
                                return;
                            }
                            (action_id, clean_from_req, req_read_only)
                        };

                        if permissions.should_autoapprove_command(&clean_cmd, is_read_only) {
                            let _ = carry
                                .client
                                .reply_to_server_request(id, json!({ "decision": "accept" }));
                            continue;
                        }

                        // Pause stream segment so Warp renders `RequestedCommandView`!
                        if let Ok(mut map) = parked_commands().lock() {
                            map.insert(
                                warp_action_id,
                                ParkedCommandApproval {
                                    req_id: id,
                                    codex_item_id,
                                    clean_command: clean_cmd,
                                    carry,
                                },
                            );
                        }
                        pause_segment_for_user_approval(tx).await;
                        return;
                    }

                    "item/fileChange/requestApproval" | "applyPatchApproval" => {
                        let codex_item_id = params["itemId"]
                            .as_str()
                            .or_else(|| params["callId"].as_str())
                            .unwrap_or_default()
                            .to_owned();
                        let changes = carry
                            .tracked_file_changes
                            .get(&codex_item_id)
                            .cloned()
                            .unwrap_or_default();
                        let (diffs_proto, paths) =
                            build_apply_file_diffs_from_codex_changes(&changes, &carry.cwd);

                        if !paths.is_empty() && permissions.should_autoapprove_file_changes(&paths)
                        {
                            let _ = carry
                                .client
                                .reply_to_server_request(id, json!({ "decision": "accept" }));
                            continue;
                        }

                        // Emit `ToolCall(ApplyFileDiffs)` (without `ToolCallResult`) while files on
                        // disk are still untouched, park turn, and finish stream segment so Warp
                        // opens interactive `CodeDiffView`!
                        open_text = None;
                        let action_id = Uuid::new_v4().to_string();
                        let call_msg = make_message(
                            root_task_id,
                            request_id,
                            MessageKind::ToolCall(ToolCall {
                                tool_call_id: action_id.clone(),
                                tool: Some(Tool::ApplyFileDiffs(diffs_proto)),
                            }),
                        );
                        if send_actions(tx, vec![add_messages_action(root_task_id, vec![call_msg])])
                            .await
                            .is_err()
                        {
                            let _ = carry
                                .client
                                .reply_to_server_request(id, json!({ "decision": "cancel" }));
                            let _ = interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id)
                                .await;
                            return;
                        }

                        if let Ok(mut map) = parked_file_changes().lock() {
                            map.insert(
                                action_id,
                                ParkedFileChangeApproval {
                                    req_id: id,
                                    codex_item_id,
                                    carry,
                                },
                            );
                        }
                        pause_segment_for_user_approval(tx).await;
                        return;
                    }

                    "item/tool/requestUserInput" => {
                        if !permissions.should_ask_user_question() {
                            let _ = carry
                                .client
                                .reply_to_server_request(id, json!({ "answers": {} }));
                            continue;
                        }
                        let questions = build_warp_questions_from_codex(&params);
                        if questions.is_empty() {
                            let _ = carry
                                .client
                                .reply_to_server_request(id, json!({ "answers": {} }));
                            continue;
                        }

                        open_text = None;
                        let action_id = Uuid::new_v4().to_string();
                        let call_msg = make_message(
                            root_task_id,
                            request_id,
                            MessageKind::ToolCall(ToolCall {
                                tool_call_id: action_id.clone(),
                                tool: Some(Tool::AskUserQuestion(AskUserQuestion { questions })),
                            }),
                        );
                        if send_actions(tx, vec![add_messages_action(root_task_id, vec![call_msg])])
                            .await
                            .is_err()
                        {
                            let _ = carry
                                .client
                                .reply_to_server_request(id, json!({ "answers": {} }));
                            let _ = interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id)
                                .await;
                            return;
                        }

                        let tid = carry.thread_id.clone();
                        if let Ok(mut map) = parked_questions_by_thread().lock() {
                            map.insert(
                                tid,
                                ParkedQuestionApproval {
                                    action_id,
                                    req_id: id,
                                    kind: QuestionCallbackKind::UserInput,
                                    carry,
                                },
                            );
                        }
                        pause_segment_for_user_approval(tx).await;
                        return;
                    }

                    "item/permissions/requestApproval" => {
                        let req_perms = params
                            .get("permissions")
                            .cloned()
                            .unwrap_or_else(|| json!({}));
                        if permissions.autoexecute_any_action {
                            let _ = carry.client.reply_to_server_request(
                                id,
                                json!({
                                    "permissions": req_perms,
                                    "scope": "session",
                                }),
                            );
                            continue;
                        }

                        let reason = params["reason"]
                            .as_str()
                            .filter(|s| !s.trim().is_empty())
                            .unwrap_or("Codex requested additional permissions");
                        let q = build_single_choice_question(
                            "perm_scope",
                            &format!("{reason} — grant access?"),
                            &["Allow for this turn", "Allow for session", "Deny"],
                        );
                        open_text = None;
                        let action_id = Uuid::new_v4().to_string();
                        let call_msg = make_message(
                            root_task_id,
                            request_id,
                            MessageKind::ToolCall(ToolCall {
                                tool_call_id: action_id.clone(),
                                tool: Some(Tool::AskUserQuestion(AskUserQuestion {
                                    questions: vec![q],
                                })),
                            }),
                        );
                        if send_actions(tx, vec![add_messages_action(root_task_id, vec![call_msg])])
                            .await
                            .is_err()
                        {
                            let _ = carry.client.reply_to_server_request(
                                id,
                                json!({ "permissions": {}, "scope": "turn" }),
                            );
                            let _ = interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id)
                                .await;
                            return;
                        }
                        let tid = carry.thread_id.clone();
                        if let Ok(mut map) = parked_questions_by_thread().lock() {
                            map.insert(
                                tid,
                                ParkedQuestionApproval {
                                    action_id,
                                    req_id: id,
                                    kind: QuestionCallbackKind::Permissions {
                                        requested_permissions: req_perms,
                                    },
                                    carry,
                                },
                            );
                        }
                        pause_segment_for_user_approval(tx).await;
                        return;
                    }

                    "mcpServer/elicitation/request" => {
                        if permissions.autoexecute_any_action {
                            let _ = carry
                                .client
                                .reply_to_server_request(id, json!({ "action": "accept" }));
                            continue;
                        }
                        let prompt_str = params["message"]
                            .as_str()
                            .unwrap_or("MCP server requested confirmation");
                        let q = build_single_choice_question(
                            "mcp_elicitation",
                            prompt_str,
                            &["Accept", "Decline"],
                        );
                        open_text = None;
                        let action_id = Uuid::new_v4().to_string();
                        let call_msg = make_message(
                            root_task_id,
                            request_id,
                            MessageKind::ToolCall(ToolCall {
                                tool_call_id: action_id.clone(),
                                tool: Some(Tool::AskUserQuestion(AskUserQuestion {
                                    questions: vec![q],
                                })),
                            }),
                        );
                        if send_actions(tx, vec![add_messages_action(root_task_id, vec![call_msg])])
                            .await
                            .is_err()
                        {
                            let _ = carry
                                .client
                                .reply_to_server_request(id, json!({ "action": "cancel" }));
                            let _ = interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id)
                                .await;
                            return;
                        }
                        let tid = carry.thread_id.clone();
                        if let Ok(mut map) = parked_questions_by_thread().lock() {
                            map.insert(
                                tid,
                                ParkedQuestionApproval {
                                    action_id,
                                    req_id: id,
                                    kind: QuestionCallbackKind::McpElicitation,
                                    carry,
                                },
                            );
                        }
                        pause_segment_for_user_approval(tx).await;
                        return;
                    }

                    _ => {
                        let _ = carry.client.write_raw(&json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32601,
                                "message": format!("Unsupported client callback: {method}"),
                            }
                        }));
                    }
                }
            }

            ThreadEvent::Notification { method, params: p } => match method.as_str() {
                "item/agentMessage/delta" => {
                    let item_id = p["itemId"].as_str().unwrap_or("msg").to_owned();
                    if let Some(delta) = p["delta"].as_str()
                        && !delta.is_empty()
                    {
                        let actions = append_text_chunk(
                            &mut open_text,
                            ActiveTextKind::Output,
                            &item_id,
                            delta,
                            root_task_id,
                            request_id,
                        );
                        if send_actions(tx, actions).await.is_err() {
                            let _ = interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id)
                                .await;
                            return;
                        }
                    }
                }
                "item/reasoning/summaryTextDelta" | "item/reasoning/textDelta" => {
                    let item_id = p["itemId"].as_str().unwrap_or("reasoning").to_owned();
                    if let Some(delta) = p["delta"].as_str()
                        && !delta.is_empty()
                    {
                        let actions = append_text_chunk(
                            &mut open_text,
                            ActiveTextKind::Reasoning,
                            &item_id,
                            delta,
                            root_task_id,
                            request_id,
                        );
                        if send_actions(tx, actions).await.is_err() {
                            let _ = interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id)
                                .await;
                            return;
                        }
                    }
                }
                "turn/plan/updated" => {
                    if let Some(plan_arr) = p["plan"].as_array() {
                        open_text = None;
                        let actions = map_plan_update(
                            &mut carry.todo_list_id,
                            plan_arr,
                            root_task_id,
                            request_id,
                        );
                        let _ = send_actions(tx, actions).await;
                    }
                }
                "item/started" => {
                    let item = &p["item"];
                    let actions = map_item_started(
                        item,
                        &mut open_text,
                        &mut carry.tracked_items,
                        &mut carry.tracked_file_changes,
                        root_task_id,
                        request_id,
                    );
                    if !actions.is_empty() && send_actions(tx, actions).await.is_err() {
                        let _ =
                            interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id).await;
                        return;
                    }
                }
                "item/completed" => {
                    let item = &p["item"];
                    let actions = map_item_completed(
                        item,
                        &carry.cwd,
                        &mut open_text,
                        &mut carry.tracked_items,
                        &mut carry.tracked_file_changes,
                        root_task_id,
                        request_id,
                    );
                    if !actions.is_empty() && send_actions(tx, actions).await.is_err() {
                        let _ =
                            interrupt_turn(&carry.client, &carry.thread_id, &carry.turn_id).await;
                        return;
                    }
                }
                "thread/tokenUsage/updated" => {
                    let usage = &p["tokenUsage"];
                    let last = &usage["last"];
                    carry.last_in_tokens =
                        last["inputTokens"].as_u64().unwrap_or(carry.last_in_tokens);
                    carry.last_cached_tokens = last["cachedInputTokens"]
                        .as_u64()
                        .unwrap_or(carry.last_cached_tokens)
                        .min(carry.last_in_tokens);
                    carry.last_out_tokens = last["outputTokens"]
                        .as_u64()
                        .unwrap_or(carry.last_out_tokens);
                    if let Some(win) = usage["modelContextWindow"].as_u64().filter(|&w| w > 0) {
                        carry.context_window = win;
                    }
                }
                "error" => {
                    let headline = p["error"]["message"].as_str().unwrap_or_default();
                    if !headline.is_empty() && !headline.starts_with("Reconnecting...") {
                        turn_error = Some(headline.to_owned());
                    }
                }
                "turn/completed" => {
                    let t = &p["turn"];
                    if !carry.turn_id.is_empty()
                        && let Some(done_id) = t["id"].as_str()
                        && done_id != carry.turn_id
                    {
                        continue;
                    }
                    if t["status"].as_str() == Some("failed") {
                        let msg = t["error"]["message"]
                            .as_str()
                            .or(turn_error.as_deref())
                            .unwrap_or("Codex turn failed");
                        turn_error = Some(msg.to_owned());
                    } else {
                        turn_error = None;
                    }
                    break;
                }
                _ => {}
            },
        }
    }

    if let Some(err) = turn_error {
        let friendly = format_codex_turn_error(&err);
        let _ = tx
            .send(Err(Arc::new(AIApiError::Other(anyhow::anyhow!(
                "{friendly}"
            )))))
            .await;
        return;
    }

    // Emit final RequestMetadata + StreamFinished with live Codex token & context-window stats
    let model_label = carry
        .selected_model
        .unwrap_or_else(|| carry.resolved_model.clone());
    let uncached_in = carry
        .last_in_tokens
        .saturating_sub(carry.last_cached_tokens);
    if carry.last_in_tokens > 0 || carry.last_out_tokens > 0 {
        let mut by_model = HashMap::new();
        by_model.insert(
            model_label,
            InferenceUsage {
                token_count: Some(TokenCount {
                    input: uncached_in,
                    output: carry.last_out_tokens,
                    input_cache_read: carry.last_cached_tokens,
                    input_cache_write: 0,
                }),
                ..Default::default()
            },
        );
        let mut usage_by_category = HashMap::new();
        usage_by_category.insert(
            "primary_agent".to_owned(),
            ChargedUsage {
                direct_api_inference_usage: by_model,
                ..Default::default()
            },
        );
        let meta_msg = make_message(
            root_task_id,
            request_id,
            MessageKind::RequestMetadata(ProtoRequestMetadata {
                charges: Some(RequestCharges {
                    usage_by_category,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        let _ = send_actions(tx, vec![add_messages_action(root_task_id, vec![meta_msg])]).await;
    }

    let ctx_fraction = if carry.context_window > 0 {
        (carry.last_in_tokens as f32 / carry.context_window as f32).clamp(0.0, 1.0)
    } else {
        0.0
    };
    emit_segment_finished(tx, ctx_fraction, carry.last_in_tokens).await;
}

/// Yields ~2 UI frames after emitting a `ToolCall` before closing the response stream segment so
/// `AIBlock` constructs the inline confirmation view (`RequestedCommandView` / `CodeDiffView` /
/// `AskUserQuestionView`) before `ActionBlockedOnUserConfirmation` expands and focuses it.
async fn pause_segment_for_user_approval(
    tx: &async_channel::Sender<Result<ResponseEvent, Arc<AIApiError>>>,
) {
    async_io::Timer::after(std::time::Duration::from_millis(35)).await;
    emit_segment_finished(tx, 0.0, 0).await;
}

async fn emit_segment_finished(
    tx: &async_channel::Sender<Result<ResponseEvent, Arc<AIApiError>>>,
    ctx_fraction: f32,
    total_input_tokens: u64,
) {
    #[allow(deprecated)]
    let finished = StreamFinished {
        reason: Some(stream_finished::Reason::Done(stream_finished::Done {})),
        conversation_usage_metadata: (total_input_tokens > 0).then(|| ConversationUsageMetadata {
            context_window_usage: ctx_fraction,
            total_input_tokens: u32::try_from(total_input_tokens).unwrap_or(u32::MAX),
            summarized: false,
            credits_spent: 0.0,
            ..Default::default()
        }),
        token_usage: Vec::new(),
        should_refresh_model_config: false,
        request_cost: None,
        request_charges: None,
    };
    let _ = tx
        .send(Ok(ResponseEvent {
            r#type: Some(EventType::Finished(finished)),
        }))
        .await;
}

fn evict_stale_thread_state(tid: &str) {
    if let Ok(mut map) = resumable_turns().lock() {
        map.remove(tid);
    }
    if let Ok(mut map) = parked_questions_by_thread().lock()
        && let Some(p) = map.remove(tid)
    {
        spawn_cancel_cleanup(
            p.carry.client.clone(),
            Some((p.req_id, json!({ "answers": {} }))),
            p.carry.thread_id.clone(),
            p.carry.turn_id.clone(),
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn setup_thread(
    client: &CodexClient,
    existing_tid: Option<&str>,
    forked_from_tid: Option<&str>,
    cwd: &str,
    selected_model: Option<&str>,
    approval_policy: &str,
    sandbox_mode: &str,
    is_passive: bool,
) -> Result<(String, String), String> {
    if let Some(tid) = existing_tid
        && !is_passive
    {
        let mut resume_params = json!({
            "threadId": tid,
            "cwd": cwd,
            "approvalPolicy": approval_policy,
            "sandbox": sandbox_mode,
            "excludeTurns": true,
        });
        if let Some(m) = selected_model {
            resume_params["model"] = Value::String(m.to_owned());
        }
        if let Ok(res) = client.call("thread/resume", resume_params).await {
            let model = res["model"].as_str().unwrap_or("gpt-5.4").to_owned();
            return Ok((tid.to_owned(), model));
        }
    }

    if existing_tid.is_none()
        && let Some(parent_tid) = forked_from_tid
        && !is_passive
    {
        let mut fork_params = json!({
            "threadId": parent_tid,
            "cwd": cwd,
            "approvalPolicy": approval_policy,
            "sandbox": sandbox_mode,
        });
        if let Some(m) = selected_model {
            fork_params["model"] = Value::String(m.to_owned());
        }
        if let Ok(res) = client.call("thread/fork", fork_params).await
            && let Some(new_tid) = res["thread"]["id"].as_str()
        {
            let model = res["model"].as_str().unwrap_or("gpt-5.4").to_owned();
            return Ok((new_tid.to_owned(), model));
        }
    }

    let mut start_params = json!({
        "cwd": cwd,
        "approvalPolicy": approval_policy,
        "sandbox": sandbox_mode,
        "ephemeral": is_passive,
    });
    if let Some(m) = selected_model {
        start_params["model"] = Value::String(m.to_owned());
    }
    let res = client.call("thread/start", start_params).await?;
    let tid = res["thread"]["id"]
        .as_str()
        .ok_or_else(|| "Codex thread/start returned no thread ID".to_owned())?
        .to_owned();
    let model = res["model"].as_str().unwrap_or("gpt-5.4").to_owned();
    Ok((tid, model))
}

async fn interrupt_turn(
    client: &CodexClient,
    thread_id: &str,
    turn_id: &str,
) -> Result<(), String> {
    if thread_id.is_empty() || turn_id.is_empty() {
        return Ok(());
    }
    client
        .call(
            "turn/interrupt",
            json!({
                "threadId": thread_id,
                "turnId": turn_id,
            }),
        )
        .await
        .map(|_| ())
}

fn format_codex_turn_error(raw: &str) -> String {
    let lower = raw.to_ascii_lowercase();
    if lower.contains("unauthorized")
        || lower.contains("not logged in")
        || lower.contains("authentication")
        || lower.contains("login required")
    {
        "Codex CLI is not signed in. Open Settings -> Codex & usage (or run `codex login`) to sign in with your ChatGPT plan.".to_owned()
    } else {
        raw.to_owned()
    }
}

struct ExtractedTurnInputs {
    prompt_text: String,
    image_paths: Vec<String>,
    cwd: String,
    query_mode: UserQueryMode,
    is_passive: bool,
    has_explicit_user_query: bool,
    question_result: Option<AskUserQuestionResult>,
    user_edited_diff_note: Option<String>,
}

fn extract_turn_inputs(params: &RequestParams) -> ExtractedTurnInputs {
    let mut prompt_sections = Vec::new();
    let mut images = Vec::new();
    let mut cwd: Option<PathBuf> = None;
    let mut query_mode = UserQueryMode::Normal;
    let mut is_passive = false;
    let mut has_explicit_user_query = false;
    let mut question_result: Option<AskUserQuestionResult> = None;
    let mut user_edited_diff_note: Option<String> = None;

    for input in &params.input {
        if let Some(ctx_slice) = input.context() {
            for ctx_item in ctx_slice {
                match ctx_item {
                    AIAgentContext::Directory { pwd: Some(dir), .. } if cwd.is_none() => {
                        cwd = Some(PathBuf::from(dir));
                    }
                    AIAgentContext::SelectedText(text) if !text.trim().is_empty() => {
                        prompt_sections.push(format!("Selected text:\n```\n{text}\n```"));
                    }
                    AIAgentContext::Image(img) => {
                        if let Ok(bytes) =
                            base64::engine::general_purpose::STANDARD.decode(&img.data)
                        {
                            let ext = if img.mime_type.contains("jpeg")
                                || img.mime_type.contains("jpg")
                            {
                                "jpg"
                            } else if img.mime_type.contains("webp") {
                                "webp"
                            } else {
                                "png"
                            };
                            let path = std::env::temp_dir()
                                .join(format!("warp-codex-img-{}.{ext}", Uuid::new_v4()));
                            if std::fs::write(&path, bytes).is_ok() {
                                images.push(path.to_string_lossy().into_owned());
                            }
                        }
                    }
                    AIAgentContext::Block(block) if !block.is_auto_attached => {
                        let snippet: String = block.output.chars().take(8_000).collect();
                        prompt_sections.push(format!(
                            "Terminal block (`{}`, exit {:?}):\n```\n{snippet}\n```",
                            block.command, block.exit_code
                        ));
                    }
                    AIAgentContext::File(file) => {
                        prompt_sections.push(format!("Referenced file context: {file:?}"));
                    }
                    _ => {}
                }
            }
        }
        match input {
            AIAgentInput::UserQuery {
                query,
                referenced_attachments,
                user_query_mode,
                running_command,
                ..
            } => {
                has_explicit_user_query = true;
                query_mode = *user_query_mode;
                for att in referenced_attachments.values() {
                    append_attachment_context(att, &mut prompt_sections, &mut images);
                }
                if let Some(rc) = running_command {
                    let snap: String = rc.grid_contents.chars().take(6_000).collect();
                    prompt_sections.push(format!(
                        "Running command (`{}`):\n```\n{snap}\n```",
                        rc.command
                    ));
                }
                if !query.trim().is_empty() {
                    prompt_sections.push(query.clone());
                }
            }
            AIAgentInput::ActionResult { result: res, .. } => match &res.result {
                AIAgentActionResultType::AskUserQuestion(q_res) => {
                    question_result = Some(q_res.clone());
                }
                AIAgentActionResultType::RequestCommandOutput(cmd_res) => match cmd_res {
                    RequestCommandOutputResult::Completed {
                        command,
                        output,
                        exit_code,
                        ..
                    } => {
                        let snippet: String = output.chars().take(12_000).collect();
                        prompt_sections.push(format!(
                            "Command executed in terminal (`{command}`, exit {exit_code}):\n```\n{snippet}\n```\nContinue from this result."
                        ));
                    }
                    RequestCommandOutputResult::CancelledBeforeExecution => {
                        prompt_sections
                            .push("The user rejected the proposed shell command.".to_owned());
                    }
                    RequestCommandOutputResult::Denylisted { command } => {
                        prompt_sections.push(format!(
                            "Command `{command}` was blocked by the user's command denylist."
                        ));
                    }
                    _ => {}
                },
                AIAgentActionResultType::RequestFileEdits(edit_res) => match edit_res {
                    RequestFileEditsResult::Success { updated_files, .. } => {
                        let hand_edited: Vec<&str> = updated_files
                            .iter()
                            .filter(|u| u.was_edited_by_user)
                            .map(|u| u.file_context.file_name.as_str())
                            .collect();
                        if !hand_edited.is_empty() {
                            let note = format!(
                                "The user hand-edited {} before accepting the file changes; re-read before making further edits there.",
                                hand_edited.join(", ")
                            );
                            user_edited_diff_note = Some(note.clone());
                            prompt_sections.push(note);
                        }
                    }
                    RequestFileEditsResult::Cancelled => {
                        prompt_sections
                            .push("The user rejected the proposed file changes.".to_owned());
                    }
                    RequestFileEditsResult::DiffApplicationFailed { error } => {
                        prompt_sections.push(format!(
                            "Applying file changes in the editor failed: {error}"
                        ));
                    }
                },
                _ => {}
            },
            AIAgentInput::AutoCodeDiffQuery { query, .. }
            | AIAgentInput::CreateNewProject { query, .. } => {
                has_explicit_user_query = true;
                prompt_sections.push(query.clone());
            }
            AIAgentInput::InitProjectRules { .. } => {
                has_explicit_user_query = true;
                prompt_sections.push(
                    "Inspect this repository and create or update AGENTS.md with concise build, test, and architecture guidance.".to_owned(),
                );
            }
            AIAgentInput::CloneRepository { clone_repo_url, .. } => {
                has_explicit_user_query = true;
                prompt_sections.push(format!(
                    "Clone repository {} and help set it up locally.",
                    clone_repo_url.clone().into_url()
                ));
            }
            AIAgentInput::SummarizeConversation { prompt, .. } => {
                has_explicit_user_query = true;
                prompt_sections.push(
                    prompt
                        .clone()
                        .unwrap_or_else(|| "Summarize this conversation concisely.".to_owned()),
                );
            }
            AIAgentInput::InvokeSkill {
                skill, user_query, ..
            } => {
                has_explicit_user_query = true;
                let q = user_query
                    .as_ref()
                    .map(|u| u.query.as_str())
                    .unwrap_or_default();
                prompt_sections.push(format!("Run skill `{}`.\n{q}", skill.name));
            }
            AIAgentInput::CodeReview {
                review_comments, ..
            } => {
                has_explicit_user_query = true;
                let mut text = String::from("Address the following code review comments:\n");
                for c in &review_comments.comments {
                    text.push_str(&format!("- {:?}: {}\n", c.target, c.content));
                }
                prompt_sections.push(text);
            }
            AIAgentInput::TriggerPassiveSuggestion {
                attachments,
                trigger,
                ..
            } => {
                is_passive = true;
                for att in attachments {
                    append_attachment_context(att, &mut prompt_sections, &mut images);
                }
                prompt_sections.push(format!(
                    "Briefly suggest the single most helpful fix or next shell command for this terminal event ({trigger:?})."
                ));
            }
            _ => {}
        }
    }

    let resolved_cwd = cwd
        .or_else(|| {
            params
                .session_context
                .current_working_directory()
                .as_ref()
                .map(PathBuf::from)
        })
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .to_string_lossy()
        .into_owned();

    ExtractedTurnInputs {
        prompt_text: prompt_sections.join("\n\n"),
        image_paths: images,
        cwd: resolved_cwd,
        query_mode,
        is_passive,
        has_explicit_user_query,
        question_result,
        user_edited_diff_note,
    }
}

fn append_attachment_context(
    att: &AIAgentAttachment,
    sections: &mut Vec<String>,
    _images: &mut Vec<String>,
) {
    match att {
        AIAgentAttachment::FilePathReference { file_path, .. } => {
            sections.push(format!("Attached file: `{file_path}`"));
        }
        AIAgentAttachment::PlainText(text) => {
            sections.push(text.clone());
        }
        AIAgentAttachment::DocumentContent { content, .. } => {
            sections.push(content.clone());
        }
        AIAgentAttachment::DiffHunk {
            file_path,
            diff_content,
            ..
        } => {
            sections.push(format!(
                "Diff hunk in `{file_path}`:\n```diff\n{diff_content}\n```"
            ));
        }
        AIAgentAttachment::DiffSet { file_diffs, .. } => {
            for (path, hunks) in file_diffs {
                for h in hunks {
                    sections.push(format!(
                        "Diff in `{path}`:\n```diff\n{}\n```",
                        h.diff_content
                    ));
                }
            }
        }
        AIAgentAttachment::Block(block) => {
            let snippet: String = block.output.chars().take(8_000).collect();
            sections.push(format!(
                "Terminal block (`{}`, exit {:?}):\n```\n{snippet}\n```",
                block.command, block.exit_code
            ));
        }
        _ => {}
    }
}

fn build_warp_questions_from_codex(params: &Value) -> Vec<ask_user_question::Question> {
    let Some(arr) = params["questions"].as_array() else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|q| {
            let qid = q["id"].as_str()?.to_owned();
            let question = q["question"].as_str()?.to_owned();
            let supports_other = q["isOther"].as_bool().unwrap_or(true);
            let options: Vec<ask_user_question::Option> = q["options"]
                .as_array()
                .map(|opts| {
                    opts.iter()
                        .filter_map(|o| {
                            let label = o["label"].as_str()?;
                            let desc = o["description"].as_str().unwrap_or_default();
                            let combined = if desc.is_empty() {
                                label.to_owned()
                            } else {
                                format!("{label} — {desc}")
                            };
                            Some(ask_user_question::Option { label: combined })
                        })
                        .collect()
                })
                .unwrap_or_default();
            Some(ask_user_question::Question {
                question_id: qid,
                question,
                question_type: Some(ask_user_question::question::QuestionType::MultipleChoice(
                    ask_user_question::MultipleChoice {
                        options,
                        recommended_option_index: -1,
                        is_multiselect: false,
                        supports_other: supports_other || q["options"].is_null(),
                    },
                )),
            })
        })
        .collect()
}

fn build_single_choice_question(
    id: &str,
    question: &str,
    choices: &[&str],
) -> ask_user_question::Question {
    ask_user_question::Question {
        question_id: id.to_owned(),
        question: question.to_owned(),
        question_type: Some(ask_user_question::question::QuestionType::MultipleChoice(
            ask_user_question::MultipleChoice {
                options: choices
                    .iter()
                    .map(|c| ask_user_question::Option {
                        label: (*c).to_owned(),
                    })
                    .collect(),
                recommended_option_index: 0,
                is_multiselect: false,
                supports_other: false,
            },
        )),
    }
}

fn build_question_callback_reply(
    kind: &QuestionCallbackKind,
    q_res: Option<&AskUserQuestionResult>,
) -> Value {
    match kind {
        QuestionCallbackKind::UserInput => {
            let mut answers_obj = serde_json::Map::new();
            if let Some(AskUserQuestionResult::Success { answers }) = q_res {
                for item in answers {
                    if let AskUserQuestionAnswerItem::Answered {
                        question_id,
                        selected_options,
                        other_text,
                    } = item
                    {
                        let mut vals: Vec<Value> = selected_options
                            .iter()
                            .map(|opt| {
                                // Strip ` — description` suffix if appended for display
                                let clean = opt
                                    .split_once(" — ")
                                    .map(|(l, _)| l)
                                    .unwrap_or(opt.as_str());
                                Value::String(clean.to_owned())
                            })
                            .collect();
                        if !other_text.trim().is_empty() {
                            vals.push(Value::String(other_text.clone()));
                        }
                        answers_obj.insert(question_id.clone(), json!({ "answers": vals }));
                    }
                }
            }
            json!({ "answers": answers_obj })
        }
        QuestionCallbackKind::Permissions {
            requested_permissions,
        } => {
            let chosen = extract_first_selected_label(q_res).unwrap_or_default();
            if chosen.contains("session") {
                json!({
                    "permissions": requested_permissions,
                    "scope": "session",
                })
            } else if chosen.contains("Allow") {
                json!({
                    "permissions": requested_permissions,
                    "scope": "turn",
                })
            } else {
                json!({
                    "permissions": {},
                    "scope": "turn",
                })
            }
        }
        QuestionCallbackKind::McpElicitation => {
            let chosen = extract_first_selected_label(q_res).unwrap_or_default();
            if chosen.starts_with("Accept") {
                json!({ "action": "accept" })
            } else {
                json!({ "action": "decline" })
            }
        }
    }
}

fn extract_first_selected_label(q_res: Option<&AskUserQuestionResult>) -> Option<&str> {
    let AskUserQuestionResult::Success { answers } = q_res? else {
        return None;
    };
    for item in answers {
        if let AskUserQuestionAnswerItem::Answered {
            selected_options, ..
        } = item
            && let Some(first) = selected_options.first()
        {
            return Some(first.as_str());
        }
    }
    None
}

fn append_text_chunk(
    open_text: &mut Option<OpenTextState>,
    kind: ActiveTextKind,
    codex_item_id: &str,
    delta: &str,
    task_id: &str,
    request_id: &str,
) -> Vec<ClientAction> {
    let continues = open_text
        .as_ref()
        .is_some_and(|s| s.kind == kind && s.codex_item_id == codex_item_id);

    let payload = match kind {
        ActiveTextKind::Output => MessageKind::AgentOutput(AgentOutput {
            text: delta.to_owned(),
        }),
        ActiveTextKind::Reasoning => MessageKind::AgentReasoning(AgentReasoning {
            reasoning: delta.to_owned(),
            finished_duration: None,
        }),
    };

    if continues {
        let warp_msg_id = open_text
            .as_ref()
            .map(|s| s.warp_message_id.clone())
            .unwrap_or_default();
        let mask_path = match kind {
            ActiveTextKind::Output => AGENT_OUTPUT_TEXT_PATH,
            ActiveTextKind::Reasoning => AGENT_REASONING_TEXT_PATH,
        };
        return vec![ClientAction {
            action: Some(client_action::Action::AppendToMessageContent(
                AppendToMessageContent {
                    task_id: task_id.to_owned(),
                    message: Some(Message {
                        id: warp_msg_id,
                        task_id: task_id.to_owned(),
                        request_id: request_id.to_owned(),
                        message: Some(payload),
                        ..Default::default()
                    }),
                    mask: Some(FieldMask {
                        paths: vec![mask_path.to_owned()],
                    }),
                },
            )),
        }];
    }

    let msg = make_message(task_id, request_id, payload);
    *open_text = Some(OpenTextState {
        kind,
        codex_item_id: codex_item_id.to_owned(),
        warp_message_id: msg.id.clone(),
    });
    vec![add_messages_action(task_id, vec![msg])]
}

fn map_item_started(
    item: &Value,
    open_text: &mut Option<OpenTextState>,
    tracked: &mut HashMap<String, TrackedItem>,
    tracked_file_changes: &mut HashMap<String, Vec<Value>>,
    task_id: &str,
    request_id: &str,
) -> Vec<ClientAction> {
    let item_type = item["type"].as_str().unwrap_or_default();
    let codex_id = item["id"].as_str().unwrap_or_default().to_owned();
    if codex_id.is_empty() {
        return Vec::new();
    }

    match item_type {
        "commandExecution" => {
            *open_text = None;
            let raw_cmd = item["command"].as_str().unwrap_or_default();
            let clean_cmd = unwrap_shell_wrapper(raw_cmd);
            let is_read_only = is_codex_command_read_only(
                &clean_cmd,
                item["commandActions"].as_array().map(Vec::as_slice),
            );
            let action_id = Uuid::new_v4().to_string();
            tracked.insert(
                codex_id,
                TrackedItem {
                    warp_action_id: action_id.clone(),
                    clean_command: Some(clean_cmd.clone()),
                    is_read_only,
                },
            );
            let msg = make_message(
                task_id,
                request_id,
                MessageKind::ToolCall(ToolCall {
                    tool_call_id: action_id,
                    tool: Some(Tool::RunShellCommand(RunShellCommand {
                        command: clean_cmd,
                        is_read_only,
                        is_risky: !is_read_only,
                        ..Default::default()
                    })),
                }),
            );
            vec![add_messages_action(task_id, vec![msg])]
        }
        "fileChange" => {
            *open_text = None;
            if let Some(changes) = item["changes"].as_array() {
                tracked_file_changes.insert(codex_id, changes.clone());
            }
            Vec::new()
        }
        "mcpToolCall" => {
            *open_text = None;
            let name = item["tool"].as_str().unwrap_or("mcp_tool").to_owned();
            let server_id = item["server"].as_str().unwrap_or("mcp").to_owned();
            let args = item
                .get("arguments")
                .cloned()
                .and_then(|v| serde_json_to_prost(v).ok())
                .and_then(|v| match v.kind {
                    Some(prost_types::value::Kind::StructValue(s)) => Some(s),
                    _ => None,
                })
                .unwrap_or_default();
            let action_id = Uuid::new_v4().to_string();
            tracked.insert(
                codex_id,
                TrackedItem {
                    warp_action_id: action_id.clone(),
                    clean_command: None,
                    is_read_only: false,
                },
            );
            let msg = make_message(
                task_id,
                request_id,
                MessageKind::ToolCall(ToolCall {
                    tool_call_id: action_id,
                    tool: Some(Tool::CallMcpTool(CallMcpTool {
                        name,
                        args: Some(args),
                        server_id,
                        server_identity: None,
                    })),
                }),
            );
            vec![add_messages_action(task_id, vec![msg])]
        }
        "webSearch" => {
            *open_text = None;
            let query = item["query"].as_str().unwrap_or_default();
            let args = match serde_json_to_prost(json!({ "query": query }))
                .ok()
                .and_then(|v| v.kind)
            {
                Some(prost_types::value::Kind::StructValue(s)) => s,
                _ => prost_types::Struct::default(),
            };
            let action_id = Uuid::new_v4().to_string();
            tracked.insert(
                codex_id,
                TrackedItem {
                    warp_action_id: action_id.clone(),
                    clean_command: None,
                    is_read_only: true,
                },
            );
            let msg = make_message(
                task_id,
                request_id,
                MessageKind::ToolCall(ToolCall {
                    tool_call_id: action_id,
                    tool: Some(Tool::CallMcpTool(CallMcpTool {
                        name: "web_search".to_owned(),
                        args: Some(args),
                        server_id: "codex".to_owned(),
                        server_identity: None,
                    })),
                }),
            );
            vec![add_messages_action(task_id, vec![msg])]
        }
        "collabAgentToolCall" => {
            *open_text = None;
            let tool_kind = item["tool"].as_str().unwrap_or("spawnAgent");
            if matches!(tool_kind, "spawnAgent" | "followupTask") {
                let subtask_id = item["receiverThreadIds"]
                    .as_array()
                    .and_then(|arr| arr.first())
                    .and_then(Value::as_str)
                    .unwrap_or(&codex_id)
                    .to_owned();
                let prompt = item["prompt"].as_str().unwrap_or_default().to_owned();
                let create_sub = ClientAction {
                    action: Some(client_action::Action::CreateTask(CreateTask {
                        task: Some(Task {
                            id: subtask_id.clone(),
                            description: prompt.clone(),
                            ..Default::default()
                        }),
                    })),
                };
                let msg = make_message(
                    task_id,
                    request_id,
                    MessageKind::ToolCall(ToolCall {
                        tool_call_id: Uuid::new_v4().to_string(),
                        tool: Some(Tool::Subagent(Subagent {
                            task_id: subtask_id,
                            payload: prompt,
                            metadata: Some(subagent::Metadata::Research(())),
                        })),
                    }),
                );
                return vec![create_sub, add_messages_action(task_id, vec![msg])];
            }
            Vec::new()
        }
        _ => Vec::new(),
    }
}

fn map_item_completed(
    item: &Value,
    cwd: &str,
    open_text: &mut Option<OpenTextState>,
    tracked: &mut HashMap<String, TrackedItem>,
    tracked_file_changes: &mut HashMap<String, Vec<Value>>,
    task_id: &str,
    request_id: &str,
) -> Vec<ClientAction> {
    let item_type = item["type"].as_str().unwrap_or_default();
    let codex_id = item["id"].as_str().unwrap_or_default();

    match item_type {
        "agentMessage" => {
            if let Some(text) = item["text"].as_str()
                && !text.is_empty()
                && open_text
                    .as_ref()
                    .is_none_or(|s| s.codex_item_id != codex_id)
            {
                *open_text = None;
                let msg = make_message(
                    task_id,
                    request_id,
                    MessageKind::AgentOutput(AgentOutput {
                        text: text.to_owned(),
                    }),
                );
                return vec![add_messages_action(task_id, vec![msg])];
            }
            *open_text = None;
            Vec::new()
        }
        "commandExecution" => {
            let Some(entry) = tracked.remove(codex_id) else {
                // Already resolved interactively by `try_execute_parked_command`.
                return Vec::new();
            };
            let action_id = entry.warp_action_id;
            let cmd = entry
                .clean_command
                .or_else(|| item["command"].as_str().map(unwrap_shell_wrapper))
                .unwrap_or_default();
            let output = item["aggregatedOutput"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let exit_code = item["exitCode"]
                .as_i64()
                .map(|c| c as i32)
                .unwrap_or_else(|| i32::from(item["status"].as_str() == Some("failed")));
            #[allow(deprecated)]
            let res_msg = make_message(
                task_id,
                request_id,
                MessageKind::ToolCallResult(ToolCallResult {
                    tool_call_id: action_id.clone(),
                    context: None,
                    result: Some(ToolResult::RunShellCommand(RunShellCommandResult {
                        command: cmd,
                        output: output.clone(),
                        exit_code,
                        result: Some(run_shell_command_result::Result::CommandFinished(
                            ShellCommandFinished {
                                output,
                                exit_code,
                                command_id: action_id,
                                start_ts: None,
                                finish_ts: None,
                            },
                        )),
                    })),
                }),
            );
            vec![add_messages_action(task_id, vec![res_msg])]
        }
        "fileChange" => {
            // If `accept_parked_file_change` already handled this via `CodeDiffView`, skip
            // emitting a duplicate card.
            let changes = match tracked_file_changes.remove(codex_id) {
                Some(ch) => ch,
                None => match item["changes"].as_array() {
                    Some(arr) if !codex_id.is_empty() => arr.clone(),
                    _ => return Vec::new(),
                },
            };
            *open_text = None;
            let action_id = Uuid::new_v4().to_string();
            let (diffs, _) = build_apply_file_diffs_from_codex_changes(&changes, cwd);
            let call_msg = make_message(
                task_id,
                request_id,
                MessageKind::ToolCall(ToolCall {
                    tool_call_id: action_id.clone(),
                    tool: Some(Tool::ApplyFileDiffs(diffs)),
                }),
            );
            let failed = matches!(item["status"].as_str(), Some("failed" | "declined"));
            let result_inner = if failed {
                apply_file_diffs_result::Result::Error(apply_file_diffs_result::Error {
                    message: "File patch was not applied".to_owned(),
                })
            } else {
                apply_file_diffs_result::Result::Success(apply_file_diffs_result::Success {
                    ..Default::default()
                })
            };
            let res_msg = make_message(
                task_id,
                request_id,
                MessageKind::ToolCallResult(ToolCallResult {
                    tool_call_id: action_id,
                    context: None,
                    result: Some(ToolResult::ApplyFileDiffs(ApplyFileDiffsResult {
                        result: Some(result_inner),
                    })),
                }),
            );
            vec![add_messages_action(task_id, vec![call_msg, res_msg])]
        }
        "mcpToolCall" | "webSearch" => {
            let Some(entry) = tracked.remove(codex_id) else {
                return Vec::new();
            };
            let failed = item["status"].as_str() == Some("failed");
            let text = item
                .get("result")
                .or_else(|| item.get("error"))
                .map(Value::to_string)
                .unwrap_or_else(|| "Completed".to_owned());
            let mcp_res = if failed {
                call_mcp_tool_result::Result::Error(call_mcp_tool_result::Error { message: text })
            } else {
                call_mcp_tool_result::Result::Success(call_mcp_tool_result::Success {
                    results: vec![call_mcp_tool_result::success::Result {
                        result: Some(call_mcp_tool_result::success::result::Result::Text(
                            call_mcp_tool_result::success::result::Text { text },
                        )),
                    }],
                })
            };
            let res_msg = make_message(
                task_id,
                request_id,
                MessageKind::ToolCallResult(ToolCallResult {
                    tool_call_id: entry.warp_action_id,
                    context: None,
                    result: Some(ToolResult::CallMcpTool(CallMcpToolResult {
                        result: Some(mcp_res),
                    })),
                }),
            );
            vec![add_messages_action(task_id, vec![res_msg])]
        }
        _ => Vec::new(),
    }
}

fn map_plan_update(
    todo_list_id: &mut Option<String>,
    plan_arr: &[Value],
    task_id: &str,
    request_id: &str,
) -> Vec<ClientAction> {
    *todo_list_id = Some(Uuid::new_v4().to_string());
    let mut items = Vec::new();
    let mut completed_ids = Vec::new();

    for (idx, step) in plan_arr.iter().enumerate() {
        let title = step["step"].as_str().unwrap_or_default().to_owned();
        if title.is_empty() {
            continue;
        }
        let id = format!("step-{idx}");
        if step["status"].as_str() == Some("completed") {
            completed_ids.push(id.clone());
        }
        items.push(TodoItem {
            id,
            title,
            description: String::new(),
        });
    }
    if items.is_empty() {
        return Vec::new();
    }

    let mut msgs = vec![make_message(
        task_id,
        request_id,
        MessageKind::UpdateTodos(UpdateTodos {
            operation: Some(TodoOperation::CreateTodoList(CreateTodoList {
                initial_todos: items,
            })),
        }),
    )];
    if !completed_ids.is_empty() {
        msgs.push(make_message(
            task_id,
            request_id,
            MessageKind::UpdateTodos(UpdateTodos {
                operation: Some(TodoOperation::MarkTodosCompleted(MarkTodosCompleted {
                    todo_ids: completed_ids,
                })),
            }),
        ));
    }
    vec![add_messages_action(task_id, msgs)]
}

fn make_message(task_id: &str, request_id: &str, kind: MessageKind) -> Message {
    Message {
        id: Uuid::new_v4().to_string(),
        task_id: task_id.to_owned(),
        request_id: request_id.to_owned(),
        timestamp: Some(prost_types::Timestamp::from(SystemTime::now())),
        message: Some(kind),
        ..Default::default()
    }
}

fn add_messages_action(task_id: &str, messages: Vec<Message>) -> ClientAction {
    ClientAction {
        action: Some(client_action::Action::AddMessagesToTask(
            AddMessagesToTask {
                task_id: task_id.to_owned(),
                messages,
            },
        )),
    }
}

async fn send_actions(
    tx: &async_channel::Sender<Result<ResponseEvent, Arc<AIApiError>>>,
    actions: Vec<ClientAction>,
) -> Result<(), ()> {
    if actions.is_empty() {
        return Ok(());
    }
    tx.send(Ok(ResponseEvent {
        r#type: Some(EventType::ClientActions(ClientActions { actions })),
    }))
    .await
    .map_err(|_| ())
}
