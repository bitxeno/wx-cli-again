//! `wx watch` — 轮询 session 变更并打印新消息事件，可选转发到 Telegram。
//!
//! 转发语义是**至少一次**：先发送、后提交 state。发送失败的会话保留旧 state，
//! 下一轮重试；代价是可能重复投递，用 `(username, local_id)` 在内存里去重。

use super::output::{print_value, OutputOpts};
use super::transport;
use crate::ipc::Request;
use crate::telegram::client::TelegramClient;
use crate::telegram::{MessageSender, TelegramConfig};
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

fn state_file() -> PathBuf {
    crate::config::cli_dir().join("watch_state.json")
}

fn load_state() -> HashMap<String, i64> {
    let Ok(text) = std::fs::read_to_string(state_file()) else {
        return HashMap::new();
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) else {
        return HashMap::new();
    };
    v.get("sessions")
        .and_then(|s| s.as_object())
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_i64().map(|t| (k.clone(), t)))
                .collect()
        })
        .unwrap_or_default()
}

fn save_state(map: &HashMap<String, i64>) {
    let path = state_file();
    if let Some(p) = path.parent() {
        let _ = std::fs::create_dir_all(p);
    }
    let _ = std::fs::write(
        path,
        serde_json::to_string_pretty(&serde_json::json!({ "sessions": map })).unwrap_or_default(),
    );
}

fn file_mtime_ns(p: &std::path::Path) -> u64 {
    std::fs::metadata(p)
        .and_then(|m| m.modified())
        .map(|t| {
            t.duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0)
        })
        .unwrap_or(0)
}

/// 取 session.db / -wal / -shm 的最大 mtime。
/// WeChat 常只 append WAL，主文件 mtime 可能长时间不变。
fn session_source_mtime() -> u64 {
    let Ok(cfg) = crate::config::load_config() else {
        return 0;
    };
    let base = cfg.db_dir.join("session/session.db");
    let wal = cfg.db_dir.join("session/session.db-wal");
    let shm = cfg.db_dir.join("session/session.db-shm");
    file_mtime_ns(&base)
        .max(file_mtime_ns(&wal))
        .max(file_mtime_ns(&shm))
}

/// 一条消息的去重键：会话 + 库内自增 id。
fn dedup_key(msg: &serde_json::Value) -> Option<(String, i64)> {
    let username = msg.get("username")?.as_str()?.to_string();
    let local_id = msg.get("local_id")?.as_i64()?;
    Some((username, local_id))
}

/// 转发结果汇总。
#[derive(Default)]
struct ForwardOutcome {
    /// 全部消息发送成功的会话，可以推进 state。
    committed: HashSet<String>,
    /// 有消息发送失败的会话，必须保留旧 state 以便下轮重试。
    failed: HashSet<String>,
}

/// 图片字节的来源。由调用方提供（生产环境走 daemon 的 `Extract`）。
///
/// 抽成闭包是为了让转发逻辑能在测试里喂假图片，不必真的解密 `.dat`。
type ImageLoader<'a> = dyn FnMut(&serde_json::Value) -> Option<(Vec<u8>, String)> + 'a;

/// 把本轮消息按白名单转发到 Telegram。
///
/// 返回 `None` 表示没有启用转发（此时调用方走原来的「无条件推进 state」逻辑）。
///
/// 图片消息优先走 `sendPhoto`；取不到图片或上传失败时**降级为文本**，
/// 不会因此判定整条消息失败——用户至少能看到占位信息。
fn forward_messages(
    sender: &mut impl MessageSender,
    cfg: &TelegramConfig,
    messages: &[serde_json::Value],
    seen: &mut HashSet<(String, i64)>,
    mut load_image: Option<&mut ImageLoader<'_>>,
) -> Option<ForwardOutcome> {
    let mut outcome = ForwardOutcome::default();

    for msg in messages {
        let username = msg.get("username").and_then(|v| v.as_str()).unwrap_or("");
        let chat = msg.get("chat").and_then(|v| v.as_str()).unwrap_or("");

        // 不在白名单：不转发，但 state 照常推进（否则会永远积压）
        if !cfg.should_forward(username, chat) {
            outcome.committed.insert(username.to_string());
            continue;
        }

        // 重试造成的重复投递：已发过就不再发
        if let Some(key) = dedup_key(msg) {
            if !seen.insert(key) {
                outcome.committed.insert(username.to_string());
                continue;
            }
        }

        let result = send_one(sender, msg, load_image.as_deref_mut());

        match result {
            Ok(()) => {
                outcome.committed.insert(username.to_string());
            }
            Err(e) => {
                eprintln!("[telegram] 转发失败（{chat}）: {e}；下一轮重试");
                // 发送失败要把去重键放回去，否则重试时会被当成"已发过"而跳过
                if let Some(key) = dedup_key(msg) {
                    seen.remove(&key);
                }
                outcome.failed.insert(username.to_string());
            }
        }
    }

    Some(outcome)
}

/// 发送单条消息：图片走 `sendPhoto` 并在失败时降级为文本，其余走 `sendMessage`。
fn send_one(
    sender: &mut impl MessageSender,
    msg: &serde_json::Value,
    load_image: Option<&mut ImageLoader<'_>>,
) -> Result<(), crate::telegram::client::SendError> {
    let caption = crate::telegram::format_message(msg);

    if crate::telegram::is_image_message(msg) {
        if let Some(loader) = load_image {
            match loader(msg) {
                Some((data, filename)) => {
                    match sender.send_photo(&data, &filename, Some(&caption)) {
                        Ok(()) => return Ok(()),
                        Err(e) => {
                            // 图片发不出去就降级为文本：用户至少能看到"[图片]"占位
                            eprintln!("[telegram] 图片发送失败，降级为文本: {e}");
                        }
                    }
                }
                None => {
                    eprintln!("[telegram] 取不到图片数据，降级为文本");
                }
            }
        }
        // 没有 loader（未接入图片提取）或取图/上传失败 → 落到文本
    }

    sender.send_text(&caption)
}

/// 根据转发结果算出要落盘的 state。
///
/// 只有「全部成功」或「不在白名单」的会话才推进；失败的保留旧值，
/// 这样下一轮 `new_messages` 仍会把它们的消息带出来重试。
fn commit_state(
    new_state: &HashMap<String, i64>,
    old_state: &HashMap<String, i64>,
    outcome: &ForwardOutcome,
) -> HashMap<String, i64> {
    let mut merged = new_state.clone();
    for username in &outcome.failed {
        // 失败优先：即使本轮也有消息成功，整会话都退回旧水位，
        // 宁可重复几条，也不要漏。
        match old_state.get(username) {
            Some(old) => {
                merged.insert(username.clone(), *old);
            }
            None => {
                // 首次见到就失败：没有旧水位可用，移除后由 fallback 逻辑兜住
                merged.remove(username);
            }
        }
    }
    merged
}

/// 从 daemon 取一张图片的字节。
///
/// 走的是现成的 `Extract` 链路：`attachment_id` → `message_resource.db` →
/// 本地 `.dat` → decoder。daemon 把解码结果写到一个临时文件，我们再读回来，
/// 因为 IPC 只传路径不传二进制。
///
/// 返回 `(图片字节, 文件名)`；任何一步失败都返回 `None`，由调用方降级为文本。
fn load_image_via_daemon(msg: &serde_json::Value) -> Option<(Vec<u8>, String)> {
    use crate::attachment::{AttachmentId, AttachmentKind};

    let username = msg.get("username").and_then(|v| v.as_str())?;
    let local_id = crate::telegram::message_local_id(msg)?;
    let create_time = msg.get("timestamp").and_then(|v| v.as_i64())?;

    let id = AttachmentId {
        v: 1,
        chat: username.to_string(),
        local_id,
        create_time,
        kind: AttachmentKind::Image,
        db: None,
    };
    let id_str = match id.encode() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("[telegram] 构造 attachment_id 失败: {e}");
            return None;
        }
    };

    // 用固定临时文件：daemon 直接写盘，我们读完即删
    let tmp = std::env::temp_dir().join(format!(
        "wx-tg-{}-{}.img",
        std::process::id(),
        local_id
    ));
    let out = tmp.to_string_lossy().to_string();

    let resp = match transport::send(Request::Extract {
        attachment_id: id_str,
        output: out.clone(),
        overwrite: true,
    }) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("[telegram] 请求提取图片失败: {e}");
            return None;
        }
    };

    if !resp.ok {
        eprintln!(
            "[telegram] 提取图片失败: {}",
            resp.error.unwrap_or_default()
        );
        let _ = std::fs::remove_file(&tmp);
        return None;
    }

    let data = match std::fs::read(&tmp) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("[telegram] 读取解码后的图片失败: {e}");
            return None;
        }
    };
    let _ = std::fs::remove_file(&tmp);

    if data.is_empty() {
        eprintln!("[telegram] 解码后的图片为空");
        return None;
    }

    // 扩展名来自 decoder 探测出的真实格式（jpg/png/gif/webp…）
    let format = resp
        .data
        .get("format")
        .and_then(|v| v.as_str())
        .unwrap_or("jpg");
    Some((data, format!("photo.{format}")))
}

pub fn cmd_watch(interval_ms: u64, limit: usize, opts: OutputOpts) -> Result<()> {
    let interval = Duration::from_millis(interval_ms.max(200));
    let mut state = load_state();
    let mut last_mtime = session_source_mtime();

    // ── 转发初始化 ────────────────────────────────────────────────────────
    // 配置缺失 → 不转发；配置有误 → 硬失败（否则用户以为在转发，实际一条没发）
    let mut forwarder: Option<(TelegramClient, TelegramConfig)> = {
        let cfg = crate::config::load_config()?;
        if let Some(err) = cfg.telegram_error {
            anyhow::bail!("config.json 的 telegram 配置有误：{err}");
        }
        match cfg.telegram {
            Some(tg) => {
                let client = crate::telegram::client::client_from_config(&tg)?;
                eprintln!(
                    "Telegram 转发已启用 → chat_id={}{}",
                    tg.chat_id,
                    if tg.chat_whitelist.is_empty() {
                        "（白名单为空：转发全部会话）".to_string()
                    } else {
                        format!("（白名单 {} 项）", tg.chat_whitelist.len())
                    }
                );
                Some((client, tg))
            }
            None => None,
        }
    };

    eprintln!(
        "watching session.db(+wal) (poll {}ms). Ctrl+C 退出…",
        interval.as_millis()
    );

    // 首次：若无 state，只同步快照不刷屏
    if state.is_empty() {
        let resp = transport::send(Request::NewMessages {
            state: None,
            limit,
            with_meta: false,
            debug_source: false,
        })?;
        if let Some(obj) = resp.data.get("new_state").and_then(|v| v.as_object()) {
            state = obj
                .iter()
                .filter_map(|(k, v)| v.as_i64().map(|t| (k.clone(), t)))
                .collect();
            save_state(&state);
            eprintln!("已建立 baseline（{} 会话），等待新消息…", state.len());
        }
    }

    // 已成功投递的消息键，用于压掉重试带来的重复
    let mut seen: HashSet<(String, i64)> = HashSet::new();
    // 上一轮有转发失败、还没提交的会话；非空时绕过 mtime 门控强制重试
    let mut pending_retry: HashSet<String> = HashSet::new();

    loop {
        thread::sleep(interval);
        let mt = session_source_mtime();
        // mtime 没变通常意味着没有新消息；但若有转发失败的会话待重试，
        // 必须绕过这道门，否则 state 没推进 + mtime 不变 = 永远不再重试。
        if pending_retry.is_empty() && mt != 0 && mt == last_mtime {
            continue;
        }
        last_mtime = mt;

        let resp = transport::send(Request::NewMessages {
            state: Some(state.clone()),
            limit,
            with_meta: false,
            debug_source: false,
        })?;
        if !resp.ok {
            eprintln!("watch error: {}", resp.error.unwrap_or_default());
            continue;
        }

        let new_state: Option<HashMap<String, i64>> =
            resp.data.get("new_state").and_then(|v| v.as_object()).map(|obj| {
                obj.iter()
                    .filter_map(|(k, v)| v.as_i64().map(|t| (k.clone(), t)))
                    .collect()
            });

        let messages = resp
            .data
            .get("messages")
            .cloned()
            .unwrap_or(serde_json::Value::Array(vec![]));
        let msg_arr = messages.as_array().cloned().unwrap_or_default();
        let n = msg_arr.len();

        // ── 转发（先发后提交）───────────────────────────────────────────
        let outcome = match (&mut forwarder, new_state.as_ref()) {
            (Some((client, tg)), _) if n > 0 => {
                let mut loader = load_image_via_daemon;
                forward_messages(client, tg, &msg_arr, &mut seen, Some(&mut loader))
            }
            _ => None,
        };

        // ── 提交 state ──────────────────────────────────────────────────
        if let Some(ns) = new_state {
            state = match &outcome {
                Some(out) => commit_state(&ns, &state, out),
                // 未启用转发：保持原有语义，无条件推进
                None => ns,
            };
            pending_retry = outcome
                .as_ref()
                .map(|o| o.failed.clone())
                .unwrap_or_default();

            // 去重集合只在"可能被重发"的窗口内有用：已提交的会话不会再被
            // daemon 带回来，它们的键可以丢掉。不裁剪的话长时间运行会一直涨。
            seen.retain(|(username, _)| pending_retry.contains(username));

            save_state(&state);
        }

        if n == 0 {
            continue;
        }

        if opts.json {
            let _ = print_value(&messages, &super::output::resolve(true));
        } else {
            // 逐条打印一行摘要
            if let Some(arr) = messages.as_array() {
                for m in arr {
                    let time = m.get("time").and_then(|v| v.as_str()).unwrap_or("");
                    let chat = m.get("chat").and_then(|v| v.as_str()).unwrap_or("");
                    let sender = m.get("sender").and_then(|v| v.as_str()).unwrap_or("");
                    let content = m.get("content").and_then(|v| v.as_str()).unwrap_or("");
                    let one_line: String = content.chars().take(80).collect();
                    if sender.is_empty() {
                        println!("{time} [{chat}] {one_line}");
                    } else {
                        println!("{time} [{chat}] {sender}: {one_line}");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn msg(username: &str, local_id: i64) -> serde_json::Value {
        json!({
            "username": username,
            "chat": username,
            "local_id": local_id,
            "time": "2026-11-30 12:00",
            "content": "hi",
        })
    }

    #[test]
    fn dedup_key_uses_username_and_local_id() {
        assert_eq!(
            dedup_key(&msg("wxid_a", 7)),
            Some(("wxid_a".to_string(), 7))
        );
    }

    #[test]
    fn dedup_key_missing_local_id_returns_none() {
        let m = json!({"username": "wxid_a"});
        assert_eq!(dedup_key(&m), None);
    }

    #[test]
    fn commit_state_keeps_old_watermark_for_failed_sessions() {
        let new_state: HashMap<String, i64> =
            [("a".to_string(), 100), ("b".to_string(), 200)].into();
        let old_state: HashMap<String, i64> = [("a".to_string(), 50)].into();
        let mut outcome = ForwardOutcome::default();
        outcome.committed.insert("b".to_string());
        outcome.failed.insert("a".to_string());

        let merged = commit_state(&new_state, &old_state, &outcome);
        // a 发送失败 → 退回旧水位 50，下轮重试
        assert_eq!(merged.get("a"), Some(&50));
        // b 成功 → 推进到 200
        assert_eq!(merged.get("b"), Some(&200));
    }

    #[test]
    fn commit_state_removes_failed_session_without_old_watermark() {
        // 首次见到就失败：没有旧水位，移除该键，由 new_messages 的
        // fallback_ts 逻辑兜住（不会把 since 锁死在 0）
        let new_state: HashMap<String, i64> = [("a".to_string(), 100)].into();
        let old_state: HashMap<String, i64> = HashMap::new();
        let mut outcome = ForwardOutcome::default();
        outcome.failed.insert("a".to_string());

        let merged = commit_state(&new_state, &old_state, &outcome);
        assert!(!merged.contains_key("a"));
    }

    #[test]
    fn commit_state_passes_through_when_nothing_failed() {
        let new_state: HashMap<String, i64> = [("a".to_string(), 100)].into();
        let old_state: HashMap<String, i64> = [("a".to_string(), 50)].into();
        let outcome = ForwardOutcome::default();

        let merged = commit_state(&new_state, &old_state, &outcome);
        assert_eq!(merged.get("a"), Some(&100));
    }

    #[test]
    fn commit_state_reverts_whole_session_even_if_some_messages_succeeded() {
        // a 有两条消息，一条成功一条失败 → 整会话退回旧水位（宁可重复不可漏）
        let new_state: HashMap<String, i64> = [("a".to_string(), 300)].into();
        let old_state: HashMap<String, i64> = [("a".to_string(), 100)].into();
        let mut outcome = ForwardOutcome::default();
        outcome.committed.insert("a".to_string());
        outcome.failed.insert("a".to_string());

        let merged = commit_state(&new_state, &old_state, &outcome);
        assert_eq!(merged.get("a"), Some(&100));
    }

    // ── forward_messages 链路（用假发送器，不联网）────────────────────────

    use crate::telegram::client::SendError;

    /// 记录发送内容；`fail_for` 里的子串会让发送失败。
    struct FakeSender {
        sent: Vec<String>,
        fail_for: Vec<String>,
        /// 收到的图片：(字节数, 文件名, caption)
        photos: Vec<(usize, String, String)>,
        fail_photo: bool,
    }

    impl FakeSender {
        fn new() -> Self {
            Self {
                sent: Vec::new(),
                fail_for: Vec::new(),
                photos: Vec::new(),
                fail_photo: false,
            }
        }
        fn failing_on(substr: &str) -> Self {
            Self {
                sent: Vec::new(),
                fail_for: vec![substr.to_string()],
                photos: Vec::new(),
                fail_photo: false,
            }
        }
        fn failing_photo() -> Self {
            Self {
                sent: Vec::new(),
                fail_for: Vec::new(),
                photos: Vec::new(),
                fail_photo: true,
            }
        }
    }

    impl MessageSender for FakeSender {
        fn send_text(&mut self, text: &str) -> Result<(), SendError> {
            if self.fail_for.iter().any(|s| text.contains(s)) {
                return Err(SendError {
                    status: Some(500),
                    description: "boom".into(),
                    retry_after: None,
                });
            }
            self.sent.push(text.to_string());
            Ok(())
        }

        fn send_photo(
            &mut self,
            data: &[u8],
            filename: &str,
            caption: Option<&str>,
        ) -> Result<(), SendError> {
            if self.fail_photo {
                return Err(SendError {
                    status: Some(400),
                    description: "photo rejected".into(),
                    retry_after: None,
                });
            }
            self.photos.push((
                data.len(),
                filename.to_string(),
                caption.unwrap_or("").to_string(),
            ));
            Ok(())
        }
    }

    fn tg(whitelist: &[&str]) -> TelegramConfig {
        TelegramConfig {
            bot_token: "1:a".into(),
            chat_id: "-100".into(),
            chat_whitelist: whitelist.iter().map(|s| s.to_string()).collect(),
            api_base: None,
            message_thread_id: None,
            disable_notification: false,
        }
    }

    fn chat_msg(username: &str, local_id: i64, content: &str) -> serde_json::Value {
        json!({
            "username": username,
            "chat": username,
            "local_id": local_id,
            "time": "2026-11-30 12:00",
            "sender": "",
            "content": content,
        })
    }

    #[test]
    fn forwards_all_when_whitelist_empty() {
        let cfg = tg(&[]);
        let msgs = vec![chat_msg("wxid_a", 1, "hello"), chat_msg("wxid_b", 2, "world")];
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, None).unwrap();

        assert_eq!(sender.sent.len(), 2);
        assert!(out.committed.contains("wxid_a"));
        assert!(out.committed.contains("wxid_b"));
        assert!(out.failed.is_empty());
    }

    #[test]
    fn skips_non_whitelisted_but_still_commits_them() {
        let cfg = tg(&["wxid_a"]);
        let msgs = vec![chat_msg("wxid_a", 1, "yes"), chat_msg("wxid_b", 2, "no")];
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, None).unwrap();

        assert_eq!(sender.sent.len(), 1);
        assert!(sender.sent[0].contains("yes"));
        // 不在白名单的会话也要提交 state，否则会永远积压
        assert!(out.committed.contains("wxid_b"));
    }

    #[test]
    fn failed_send_is_marked_for_retry() {
        let cfg = tg(&[]);
        let msgs = vec![chat_msg("wxid_a", 1, "will-fail")];
        let mut sender = FakeSender::failing_on("will-fail");
        let mut seen = HashSet::new();

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, None).unwrap();

        assert!(out.failed.contains("wxid_a"));
        assert!(!out.committed.contains("wxid_a"));
        // 失败的消息不能留在 seen 里，否则重试会被当成"已发过"而跳过
        assert!(seen.is_empty(), "失败的键必须从 seen 中移除");
    }

    #[test]
    fn retry_does_not_resend_already_delivered_message() {
        let cfg = tg(&[]);
        let mut seen = HashSet::new();
        let mut sender = FakeSender::new();

        // 第一轮：两条，第二条失败
        let round1 = vec![
            chat_msg("wxid_a", 1, "first"),
            chat_msg("wxid_a", 2, "will-fail"),
        ];
        let mut s1 = FakeSender::failing_on("will-fail");
        let out1 = forward_messages(&mut s1, &cfg, &round1, &mut seen, None).unwrap();
        assert_eq!(s1.sent.len(), 1);
        assert!(out1.failed.contains("wxid_a"));

        // 第二轮：daemon 会把 a 的两条都重新带出来（state 退回旧水位）
        let round2 = vec![
            chat_msg("wxid_a", 1, "first"),
            chat_msg("wxid_a", 2, "will-fail"),
        ];
        let out2 = forward_messages(&mut sender, &cfg, &round2, &mut seen, None).unwrap();

        // 第一条不该重发（去重生效），第二条重发成功
        assert_eq!(sender.sent.len(), 1, "已成功投递的消息不应重复发送");
        assert!(sender.sent[0].contains("will-fail"));
        assert!(out2.committed.contains("wxid_a"));
        assert!(out2.failed.is_empty());
    }

    #[test]
    fn empty_message_list_commits_nothing() {
        let cfg = tg(&[]);
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();
        let out = forward_messages(&mut sender, &cfg, &[], &mut seen, None).unwrap();
        assert!(out.committed.is_empty());
        assert!(out.failed.is_empty());
    }

    // ── 端到端：真实 TelegramClient + 本地 HTTP mock ─────────────────────
    //
    // 覆盖 配置 → 白名单 → 格式化 → HTTP 请求 → 去重/失败 的完整链路，
    // 只有 daemon 查询那一段是假的。

    use std::io::{Read, Write};
    use std::net::TcpListener;

    /// 起一个记录所有请求的 mock Bot API server，返回 (api_base, 请求记录)。
    fn spawn_bot_api() -> (String, std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log2 = log.clone();

        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut sock) = stream else { break };
                // 读完整请求（头 + body），不能只 read 一次
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let body = loop {
                    match sock.read(&mut chunk) {
                        Ok(0) => break None,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                let end = pos + 4;
                                let headers = String::from_utf8_lossy(&buf[..end]).to_lowercase();
                                let want: usize = headers
                                    .lines()
                                    .find_map(|l| l.strip_prefix("content-length:"))
                                    .and_then(|v| v.trim().parse().ok())
                                    .unwrap_or(0);
                                if buf.len() >= end + want {
                                    let text = String::from_utf8_lossy(&buf[end..end + want]);
                                    break serde_json::from_str(&text).ok();
                                }
                            }
                        }
                        Err(_) => break None,
                    }
                };
                if let Some(b) = body {
                    log2.lock().unwrap().push(b);
                }
                let out = br#"{"ok":true,"result":{"message_id":1}}"#;
                let _ = sock.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n",
                        out.len()
                    )
                    .as_bytes(),
                );
                let _ = sock.write_all(out);
            }
        });

        (format!("http://127.0.0.1:{port}"), log)
    }

    #[test]
    fn e2e_forwards_whitelisted_messages_to_bot_api() {
        let (base, log) = spawn_bot_api();
        let cfg = TelegramConfig {
            bot_token: "123:TESTTOKEN".into(),
            chat_id: "-100999".into(),
            chat_whitelist: vec!["家人群".into()],
            api_base: Some(base),
            message_thread_id: None,
            disable_notification: false,
        };
        let mut client = crate::telegram::client::client_from_config(&cfg).unwrap();
        // 测试里不等 1s 限流
        client.set_min_interval_for_test(std::time::Duration::ZERO);

        let msgs = vec![
            json!({"username":"1@chatroom","chat":"家人群","local_id":10,
                   "time":"2026-11-30 12:30","sender":"张三","content":"你好"}),
            json!({"username":"2@chatroom","chat":"同事群","local_id":11,
                   "time":"2026-11-30 12:31","sender":"李四","content":"不应转发"}),
            json!({"username":"wxid_priv","chat":"王五","local_id":12,
                   "time":"2026-11-30 12:32","sender":"","content":"私聊也不该转发"}),
        ];
        let mut seen = HashSet::new();
        let out = forward_messages(&mut client, &cfg, &msgs, &mut seen, None).unwrap();

        // 白名单命中 1 条；另两个会话未命中但 state 要推进
        assert_eq!(out.failed.len(), 0);
        assert!(out.committed.contains("2@chatroom"));
        assert!(out.committed.contains("wxid_priv"));

        let got = log.lock().unwrap().clone();
        assert_eq!(got.len(), 1, "只有白名单内的一条被发出，实际: {got:?}");
        assert_eq!(got[0]["chat_id"], "-100999");
        let text = got[0]["text"].as_str().unwrap();
        assert_eq!(text, "2026-11-30 12:30 [家人群] 张三: 你好");
    }

    #[test]
    fn e2e_empty_whitelist_forwards_every_chat() {
        let (base, log) = spawn_bot_api();
        let cfg = TelegramConfig {
            bot_token: "1:T".into(),
            chat_id: "-100".into(),
            chat_whitelist: vec![],
            api_base: Some(base),
            message_thread_id: None,
            disable_notification: false,
        };
        let mut client = crate::telegram::client::client_from_config(&cfg).unwrap();
        client.set_min_interval_for_test(std::time::Duration::ZERO);

        let msgs = vec![
            json!({"username":"a@chatroom","chat":"群A","local_id":1,
                   "time":"t1","sender":"甲","content":"一"}),
            json!({"username":"wxid_b","chat":"乙","local_id":2,
                   "time":"t2","sender":"","content":"二"}),
        ];
        let mut seen = HashSet::new();
        forward_messages(&mut client, &cfg, &msgs, &mut seen, None).unwrap();

        let got = log.lock().unwrap().clone();
        assert_eq!(got.len(), 2, "白名单为空应全部转发");
    }

    // ── 图片消息 ─────────────────────────────────────────────────────────

    fn image_msg(username: &str, local_id: i64) -> serde_json::Value {
        json!({
            "username": username,
            "chat": username,
            "local_id": local_id,
            "timestamp": 1_765_000_000,
            "time": "2026-11-30 12:00",
            "sender": "",
            "content": format!("[图片] local_id={local_id}"),
            "type_code": 3,
        })
    }

    /// 假图片加载器：返回固定字节。
    fn fake_loader(_msg: &serde_json::Value) -> Option<(Vec<u8>, String)> {
        Some((vec![0xFF, 0xD8, 0xFF, 0xE0, 1, 2, 3], "photo.jpg".into()))
    }

    /// 取图失败的加载器。
    fn failing_loader(_msg: &serde_json::Value) -> Option<(Vec<u8>, String)> {
        None
    }

    #[test]
    fn image_message_uses_send_photo_not_text() {
        let cfg = tg(&[]);
        let msgs = vec![image_msg("wxid_a", 7)];
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();
        let mut loader = fake_loader;

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, Some(&mut loader)).unwrap();

        assert_eq!(sender.photos.len(), 1, "图片应走 sendPhoto");
        assert!(sender.sent.is_empty(), "不应再发一条文本");
        assert_eq!(sender.photos[0].0, 7, "应带图片字节");
        assert_eq!(sender.photos[0].1, "photo.jpg");
        assert!(out.committed.contains("wxid_a"));
        assert!(out.failed.is_empty());
    }

    #[test]
    fn image_caption_carries_chat_and_time() {
        let cfg = tg(&[]);
        let msgs = vec![image_msg("wxid_a", 7)];
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();
        let mut loader = fake_loader;

        forward_messages(&mut sender, &cfg, &msgs, &mut seen, Some(&mut loader)).unwrap();

        let caption = &sender.photos[0].2;
        assert!(caption.contains("[wxid_a]"), "caption 应带会话: {caption}");
        assert!(caption.contains("2026-11-30"), "caption 应带时间: {caption}");
    }

    #[test]
    fn photo_failure_falls_back_to_text() {
        // 关键需求：图片发不出去就降级为文本，而不是整条失败
        let cfg = tg(&[]);
        let msgs = vec![image_msg("wxid_a", 7)];
        let mut sender = FakeSender::failing_photo();
        let mut seen = HashSet::new();
        let mut loader = fake_loader;

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, Some(&mut loader)).unwrap();

        assert!(sender.photos.is_empty());
        assert_eq!(sender.sent.len(), 1, "降级后应发一条文本");
        assert!(sender.sent[0].contains("[图片]"), "文本应是图片占位");
        // 降级成功 → 不算失败，state 正常推进
        assert!(out.failed.is_empty());
        assert!(out.committed.contains("wxid_a"));
    }

    #[test]
    fn missing_image_data_falls_back_to_text() {
        // 取不到图片（缺 key / 资源不在本地）同样降级
        let cfg = tg(&[]);
        let msgs = vec![image_msg("wxid_a", 7)];
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();
        let mut loader = failing_loader;

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, Some(&mut loader)).unwrap();

        assert!(sender.photos.is_empty());
        assert_eq!(sender.sent.len(), 1);
        assert!(sender.sent[0].contains("[图片]"));
        assert!(out.failed.is_empty());
    }

    #[test]
    fn image_without_loader_falls_back_to_text() {
        // 未接入图片提取（loader=None）时，图片消息仍以文本占位发出
        let cfg = tg(&[]);
        let msgs = vec![image_msg("wxid_a", 7)];
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, None).unwrap();

        assert!(sender.photos.is_empty());
        assert_eq!(sender.sent.len(), 1);
        assert!(sender.sent[0].contains("[图片]"));
        assert!(out.failed.is_empty());
    }

    #[test]
    fn text_message_never_calls_send_photo() {
        let cfg = tg(&[]);
        let msgs = vec![json!({
            "username":"wxid_a","chat":"wxid_a","local_id":1,
            "time":"t","sender":"","content":"普通文本","type_code":1
        })];
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();
        let mut loader = fake_loader;

        forward_messages(&mut sender, &cfg, &msgs, &mut seen, Some(&mut loader)).unwrap();

        assert!(sender.photos.is_empty(), "文本消息不应走 sendPhoto");
        assert_eq!(sender.sent.len(), 1);
    }

    #[test]
    fn is_image_message_detects_type_code_3() {
        assert!(crate::telegram::is_image_message(&image_msg("a", 1)));
        assert!(!crate::telegram::is_image_message(&json!({"type_code": 1})));
        assert!(!crate::telegram::is_image_message(&json!({})));
    }

    // ── 端到端：真实 multipart 上传到本地 mock ───────────────────────────

    /// 起一个记录原始请求（路径 + 原始 body）的 mock，用于校验 multipart 形态。
    fn spawn_raw_bot_api() -> (String, std::sync::Arc<std::sync::Mutex<Vec<(String, Vec<u8>)>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log2 = log.clone();

        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut sock) = stream else { break };
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                let mut path = String::new();
                let mut body = Vec::new();
                loop {
                    match sock.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                let end = pos + 4;
                                if path.is_empty() {
                                    let head = String::from_utf8_lossy(&buf[..end]).to_string();
                                    path = head
                                        .lines()
                                        .next()
                                        .unwrap_or("")
                                        .split_whitespace()
                                        .nth(1)
                                        .unwrap_or("")
                                        .to_string();
                                }
                                let headers = String::from_utf8_lossy(&buf[..end]).to_lowercase();
                                let want: usize = headers
                                    .lines()
                                    .find_map(|l| l.strip_prefix("content-length:"))
                                    .and_then(|v| v.trim().parse().ok())
                                    .unwrap_or(0);
                                if buf.len() >= end + want {
                                    body = buf[end..end + want].to_vec();
                                    break;
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
                log2.lock().unwrap().push((path, body));
                let out = br#"{"ok":true,"result":{"message_id":1}}"#;
                let _ = sock.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n",
                        out.len()
                    )
                    .as_bytes(),
                );
                let _ = sock.write_all(out);
            }
        });

        (format!("http://127.0.0.1:{port}"), log)
    }

    #[test]
    fn e2e_image_uploads_multipart_to_send_photo() {
        let (base, log) = spawn_raw_bot_api();
        let cfg = TelegramConfig {
            bot_token: "1:T".into(),
            chat_id: "-100".into(),
            chat_whitelist: vec![],
            api_base: Some(base),
            message_thread_id: None,
            disable_notification: false,
        };
        let mut client = crate::telegram::client::client_from_config(&cfg).unwrap();
        client.set_min_interval_for_test(std::time::Duration::ZERO);

        let msgs = vec![image_msg("wxid_a", 7)];
        let mut seen = HashSet::new();
        let mut loader = fake_loader;
        forward_messages(&mut client, &cfg, &msgs, &mut seen, Some(&mut loader)).unwrap();

        let got = log.lock().unwrap().clone();
        assert_eq!(got.len(), 1, "应只发一次请求");
        let (path, body) = &got[0];
        assert!(path.ends_with("/sendPhoto"), "应打到 sendPhoto，实际: {path}");

        let text = String::from_utf8_lossy(body);
        // multipart 的 Content-Type 在请求头里；body 是分段内容
        assert!(
            text.contains("formdata-ureq-"),
            "body 应是 multipart 分段: {text:.200}"
        );
        assert!(text.contains("Content-Disposition: form-data"));
        assert!(text.contains("name=\"photo\""), "应含 photo 字段");
        assert!(text.contains("filename=\"photo.jpg\""), "应带文件名");
        assert!(text.contains("name=\"chat_id\""), "应含 chat_id");
        assert!(text.contains("-100"), "chat_id 值应正确");
    }

    #[test]
    fn e2e_photo_failure_degrades_to_text_request() {
        // 让 mock 对 sendPhoto 返回错误，验证真的降级成 sendMessage
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log2 = log.clone();

        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut sock) = stream else { break };
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                let mut path = String::new();
                let mut body = Vec::new();
                loop {
                    match sock.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                let end = pos + 4;
                                if path.is_empty() {
                                    let head = String::from_utf8_lossy(&buf[..end]).to_string();
                                    path = head
                                        .lines()
                                        .next()
                                        .unwrap_or("")
                                        .split_whitespace()
                                        .nth(1)
                                        .unwrap_or("")
                                        .to_string();
                                }
                                let headers = String::from_utf8_lossy(&buf[..end]).to_lowercase();
                                let want: usize = headers
                                    .lines()
                                    .find_map(|l| l.strip_prefix("content-length:"))
                                    .and_then(|v| v.trim().parse().ok())
                                    .unwrap_or(0);
                                if buf.len() >= end + want {
                                    body = buf[end..end + want].to_vec();
                                    break;
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
                log2.lock().unwrap().push(path.clone());

                let (status, out) = if path.ends_with("/sendPhoto") {
                    ("400 Bad Request", br#"{"ok":false,"error_code":400,"description":"PHOTO_REJECTED"}"#.to_vec())
                } else {
                    ("200 OK", br#"{"ok":true,"result":{}}"#.to_vec())
                };
                let _ = sock.write_all(
                    format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n",
                        out.len()
                    )
                    .as_bytes(),
                );
                let _ = sock.write_all(&out);
                let _ = body;
            }
        });

        let cfg = TelegramConfig {
            bot_token: "1:T".into(),
            chat_id: "-100".into(),
            chat_whitelist: vec![],
            api_base: Some(format!("http://127.0.0.1:{port}")),
            message_thread_id: None,
            disable_notification: false,
        };
        let mut client = crate::telegram::client::client_from_config(&cfg).unwrap();
        client.set_min_interval_for_test(std::time::Duration::ZERO);

        let msgs = vec![image_msg("wxid_a", 7)];
        let mut seen = HashSet::new();
        let mut loader = fake_loader;
        let out = forward_messages(&mut client, &cfg, &msgs, &mut seen, Some(&mut loader)).unwrap();

        let paths = log.lock().unwrap().clone();
        assert_eq!(paths.len(), 2, "应先试 sendPhoto 再降级 sendMessage: {paths:?}");
        assert!(paths[0].ends_with("/sendPhoto"));
        assert!(paths[1].ends_with("/sendMessage"));
        // 降级成功，不算失败
        assert!(out.failed.is_empty());
    }
}
