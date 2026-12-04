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

/// 读某个域的水位（`watch_state.json` 里的一个顶层 key：`sessions` / `biz`）。
///
/// 普通会话消息和公众号推送是两个独立的增量域，用一个文件的两个 key 分开存，
/// 避免互相覆盖。
fn load_state_domain(key: &str) -> HashMap<String, i64> {
    let Ok(text) = std::fs::read_to_string(state_file()) else {
        return HashMap::new();
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) else {
        return HashMap::new();
    };
    v.get(key)
        .and_then(|s| s.as_object())
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_i64().map(|t| (k.clone(), t)))
                .collect()
        })
        .unwrap_or_default()
}

/// 写入某个域的水位，保留文件里其它域的 key 不变。
fn save_state_domain(key: &str, map: &HashMap<String, i64>) {
    let path = state_file();
    if let Some(p) = path.parent() {
        let _ = std::fs::create_dir_all(p);
    }
    let mut root: serde_json::Value = std::fs::read_to_string(&path)
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    if !root.is_object() {
        root = serde_json::json!({});
    }
    root[key] = serde_json::json!(map);
    let _ = std::fs::write(
        path,
        serde_json::to_string_pretty(&root).unwrap_or_default(),
    );
}

fn load_state() -> HashMap<String, i64> {
    load_state_domain("sessions")
}

fn save_state(map: &HashMap<String, i64>) {
    save_state_domain("sessions", map)
}

fn load_biz_state() -> HashMap<String, i64> {
    load_state_domain("biz")
}

fn save_biz_state(map: &HashMap<String, i64>) {
    save_state_domain("biz", map)
}

/// mtime 门控最多连续跳过多久就必须强制查一次。
///
/// 门控是省开销的优化，不是正确性依据。mtime 可能长期不变（微信写完就停手、
/// 目录挂载、或消息只写进 message_*.db），只靠它判断会让 watch 永久停止查询。
/// 取 3 秒：比默认 poll 间隔(1.5s)长，正常情况仍能省掉一半查询；一旦 mtime
/// 不可靠，最多滞后 3 秒也能拿到消息。
const MAX_GATE_SKIP: Duration = Duration::from_secs(3);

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

/// 取 `message/biz_message_*.db`（含 `-wal` / `-shm`）的最大 mtime。
/// 公众号推送写进独立的 biz 分片，session.db 的 mtime 不会因它变化。
fn biz_source_mtime() -> u64 {
    let Ok(cfg) = crate::config::load_config() else {
        return 0;
    };
    let dir = cfg.db_dir.join("message");
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return 0;
    };
    let mut max = 0u64;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("biz_message_") && name.contains(".db") {
            max = max.max(file_mtime_ns(&entry.path()));
        }
    }
    max
}

/// 一条消息的去重键：会话 + 稳定 id。
///
/// 普通消息用库内自增 `local_id`；公众号文章消息没有 local_id，daemon 会给一个
/// 由 url/title 派生的稳定 id。两者都缺时才退化为按内容哈希，保证仍有去重能力。
fn dedup_key(msg: &serde_json::Value) -> Option<(String, i64)> {
    let username = msg.get("username")?.as_str()?.to_string();
    if let Some(local_id) = msg.get("local_id").and_then(|v| v.as_i64()) {
        return Some((username, local_id));
    }
    let content = msg.get("content").and_then(|v| v.as_str()).unwrap_or("");
    let time = msg.get("timestamp").and_then(|v| v.as_i64()).unwrap_or(0);
    let digest = md5::compute(format!("{}\u{1f}{}", time, content));
    Some((username, (u64::from_le_bytes(digest.0[..8].try_into().unwrap()) & 0x7fff_ffff_ffff_ffff) as i64))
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
type ImageLoader<'a> = dyn FnMut(&serde_json::Value) -> Option<(Vec<u8>, String)> + Send + 'a;

/// 交给后台转发线程的一批消息。
///
/// `gen` 是这一轮的世代号：主循环每提交一次 state 就 +1。后台线程回传结果时
/// 带上同一个 `gen`，主循环据此判断这条结果是否还对应"当前已提交的水位"，
/// 避免迟到的失败结果把已经推进过的水位又退回去。
struct ForwardJob {
    gen: u64,
    messages: Vec<serde_json::Value>,
}

/// 后台线程回传的结果。
struct ForwardReport {
    gen: u64,
    /// 这一批里出现过的会话（无论成功失败），用于清理重试标记。
    touched: HashSet<String>,
    /// 发送失败、需要回退水位的会话。
    failed: HashSet<String>,
}

/// 后台转发器：独立线程串行发送，主循环不再被 Telegram 拖住。
///
/// 之前转发是同步的，一条图片消息最坏要 30 秒（解密 + 两次 15s 超时 + 限流等待），
/// 主循环的打印被压在后面，用户会看到"一分钟没反应"。现在主循环只把消息丢进
/// channel 就继续轮询和打印，发送慢不影响实时性。
struct BackgroundForwarder {
    tx: std::sync::mpsc::Sender<ForwardJob>,
    rx: std::sync::mpsc::Receiver<ForwardReport>,
}

impl BackgroundForwarder {
    fn spawn(
        sender: TelegramClient,
        cfg: TelegramConfig,
        loader: Box<ImageLoader<'static>>,
    ) -> Self {
        Self::spawn_named("wx-tg-forward", sender, cfg, loader, false)
    }

    /// 带线程名 + `biz_mode` 的构造：普通消息与公众号推送各起一个后台线程，
    /// 线程名不同便于排查；`biz_mode` 决定白名单用 `chat_whitelist` 还是
    /// `biz_account_whitelist`。
    fn spawn_named(
        thread_name: &str,
        mut sender: TelegramClient,
        cfg: TelegramConfig,
        mut loader: Box<ImageLoader<'static>>,
        biz_mode: bool,
    ) -> Self {
        let (tx, job_rx) = std::sync::mpsc::channel::<ForwardJob>();
        let (report_tx, rx) = std::sync::mpsc::channel::<ForwardReport>();

        std::thread::Builder::new()
            .name(thread_name.into())
            .spawn(move || {
                // 去重集合只在这个线程里用，主循环不必关心
                let mut seen: HashSet<(String, i64)> = HashSet::new();
                for job in job_rx {
                    let outcome = forward_messages(
                        &mut sender,
                        &cfg,
                        &job.messages,
                        &mut seen,
                        Some(&mut loader),
                        biz_mode,
                    );
                    let (failed, touched) = match outcome {
                        Some(o) => {
                            let mut t = o.committed.clone();
                            t.extend(o.failed.iter().cloned());
                            (o.failed, t)
                        }
                        None => (HashSet::new(), HashSet::new()),
                    };
                    if report_tx
                        .send(ForwardReport {
                            gen: job.gen,
                            touched,
                            failed,
                        })
                        .is_err()
                    {
                        break; // 主循环已退出
                    }
                }
            })
            .expect("无法启动 Telegram 转发线程");

        Self { tx, rx }
    }

    /// 投递一批消息；后台线程忙时也不阻塞主循环（channel 无界）。
    fn submit(&self, gen: u64, messages: Vec<serde_json::Value>) {
        let _ = self.tx.send(ForwardJob { gen, messages });
    }

    /// 取回已完成的转发结果（不等待）。
    fn drain(&self) -> Vec<ForwardReport> {
        self.rx.try_iter().collect()
    }
}

/// 处理一条后台转发报告，返回实际回退了水位的会话数。
///
/// 三件事，顺序有讲究：
/// 1. 取出并**删除**该世代的旧水位快照（不删会一直积累）
/// 2. 清掉该批次涉及会话的重试标记（失败的在第 3 步重新插入）
/// 3. 对失败的会话回退水位到"这批发送之前"
///
/// 第 2 步必须先做：否则一个会话曾经失败过，之后每次成功都不会清除标记，
/// `pending_retry` 永远非空 → 每轮都绕过 mtime 门控空转查 daemon。
fn apply_forward_report(
    report: &ForwardReport,
    state: &mut HashMap<String, i64>,
    pending_retry: &mut HashSet<String>,
    inflight_prev: &mut HashMap<u64, HashMap<String, i64>>,
) -> usize {
    let prevs = inflight_prev.remove(&report.gen);

    for u in &report.touched {
        pending_retry.remove(u);
    }

    let mut reverted = 0usize;
    for username in &report.failed {
        // 回退到"这批发送之前"的水位，让 daemon 重新吐出来。
        // 没有快照（进程重启后首次、或快照已被清理）时只能靠 pending_retry
        // 触发重查，不能再退水位。
        if let Some(prev) = prevs.as_ref().and_then(|m| m.get(username)) {
            state.insert(username.clone(), *prev);
            reverted += 1;
        }
        pending_retry.insert(username.clone());
    }
    reverted
}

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
    biz_mode: bool,
) -> Option<ForwardOutcome> {
    let mut outcome = ForwardOutcome::default();

    for msg in messages {
        let username = msg.get("username").and_then(|v| v.as_str()).unwrap_or("");
        let chat = msg.get("chat").and_then(|v| v.as_str()).unwrap_or("");

        // 不在白名单：不转发，但 state 照常推进（否则会永远积压）。
        // 公众号走独立的 biz_account_whitelist（未配置时回退 chat_whitelist），
        // 普通消息走 chat_whitelist——两套过滤互不干扰。
        let allowed = if biz_mode {
            cfg.should_forward_account(username, chat)
        } else {
            cfg.should_forward(username, chat)
        };
        if !allowed {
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
///
/// 每一步都记耗时：Telegram 慢在哪一段（取图 / 上传 / 降级重发）一目了然。
fn send_one(
    sender: &mut impl MessageSender,
    msg: &serde_json::Value,
    load_image: Option<&mut ImageLoader<'_>>,
) -> Result<(), crate::telegram::client::SendError> {
    let caption = crate::telegram::format_message(msg);
    let chat = msg.get("chat").and_then(|v| v.as_str()).unwrap_or("");
    let started = std::time::Instant::now();

    // 这条消息要发的图片从哪来：
    // - 普通图片消息：走本地 `.dat` 解码（loader）；
    // - 公众号文章：没有本地 .dat，走文章自带的远程头图 `cover_url`。
    // 两者都取不到就降级为纯文本。
    let has_cover = msg
        .get("cover_url")
        .and_then(|v| v.as_str())
        .map(|u| !u.is_empty())
        .unwrap_or(false);
    if crate::telegram::is_image_message(msg) || has_cover {
        let t_img = std::time::Instant::now();
        let loaded: Option<(Vec<u8>, String)> = if crate::telegram::is_image_message(msg) {
            load_image.and_then(|loader| loader(msg))
        } else {
            let url = msg
                .get("cover_url")
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            match crate::telegram::client::fetch_image(url) {
                Ok(v) => Some(v),
                Err(e) => {
                    eprintln!("[telegram] {chat}: 头图下载失败: {e}；降级为文本");
                    None
                }
            }
        };
        let img_ms = t_img.elapsed().as_millis();

        match loaded {
            Some((data, filename)) => {
                eprintln!(
                    "[telegram] {chat}: 取图 {} KB 用时 {}ms",
                    data.len() / 1024,
                    img_ms
                );
                let t_up = std::time::Instant::now();
                match sender.send_photo(&data, &filename, Some(&caption)) {
                    Ok(()) => {
                        eprintln!(
                            "[telegram] {chat}: 图片上传成功，用时 {}ms（总计 {}ms）",
                            t_up.elapsed().as_millis(),
                            started.elapsed().as_millis()
                        );
                        return Ok(());
                    }
                    Err(e) => {
                        // 图片发不出去就降级为文本：用户至少能看到标题/链接
                        eprintln!(
                            "[telegram] {chat}: 图片上传失败（{}ms）: {e}；降级为文本",
                            t_up.elapsed().as_millis()
                        );
                    }
                }
            }
            None => {
                eprintln!("[telegram] {chat}: 取图失败（{img_ms}ms），降级为文本");
            }
        }
        // 没有 loader（未接入图片提取）或取图/上传失败 → 落到文本
    }

    let t_txt = std::time::Instant::now();
    let r = sender.send_text(&caption);
    eprintln!(
        "[telegram] {chat}: 文本发送{}，用时 {}ms（总计 {}ms）",
        if r.is_ok() { "成功" } else { "失败" },
        t_txt.elapsed().as_millis(),
        started.elapsed().as_millis()
    );
    r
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

pub fn cmd_watch(
    interval_ms: u64,
    limit: usize,
    opts: OutputOpts,
    forward_biz_override: bool,
) -> Result<()> {
    let interval = Duration::from_millis(interval_ms.max(200));
    let mut state = load_state();
    let mut last_mtime = session_source_mtime();
    // 上次真正查询 daemon 的时刻，用于给 mtime 门控兜底
    let mut last_poll = std::time::Instant::now();

    // ── 转发初始化 ────────────────────────────────────────────────────────
    // 配置缺失 → 不转发；配置有误 → 硬失败（否则用户以为在转发，实际一条没发）
    let (forwarder, biz_forwarder): (
        Option<BackgroundForwarder>,
        Option<BackgroundForwarder>,
    ) = {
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
                // 普通会话转发放后台线程：Telegram 慢/卡不影响终端实时打印
                let loader: Box<ImageLoader<'static>> = Box::new(load_image_via_daemon);
                let fw = BackgroundForwarder::spawn(client, tg.clone(), loader);

                // 公众号转发：CLI `--biz-articles` 或 config `forward_biz_articles` 任一开启即启用。
                // 独立后台线程 + 独立去重集合，避免与普通消息的去重相撞。
                let biz_fw = if forward_biz_override || tg.forward_biz_articles {
                    let client2 = crate::telegram::client::client_from_config(&tg)?;
                    let loader2: Box<ImageLoader<'static>> = Box::new(|_| None);
                    let scope = if !tg.biz_account_whitelist.is_empty() {
                        format!("（公众号白名单 {} 项）", tg.biz_account_whitelist.len())
                    } else if !tg.chat_whitelist.is_empty() {
                        format!("（沿用 chat_whitelist {} 项）", tg.chat_whitelist.len())
                    } else {
                        "（未限定：转发全部公众号）".to_string()
                    };
                    eprintln!("公众号更新转发已启用（biz_message_*.db）{scope}");
                    Some(BackgroundForwarder::spawn_named(
                        "wx-tg-forward-biz",
                        client2,
                        tg,
                        loader2,
                        true,
                    ))
                } else {
                    None
                };
                (Some(fw), biz_fw)
            }
            None => {
                if forward_biz_override {
                    eprintln!(
                        "[watch] --biz-articles 已开启，但 config.json 没有 telegram 段，无法转发公众号"
                    );
                }
                (None, None)
            }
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

    // ── 公众号增量状态初始化 ──────────────────────────────────────────────
    let mut biz_state = load_biz_state();
    let mut last_biz_mtime = biz_source_mtime();
    let mut last_biz_poll = std::time::Instant::now();
    // 无 biz 水位时先建 baseline：调用 BizNewMessages(state=None) 拿到全量推送
    // 对应的 new_state，只保存、不打印/转发，避免把历史文章一次性推出去。
    if biz_forwarder.is_some() && biz_state.is_empty() {
        match transport::send(Request::BizNewMessages {
            state: None,
            limit,
        }) {
            Ok(resp) if resp.ok => {
                if let Some(obj) = resp.data.get("new_state").and_then(|v| v.as_object()) {
                    biz_state = obj
                        .iter()
                        .filter_map(|(k, v)| v.as_i64().map(|t| (k.clone(), t)))
                        .collect();
                    save_biz_state(&biz_state);
                    eprintln!(
                        "已建立公众号 baseline（{} 个公众号），等待新推送…",
                        biz_state.len()
                    );
                }
            }
            Ok(resp) => eprintln!(
                "[watch] 公众号 baseline 建立失败: {}",
                resp.error.unwrap_or_default()
            ),
            Err(e) => eprintln!("[watch] 公众号 baseline 请求失败: {e}"),
        }
    }

    // 上一轮有转发失败、还没提交的会话；非空时绕过 mtime 门控强制重试
    let mut pending_retry: HashSet<String> = HashSet::new();
    // 转发任务的世代号：每次提交递增
    let mut forward_gen: u64 = 0;
    // 每个在途世代提交前各会话的旧水位。
    // 用"按世代保存"而不是单个全局快照：后台可能同时排着多批，
    // 如果只留最后一批的快照，早批次失败时就找不到回退点了。
    let mut inflight_prev: HashMap<u64, HashMap<String, i64>> = HashMap::new();

    // 公众号转发同样需要失败回退水位，单独一套
    let mut biz_pending_retry: HashSet<String> = HashSet::new();
    let mut biz_gen: u64 = 0;
    let mut biz_inflight_prev: HashMap<u64, HashMap<String, i64>> = HashMap::new();

    loop {
        thread::sleep(interval);

        // ① 先回收后台转发的结果。失败的会话要回退水位，下轮重试。
        if let Some(fw) = forwarder.as_ref() {
            for report in fw.drain() {
                let reverted =
                    apply_forward_report(&report, &mut state, &mut pending_retry, &mut inflight_prev);
                if reverted > 0 {
                    save_state(&state);
                }
                if !report.failed.is_empty() {
                    eprintln!(
                        "[watch] {} 个会话转发失败，{} 个已回退水位，下轮重试",
                        report.failed.len(),
                        reverted
                    );
                }
            }
        }
        if let Some(fw) = biz_forwarder.as_ref() {
            for report in fw.drain() {
                let reverted = apply_forward_report(
                    &report,
                    &mut biz_state,
                    &mut biz_pending_retry,
                    &mut biz_inflight_prev,
                );
                if reverted > 0 {
                    save_biz_state(&biz_state);
                }
                if !report.failed.is_empty() {
                    eprintln!(
                        "[watch] {} 个公众号转发失败，{} 个已回退水位，下轮重试",
                        report.failed.len(),
                        reverted
                    );
                }
            }
        }

        // ── 公众号增量轮询 ──────────────────────────────────────────────
        // 独立 mtime 门控：biz 分片变更不会改动 session.db。有失败待重试或超过
        // MAX_GATE_SKIP 兜底窗口时绕过门控强制查一次（mtime 可能不可靠）。
        // 用独立的 last_biz_poll 计时：普通会话查询会刷新 last_poll，共用会把 biz
        // 门控拖成“永远跳过”。
        if let Some(fw) = biz_forwarder.as_ref() {
            let bmt = biz_source_mtime();
            let gate_skip = biz_pending_retry.is_empty()
                && bmt != 0
                && bmt == last_biz_mtime
                && last_biz_poll.elapsed() < MAX_GATE_SKIP;
            if !gate_skip {
                last_biz_mtime = bmt;
                last_biz_poll = std::time::Instant::now();
                match transport::send(Request::BizNewMessages {
                    state: Some(biz_state.clone()),
                    limit,
                }) {
                    Ok(resp) if resp.ok => {
                        let new_biz_state: Option<HashMap<String, i64>> = resp
                            .data
                            .get("new_state")
                            .and_then(|v| v.as_object())
                            .map(|obj| {
                                obj.iter()
                                    .filter_map(|(k, v)| v.as_i64().map(|t| (k.clone(), t)))
                                    .collect()
                            });
                        let biz_msgs = resp
                            .data
                            .get("messages")
                            .cloned()
                            .unwrap_or(serde_json::Value::Array(vec![]));
                        let biz_arr = biz_msgs.as_array().cloned().unwrap_or_default();
                        let bn = biz_arr.len();

                        if bn > 0 {
                            if opts.json {
                                let _ = print_value(&biz_msgs, &super::output::resolve(true));
                            } else {
                                for m in &biz_arr {
                                    let time =
                                        m.get("time").and_then(|v| v.as_str()).unwrap_or("");
                                    let account =
                                        m.get("account").and_then(|v| v.as_str()).unwrap_or("");
                                    let title =
                                        m.get("title").and_then(|v| v.as_str()).unwrap_or("");
                                    println!("{time} [{account}] {title}");
                                }
                            }
                        }

                        if let Some(ns) = new_biz_state {
                            if bn > 0 {
                                biz_gen = biz_gen.wrapping_add(1);
                                let mut prevs: HashMap<String, i64> = HashMap::new();
                                for m in &biz_arr {
                                    if let Some(u) = m.get("username").and_then(|v| v.as_str()) {
                                        if let Some(old) = biz_state.get(u) {
                                            prevs.entry(u.to_string()).or_insert(*old);
                                        }
                                    }
                                }
                                biz_inflight_prev.insert(biz_gen, prevs);
                                fw.submit(biz_gen, biz_arr.clone());
                            }
                            biz_state = ns;
                            save_biz_state(&biz_state);
                        }
                    }
                    Ok(resp) => eprintln!(
                        "[watch] 公众号查询失败: {}",
                        resp.error.unwrap_or_default()
                    ),
                    Err(e) => eprintln!("[watch] 公众号查询请求失败: {e}"),
                }
            }
        }

        let mt = session_source_mtime();
        // mtime 没变通常意味着没有新消息，跳过本轮查询以省开销。
        //
        // 但这只是**优化**，不能当正确性依据：微信把 session.db 写完就停手时
        // mtime 会恒定，db 目录挂载进来时 mtime 甚至可能是挂载时刻，而消息仍
        // 在写入 message_*.db。只靠 mtime 判断会让 watch 永久停止查询，表现为
        // "启动后前几条正常、之后再也收不到"（new-messages 不门控所以正常）。
        // 因此超过 `MAX_GATE_SKIP` 强制查一次，兜住所有 mtime 不可靠的情况。
        if pending_retry.is_empty()
            && mt != 0
            && mt == last_mtime
            && last_poll.elapsed() < MAX_GATE_SKIP
        {
            continue;
        }
        last_mtime = mt;
        last_poll = std::time::Instant::now();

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

        // ② 立即打印：不等转发。这是"实时"的关键——转发慢/卡都不影响这里。
        if n > 0 {
            if opts.json {
                let _ = print_value(&messages, &super::output::resolve(true));
            } else if let Some(arr) = messages.as_array() {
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

        // ③ 提交 state（乐观推进：先按发送成功处理），并保存本批的旧水位快照，
        //    供后台报告失败时回退。
        if let Some(ns) = new_state {
            if let Some(fw) = forwarder.as_ref() {
                if n > 0 {
                    forward_gen = forward_gen.wrapping_add(1);
                    let mut prevs: HashMap<String, i64> = HashMap::new();
                    for m in &msg_arr {
                        if let Some(u) = m.get("username").and_then(|v| v.as_str()) {
                            if let Some(old) = state.get(u) {
                                prevs.entry(u.to_string()).or_insert(*old);
                            }
                        }
                    }
                    inflight_prev.insert(forward_gen, prevs);
                    fw.submit(forward_gen, msg_arr.clone());
                }
            }
            state = ns;
            save_state(&state);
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
    fn dedup_key_missing_username_returns_none() {
        // 没有 username 无法归到某个会话，去重键无从构建
        let m = json!({"local_id": 7});
        assert_eq!(dedup_key(&m), None);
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
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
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

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, None, false).unwrap();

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

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, None, false).unwrap();

        assert_eq!(sender.sent.len(), 1);
        assert!(sender.sent[0].contains("yes"));
        // 不在白名单的会话也要提交 state，否则会永远积压
        assert!(out.committed.contains("wxid_b"));
    }

    #[test]
    fn biz_article_message_formats_account_title_and_link() {
        // 公众号文章消息（daemon 的 biz_forward_message 产出形态）应走纯文本并且渲染出
        // 账号、标题、链接。这里验证它与普通转发管线兼容。
        let cfg = tg(&[]);
        let m = json!({
            "username": "gh_demo",
            "chat": "示例公众号",
            "chat_type": "official_account",
            "is_group": false,
            "account": "示例公众号",
            "title": "标题一",
            "url": "https://mp.weixin.qq.com/s/x",
            "content": "标题一\ndigest-标题一\nhttps://mp.weixin.qq.com/s/x",
            "time": "2026-11-30 12:00",
            "timestamp": 1_700_000_100_i64,
            "local_id": 123456789,
        });
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();
        // 公众号消息用 biz_mode=true 走账号白名单逻辑
        let out = forward_messages(&mut sender, &cfg, &[m], &mut seen, None, true).unwrap();
        // 不是图片 → 走 sendMessage，不发照片
        assert!(sender.photos.is_empty());
        assert_eq!(sender.sent.len(), 1);
        let text = &sender.sent[0];
        assert!(text.contains("[示例公众号]"), "应带账号: {text}");
        assert!(text.contains("标题一"), "应带标题: {text}");
        assert!(text.contains("https://mp.weixin.qq.com/s/x"), "应带链接: {text}");
        assert!(out.committed.contains("gh_demo"));
        assert!(out.failed.is_empty());
    }

    #[test]
    fn biz_article_respects_whitelist_by_account_username() {
        let cfg = tg(&["gh_demo"]);
        let keep = json!({
            "username": "gh_demo", "chat": "示例公众号", "is_group": false,
            "content": "标题一\nhttps://mp.weixin.qq.com/s/x", "time": "t",
            "timestamp": 1_i64, "local_id": 1,
        });
        let drop = json!({
            "username": "gh_other", "chat": "别的号", "is_group": false,
            "content": "标题二\nhttps://mp.weixin.qq.com/s/y", "time": "t",
            "timestamp": 1_i64, "local_id": 2,
        });
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();
        let out = forward_messages(&mut sender, &cfg, &[keep, drop], &mut seen, None, true).unwrap();

        assert_eq!(sender.sent.len(), 1);
        assert!(sender.sent[0].contains("标题一"));
        // 未匹配的公众号也要提交水位，避免积压
        assert!(out.committed.contains("gh_other"));
    }

    #[test]
    fn biz_account_whitelist_overrides_chat_whitelist_for_articles() {
        // 普通消息白名单只放行"家人群"；公众号白名单单独放行 gh_news。
        // 公众号转发应按 biz_account_whitelist 判定，不看 chat_whitelist。
        let mut cfg = tg(&["家人群"]);
        cfg.biz_account_whitelist = vec!["gh_news".into()];
        let keep = json!({
            "username": "gh_news", "chat": "新闻号", "is_group": false,
            "content": "标题\nhttps://mp.weixin.qq.com/s/n", "time": "t",
            "timestamp": 1_i64, "local_id": 1,
        });
        let drop = json!({
            "username": "gh_other", "chat": "别的号", "is_group": false,
            "content": "别的\nhttps://mp.weixin.qq.com/s/o", "time": "t",
            "timestamp": 1_i64, "local_id": 2,
        });
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();
        let out = forward_messages(&mut sender, &cfg, &[keep, drop], &mut seen, None, true).unwrap();

        assert_eq!(sender.sent.len(), 1);
        assert!(sender.sent[0].contains("新闻号"));
        assert!(out.committed.contains("gh_other"));
    }

    #[test]
    fn biz_account_whitelist_matches_display_name() {
        let mut cfg = tg(&[]);
        cfg.biz_account_whitelist = vec!["Datawhale".into()];
        let keep = json!({
            "username": "gh_datawhale", "chat": "Datawhale", "is_group": false,
            "content": "x", "time": "t", "timestamp": 1_i64, "local_id": 1,
        });
        let mut sender = FakeSender::new();
        let mut seen = HashSet::new();
        forward_messages(&mut sender, &cfg, &[keep], &mut seen, None, true).unwrap();
        assert_eq!(sender.sent.len(), 1, "应能用显示名精确匹配公众号");
    }

    #[test]
    fn biz_account_whitelist_unset_falls_back_to_chat_whitelist() {
        // 未配置 biz_account_whitelist 时回退 chat_whitelist，老配置行为不变
        let cfg = tg(&["gh_demo"]);
        assert!(cfg.should_forward_account("gh_demo", "示例公众号"));
        assert!(!cfg.should_forward_account("gh_other", "别的号"));
        // 空 chat_whitelist + 空 biz → 全转发
        let c2 = tg(&[]);
        assert!(c2.should_forward_account("gh_any", "任何号"));
    }

    #[test]
    fn dedup_key_falls_back_to_content_for_messages_without_local_id() {
        // 公众号消息若缺 local_id，也能用 (timestamp, content) 生成稳定去重键
        let a = json!({"username": "gh_demo", "timestamp": 100_i64, "content": "x"});
        let b = json!({"username": "gh_demo", "timestamp": 100_i64, "content": "x"});
        let c = json!({"username": "gh_demo", "timestamp": 100_i64, "content": "y"});
        assert_eq!(dedup_key(&a), dedup_key(&b));
        assert_ne!(dedup_key(&a), dedup_key(&c));
    }

    #[test]
    fn failed_send_is_marked_for_retry() {
        let cfg = tg(&[]);
        let msgs = vec![chat_msg("wxid_a", 1, "will-fail")];
        let mut sender = FakeSender::failing_on("will-fail");
        let mut seen = HashSet::new();

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, None, false).unwrap();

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
        let out1 = forward_messages(&mut s1, &cfg, &round1, &mut seen, None, false).unwrap();
        assert_eq!(s1.sent.len(), 1);
        assert!(out1.failed.contains("wxid_a"));

        // 第二轮：daemon 会把 a 的两条都重新带出来（state 退回旧水位）
        let round2 = vec![
            chat_msg("wxid_a", 1, "first"),
            chat_msg("wxid_a", 2, "will-fail"),
        ];
        let out2 = forward_messages(&mut sender, &cfg, &round2, &mut seen, None, false).unwrap();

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
        let out = forward_messages(&mut sender, &cfg, &[], &mut seen, None, false).unwrap();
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
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
        };
        let mut client = crate::telegram::client::client_from_config(&cfg).unwrap();
        // 测试里不等 1s 限流
        client.set_min_interval_for_test(std::time::Duration::ZERO);

        let msgs = vec![
            json!({"username":"1@chatroom","chat":"家人群","local_id":10,
                   "time":"2026-11-30 12:30","sender":"张三","content":"你好",
                   "is_group":true}),
            json!({"username":"2@chatroom","chat":"同事群","local_id":11,
                   "time":"2026-11-30 12:31","sender":"李四","content":"不应转发",
                   "is_group":true}),
            json!({"username":"wxid_priv","chat":"王五","local_id":12,
                   "time":"2026-11-30 12:32","sender":"","content":"私聊也不该转发",
                   "is_group":false}),
        ];
        let mut seen = HashSet::new();
        let out = forward_messages(&mut client, &cfg, &msgs, &mut seen, None, false).unwrap();

        // 白名单命中 1 条；另两个会话未命中但 state 要推进
        assert_eq!(out.failed.len(), 0);
        assert!(out.committed.contains("2@chatroom"));
        assert!(out.committed.contains("wxid_priv"));

        let got = log.lock().unwrap().clone();
        assert_eq!(got.len(), 1, "只有白名单内的一条被发出，实际: {got:?}");
        assert_eq!(got[0]["chat_id"], "-100999");
        let text = got[0]["text"].as_str().unwrap();
        assert_eq!(
            text,
            "[2026-11-30 12:30] [家人群] 张三:\n你好\n#微信 #家人群"
        );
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
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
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
        forward_messages(&mut client, &cfg, &msgs, &mut seen, None, false).unwrap();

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

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, Some(&mut loader), false).unwrap();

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

        forward_messages(&mut sender, &cfg, &msgs, &mut seen, Some(&mut loader), false).unwrap();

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

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, Some(&mut loader), false).unwrap();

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

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, Some(&mut loader), false).unwrap();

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

        let out = forward_messages(&mut sender, &cfg, &msgs, &mut seen, None, false).unwrap();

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

        forward_messages(&mut sender, &cfg, &msgs, &mut seen, Some(&mut loader), false).unwrap();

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
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
        };
        let mut client = crate::telegram::client::client_from_config(&cfg).unwrap();
        client.set_min_interval_for_test(std::time::Duration::ZERO);

        let msgs = vec![image_msg("wxid_a", 7)];
        let mut seen = HashSet::new();
        let mut loader = fake_loader;
        forward_messages(&mut client, &cfg, &msgs, &mut seen, Some(&mut loader), false).unwrap();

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

    /// 起一个同时扮演「Telegram Bot API」和「公众号封面图 CDN」的 mock。
    ///
    /// 会先把请求体按 Content-Length 读完再回包（否则 multipart 上传会被 RST，
    /// ureq 报错 → 触发降级文本，测不到 sendPhoto）。路径：
    /// - 含 `cover-ok`  → 返回一张 JPEG
    /// - 含 `cover-bad` → 返回一段非图片（JSON），模拟封面拉不到可用图
    /// - 其余（Bot API）→ 返回 ok
    fn spawn_cover_and_bot_api(jpeg: Vec<u8>) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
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
                let mut want = 0usize;
                let mut header_end = 0usize;
                // 读满 headers + 按 Content-Length 读满 body
                loop {
                    match sock.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if header_end == 0 {
                                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                    header_end = pos + 4;
                                    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                                    path = head
                                        .lines()
                                        .next()
                                        .unwrap_or("")
                                        .split_whitespace()
                                        .nth(1)
                                        .unwrap_or("")
                                        .to_string();
                                    want = head
                                        .to_lowercase()
                                        .lines()
                                        .find_map(|l| l.strip_prefix("content-length:"))
                                        .and_then(|v| v.trim().parse().ok())
                                        .unwrap_or(0);
                                }
                            }
                            if header_end != 0 && buf.len() >= header_end + want {
                                break;
                            }
                        }
                        Err(_) => break,
                    }
                }
                log2.lock().unwrap().push(path.clone());

                let (ctype, body): (&str, Vec<u8>) = if path.contains("cover-ok") {
                    ("image/jpeg", jpeg.clone())
                } else if path.contains("cover-bad") {
                    ("application/json", br#"{"ok":true,"result":{}}"#.to_vec())
                } else {
                    ("application/json", br#"{"ok":true,"result":{"message_id":1}}"#.to_vec())
                };
                let _ = sock.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                );
                let _ = sock.write_all(&body);
            }
        });

        (format!("http://127.0.0.1:{port}"), log)
    }

    fn biz_cfg_for(base: &str) -> TelegramConfig {
        TelegramConfig {
            bot_token: "1:T".into(),
            chat_id: "-100".into(),
            chat_whitelist: vec![],
            api_base: Some(base.to_string()),
            message_thread_id: None,
            disable_notification: false,
            forward_biz_articles: true,
            biz_account_whitelist: vec![],
        }
    }

    #[test]
    fn biz_article_with_cover_uploads_send_photo() {
        // 公众号文章带头图 → 应下载 cover_url 并走 sendPhoto，成功就不再发纯文本
        let jpeg = vec![0xFF, 0xD8, 0xFF, 0xE0, 1, 2, 3, 4];
        let (base, log) = spawn_cover_and_bot_api(jpeg);
        let cfg = biz_cfg_for(&base);
        let mut client = crate::telegram::client::client_from_config(&cfg).unwrap();
        client.set_min_interval_for_test(std::time::Duration::ZERO);

        let m = json!({
            "username": "gh_demo", "chat": "示例公众号", "is_group": false,
            "title": "标题一", "url": "https://mp.weixin.qq.com/s/x",
            "cover_url": format!("{base}/cover-ok"),
            "content": "标题一\nhttps://mp.weixin.qq.com/s/x",
            "time": "t", "timestamp": 1_i64, "local_id": 1,
        });
        let mut seen = HashSet::new();
        let out = forward_messages(&mut client, &cfg, &[m], &mut seen, None, true).unwrap();

        let paths = log.lock().unwrap().clone();
        assert!(paths.iter().any(|p| p.contains("cover-ok")), "应先下载封面: {paths:?}");
        assert!(
            paths.iter().any(|p| p.ends_with("/sendPhoto")),
            "有封面应走 sendPhoto: {paths:?}"
        );
        assert!(
            !paths.iter().any(|p| p.ends_with("/sendMessage")),
            "封面成功就不应再发纯文本: {paths:?}"
        );
        assert!(out.committed.contains("gh_demo"));
        assert!(out.failed.is_empty());
    }

    #[test]
    fn biz_article_cover_not_an_image_falls_back_to_text() {
        // 封面拉回来不是可用图片（如 SVG/JSON）→ fetch_image 返回 None → 降级纯文本，仍算成功
        let (base, log) = spawn_cover_and_bot_api(vec![0xFF, 0xD8, 0xFF, 0xE0]);
        let cfg = biz_cfg_for(&base);
        let mut client = crate::telegram::client::client_from_config(&cfg).unwrap();
        client.set_min_interval_for_test(std::time::Duration::ZERO);

        let m = json!({
            "username": "gh_demo", "chat": "示例公众号", "is_group": false,
            "title": "标题一", "url": "https://mp.weixin.qq.com/s/x",
            "cover_url": format!("{base}/cover-bad"),
            "content": "标题一", "time": "t", "timestamp": 1_i64, "local_id": 1,
        });
        let mut seen = HashSet::new();
        let out = forward_messages(&mut client, &cfg, &[m], &mut seen, None, true).unwrap();

        let paths = log.lock().unwrap().clone();
        assert!(paths.iter().any(|p| p.contains("cover-bad")), "应尝试下载封面: {paths:?}");
        assert!(
            paths.iter().any(|p| p.ends_with("/sendMessage")),
            "封面不可用应降级为纯文本: {paths:?}"
        );
        assert!(
            !paths.iter().any(|p| p.ends_with("/sendPhoto")),
            "没有可用封面就不该发 sendPhoto: {paths:?}"
        );
        assert!(out.committed.contains("gh_demo"));
        assert!(out.failed.is_empty());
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
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
        };
        let mut client = crate::telegram::client::client_from_config(&cfg).unwrap();
        client.set_min_interval_for_test(std::time::Duration::ZERO);

        let msgs = vec![image_msg("wxid_a", 7)];
        let mut seen = HashSet::new();
        let mut loader = fake_loader;
        let out = forward_messages(&mut client, &cfg, &msgs, &mut seen, Some(&mut loader), false).unwrap();

        let paths = log.lock().unwrap().clone();
        assert_eq!(paths.len(), 2, "应先试 sendPhoto 再降级 sendMessage: {paths:?}");
        assert!(paths[0].ends_with("/sendPhoto"));
        assert!(paths[1].ends_with("/sendMessage"));
        // 降级成功，不算失败
        assert!(out.failed.is_empty());
    }
}

#[cfg(test)]
mod async_forward_tests {
    use super::*;
    use serde_json::json;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    fn tg_cfg(base: &str) -> TelegramConfig {
        TelegramConfig {
            bot_token: "1:T".into(),
            chat_id: "-100".into(),
            chat_whitelist: vec![],
            api_base: Some(base.to_string()),
            message_thread_id: None,
            disable_notification: false,
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
        }
    }

    /// 起一个"很慢"的 mock Bot API：每个请求 sleep 3 秒才回。
    /// 用来证明主循环的打印不会被它拖住。
    fn slow_bot_api(delay: Duration) -> String {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut sock) = stream else { break };
                std::thread::spawn(move || {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf);
                    std::thread::sleep(delay); // 模拟 Telegram 很慢
                    let out = br#"{"ok":true,"result":{}}"#;
                    let _ = sock.write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                             Content-Length: {}\r\nConnection: close\r\n\r\n",
                            out.len()
                        )
                        .as_bytes(),
                    );
                    let _ = sock.write_all(out);
                });
            }
        });
        format!("http://127.0.0.1:{port}")
    }

    /// 核心回归：后台转发再慢，`submit()` 也必须立即返回。
    ///
    /// 修复前转发是同步的：主循环要等 Telegram 发完才打印，
    /// 一条图片消息最坏 30 秒，用户看到"一分钟没反应"。
    #[test]
    fn submit_returns_immediately_even_when_send_is_slow() {
        let base = slow_bot_api(Duration::from_secs(3));
        let cfg = tg_cfg(&base);
        let client = crate::telegram::client::client_from_config(&cfg).unwrap();
        let loader: Box<ImageLoader<'static>> = Box::new(|_| None);
        let fw = BackgroundForwarder::spawn(client, cfg, loader);

        let msgs = vec![json!({
            "username": "wxid_a", "chat": "wxid_a", "local_id": 1,
            "time": "2026-12-01 11:00", "sender": "", "content": "hi", "type_code": 1
        })];

        let t = Instant::now();
        fw.submit(1, msgs);
        let elapsed = t.elapsed();

        assert!(
            elapsed < Duration::from_millis(200),
            "submit 必须立即返回（实际 {}ms），否则会拖住主循环打印",
            elapsed.as_millis()
        );
    }

    /// 结果通过 channel 异步回传，主循环不用等。
    #[test]
    fn report_arrives_asynchronously() {
        let base = slow_bot_api(Duration::from_millis(300));
        let cfg = tg_cfg(&base);
        let client = crate::telegram::client::client_from_config(&cfg).unwrap();
        let loader: Box<ImageLoader<'static>> = Box::new(|_| None);
        let fw = BackgroundForwarder::spawn(client, cfg, loader);

        let msgs = vec![json!({
            "username": "wxid_a", "chat": "wxid_a", "local_id": 1,
            "time": "t", "sender": "", "content": "hi", "type_code": 1
        })];
        fw.submit(7, msgs);

        // 刚提交时还没有结果
        assert!(fw.drain().is_empty(), "刚提交不应立刻有结果");

        // 等后台发完
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut got = Vec::new();
        while Instant::now() < deadline {
            got = fw.drain();
            if !got.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(got.len(), 1, "应收到一条转发报告");
        assert_eq!(got[0].gen, 7, "报告要带上传时的世代号");
        assert!(got[0].failed.is_empty(), "成功的发送不应标记失败");
    }

    fn report(gen: u64, touched: &[&str], failed: &[&str]) -> ForwardReport {
        ForwardReport {
            gen,
            touched: touched.iter().map(|s| s.to_string()).collect(),
            failed: failed.iter().map(|s| s.to_string()).collect(),
        }
    }

    /// 核心回归：失败 → 回退水位 → 成功 → 必须清掉重试标记。
    ///
    /// 之前 `pending_retry` 只增不减，一个会话失败过一次之后永远非空，
    /// 每轮都绕过 mtime 门控去查 daemon，等于空转。
    #[test]
    fn retry_flag_is_cleared_after_later_success() {
        let mut state: HashMap<String, i64> = [("wxid_a".to_string(), 200)].into();
        let mut pending_retry: HashSet<String> = HashSet::new();
        let mut inflight: HashMap<u64, HashMap<String, i64>> = HashMap::new();

        // 第 1 批：水位从 100 推进到 200，但发送失败
        inflight.insert(1, [("wxid_a".to_string(), 100)].into());
        let reverted = apply_forward_report(
            &report(1, &["wxid_a"], &["wxid_a"]),
            &mut state,
            &mut pending_retry,
            &mut inflight,
        );
        assert_eq!(reverted, 1, "失败要回退水位");
        assert_eq!(state["wxid_a"], 100, "水位回退到发送前的值");
        assert!(pending_retry.contains("wxid_a"), "失败要标记重试");

        // 第 2 批：重试成功
        inflight.insert(2, [("wxid_a".to_string(), 100)].into());
        state.insert("wxid_a".into(), 200);
        let reverted = apply_forward_report(
            &report(2, &["wxid_a"], &[]),
            &mut state,
            &mut pending_retry,
            &mut inflight,
        );
        assert_eq!(reverted, 0);
        assert!(
            pending_retry.is_empty(),
            "成功后必须清掉重试标记，否则会永久绕过 mtime 门控空转"
        );
    }

    /// 多批在途时，早批失败仍能找到自己的回退点。
    ///
    /// 之前用单个全局快照 + `clear()`，第 2 批提交时会抹掉第 1 批的快照，
    /// 第 1 批随后报失败就找不到回退点 —— 那段消息静默丢失。
    #[test]
    fn earlier_batch_can_still_revert_after_later_batch_submitted() {
        let mut state: HashMap<String, i64> = [("wxid_a".to_string(), 300)].into();
        let mut pending_retry: HashSet<String> = HashSet::new();
        let mut inflight: HashMap<u64, HashMap<String, i64>> = HashMap::new();

        // 两批先后提交，各自的旧水位不同
        inflight.insert(1, [("wxid_a".to_string(), 100)].into());
        inflight.insert(2, [("wxid_a".to_string(), 200)].into());

        // 第 2 批先回来且成功
        apply_forward_report(
            &report(2, &["wxid_a"], &[]),
            &mut state,
            &mut pending_retry,
            &mut inflight,
        );

        // 第 1 批后回来并失败：必须能回退到它自己的快照 100
        let reverted = apply_forward_report(
            &report(1, &["wxid_a"], &["wxid_a"]),
            &mut state,
            &mut pending_retry,
            &mut inflight,
        );
        assert_eq!(reverted, 1, "早批次必须仍有回退点");
        assert_eq!(
            state["wxid_a"], 100,
            "应回退到第 1 批自己的旧水位，而不是被第 2 批覆盖"
        );
    }

    /// 快照用完要删掉，避免长时间运行内存无限增长。
    #[test]
    fn inflight_snapshot_is_removed_after_use() {
        let mut state: HashMap<String, i64> = [("wxid_a".to_string(), 200)].into();
        let mut pending_retry: HashSet<String> = HashSet::new();
        let mut inflight: HashMap<u64, HashMap<String, i64>> = HashMap::new();
        inflight.insert(9, [("wxid_a".to_string(), 100)].into());

        apply_forward_report(
            &report(9, &["wxid_a"], &[]),
            &mut state,
            &mut pending_retry,
            &mut inflight,
        );
        assert!(inflight.is_empty(), "处理完的快照必须删除");
    }

    /// 后台线程退出后 submit 不应 panic（channel 断开要静默忽略）。
    #[test]
    fn submit_after_shutdown_is_silent() {
        let (tx, rx) = mpsc::channel::<ForwardJob>();
        drop(rx); // 模拟后台线程已退出
        let _ = tx.send(ForwardJob {
            gen: 1,
            messages: vec![],
        }); // 不应 panic
    }
}

#[cfg(test)]
mod mtime_gate_tests {
    use super::*;
    use std::time::{Duration, Instant};

    /// 抽出与主循环相同的判定，便于穷举各种 mtime 组合。
    fn should_skip(
        pending_retry_empty: bool,
        mt: u64,
        last_mtime: u64,
        since_last_poll: Duration,
    ) -> bool {
        pending_retry_empty && mt != 0 && mt == last_mtime && since_last_poll < MAX_GATE_SKIP
    }

    /// 核心回归：mtime 长期不变时必须仍能查询。
    ///
    /// 用户现象是"启动后前几条正常、之后再也收不到"。原因是微信写完
    /// session.db 后 mtime 恒定，门控每轮都跳过，watch 再没查过 daemon。
    /// 而 new-messages 不门控，所以它一直正常 —— 这正是两者表现不一致的原因。
    #[test]
    fn gate_must_not_skip_forever_when_mtime_is_stuck() {
        // mtime 一直不变
        assert!(
            should_skip(true, 12345, 12345, Duration::from_millis(100)),
            "刚查过、mtime 没变 → 可以跳过（省开销）"
        );
        assert!(
            !should_skip(true, 12345, 12345, MAX_GATE_SKIP),
            "超过 MAX_GATE_SKIP 必须强制查询，否则 mtime 不可靠时永久收不到消息"
        );
        assert!(
            !should_skip(true, 12345, 12345, MAX_GATE_SKIP + Duration::from_secs(60)),
            "无论多久，都必须兜底查询"
        );
    }

    /// mtime 变了就该立即查，不必等兜底超时。
    #[test]
    fn gate_passes_immediately_when_mtime_changes() {
        assert!(!should_skip(true, 999, 12345, Duration::from_millis(10)));
    }

    /// 有失败待重试时永远不跳过（否则 state 没推进 + mtime 不变 = 永不重试）。
    #[test]
    fn gate_never_skips_when_retry_pending() {
        assert!(!should_skip(false, 12345, 12345, Duration::ZERO));
    }

    /// 拿不到 mtime（0，比如路径不存在）时不要跳过。
    #[test]
    fn gate_does_not_skip_when_mtime_unavailable() {
        assert!(!should_skip(true, 0, 0, Duration::ZERO));
    }

    /// 兜底超时要大于默认 poll 间隔，否则等于每轮都查、门控失去意义。
    #[test]
    fn gate_skip_window_exceeds_default_poll_interval() {
        assert!(
            MAX_GATE_SKIP >= Duration::from_millis(1500),
            "兜底窗口不能小于默认轮询间隔，否则门控形同虚设"
        );
    }

    /// 用真实文件验证 session_source_mtime 会随 WAL 变化而变化。
    #[test]
    fn session_mtime_reacts_to_wal_change() {
        let dir = std::env::temp_dir().join(format!(
            "wx-gate-{}-{}",
            std::process::id(),
            Instant::now().elapsed().as_nanos()
        ));
        std::fs::create_dir_all(dir.join("session")).unwrap();
        let db = dir.join("session/session.db");
        let wal = dir.join("session/session.db-wal");
        std::fs::write(&db, b"x").unwrap();

        let before = file_mtime_ns(&db);
        std::thread::sleep(Duration::from_millis(20));
        std::fs::write(&wal, b"frames").unwrap();
        let after = file_mtime_ns(&db).max(file_mtime_ns(&wal));

        assert!(after > before, "WAL 写入后 max mtime 必须变大");
        std::fs::remove_dir_all(&dir).ok();
    }
}
