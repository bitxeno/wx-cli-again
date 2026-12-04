//! Telegram Bot API 的最小客户端：只做 `sendMessage`。
//!
//! 几个刻意的取舍：
//!
//! - **不用 `parse_mode`**：微信消息内容里经常出现 `<`、`*`、`_`，HTML/Markdown
//!   解析会失败或把内容吃掉，纯文本最稳。
//! - **限流宁可滞后也不丢**：同一 chat 相邻两次发送至少间隔 1s，超出就 sleep，
//!   不丢弃消息。消息密集时会滞后，这是有意选择。
//! - **错误信息不含 token**：token 在 URL 路径里，日志/报错只保留 Telegram
//!   返回的 description 与状态码。

use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::{json, Value};

use super::TelegramConfig;

/// `sendMessage` 的 `text` 上限（字符数，官方文档：1-4096 characters）。
pub const MAX_TEXT_CHARS: usize = 4096;

/// `sendPhoto` 的图片大小上限（官方文档：at most 10 MB）。
pub const MAX_PHOTO_BYTES: usize = 10 * 1024 * 1024;

/// 下载一张远程图片（公众号封面图等），按 magic bytes 猜扩展名。
///
/// 只接受 http(s) 的 **JPEG / PNG / GIF / WebP**：Telegram 的 `sendPhoto` 不支持
/// SVG 等矢量格式，猜不出格式的一律返回 `None`，由调用方降级为纯文本。
/// 超过 `MAX_PHOTO_BYTES` 直接放弃（省得白下载再被 `send_photo` 拒）。
pub fn fetch_image(url: &str) -> Result<(Vec<u8>, String), String> {
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("非 http(s) 图片地址".into());
    }

    // 跟随重定向；响应可能很大，先限到 16MB（超过 Telegram 上限的稍后会被拒）
    let mut resp = ureq::get(url)
        .call()
        .map_err(|e| format!("下载失败: {e}"))?;

    let status = resp.status().as_u16();
    if !(200..300).contains(&status) {
        return Err(format!("HTTP {status}"));
    }

    let bytes = resp
        .body_mut()
        .with_config()
        .limit(16 * 1024 * 1024)
        .read_to_vec()
        .map_err(|e| format!("读取图片失败: {e}"))?;

    if bytes.len() > MAX_PHOTO_BYTES {
        return Err(format!("图片 {} 字节超过 10MB 上限", bytes.len()));
    }

    let ext = image_ext_from_magic(&bytes).ok_or_else(|| "无法识别的图片格式".to_string())?;
    Ok((bytes, format!("cover.{ext}")))
}

/// 按文件头 magic bytes 猜图片扩展名；不支持的格式返回 `None`。
fn image_ext_from_magic(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("jpg");
    }
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        return Some("png");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("gif");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("webp");
    }
    None
}

/// `sendPhoto` 的 `caption` 上限（官方文档：0-1024 characters）。
pub const MAX_CAPTION_CHARS: usize = 1024;

/// 按文件名后缀猜 MIME，供 multipart 上传使用。
///
/// 猜错不影响 Telegram 收图（它按内容判断），只是让请求头更准确。
fn mime_for_filename(name: &str) -> &'static str {
    match name.rsplit('.').next().map(|s| s.to_ascii_lowercase()) {
        Some(ext) if ext == "png" => "image/png",
        Some(ext) if ext == "gif" => "image/gif",
        Some(ext) if ext == "webp" => "image/webp",
        Some(ext) if ext == "bmp" => "image/bmp",
        _ => "image/jpeg",
    }
}

/// 同一 chat 两次发送的最小间隔。Telegram 对单聊约 1 msg/s。
///
/// 这是**下限**：宁可滞后也不丢消息，超出时 sleep 等待，不丢弃。
const MIN_INTERVAL: Duration = Duration::from_millis(1000);

/// 429 最多重试次数（每次按 Telegram 给的 retry_after 等待）。
const MAX_RATE_LIMIT_RETRIES: u32 = 3;

/// 单次请求超时。Telegram 正常在百毫秒级返回。
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// 把文本裁到 `max` 个**字符**（不是字节）。
///
/// 按字节切会把中文 UTF-8 序列劈开，产生乱码；这里用 `chars()` 保证边界安全。
pub fn truncate_chars(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    let keep = max.saturating_sub(1); // 留一个位置给省略号
    let mut out: String = text.chars().take(keep).collect();
    out.push('…');
    out
}

/// 截断但**保留最后一行**（标签行），正文中间用省略号代替。
///
/// `format_message` 把 `#微信 #群名` 放在末行。直接 `truncate_chars` 会从尾部
/// 截断，长消息的标签就没了——而标签正是用来检索的，丢了等于白加。
///
/// 做法：末行固定保留，其余空间给前半部分，被省略的内容用 `…` 标记。
/// 若末行本身超过 `max`，退回普通截断（此时保标签已不可能）。
pub fn truncate_keeping_last_line(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    let Some((body, last)) = text.rsplit_once('\n') else {
        return truncate_chars(text, max);
    };
    let last_len = last.chars().count();
    // 末行 + 换行 + 至少一个省略号位置
    if last_len + 2 > max {
        return truncate_chars(text, max);
    }
    let body_budget = max - last_len - 1; // 给换行留 1
    let keep = body_budget.saturating_sub(1); // 再留 1 给省略号
    let mut head: String = body.chars().take(keep).collect();
    head.push('…');
    format!("{head}\n{last}")
}

/// `sendMessage` 返回的 Telegram 错误信息（已脱敏，不含 token）。
#[derive(Debug)]
pub struct SendError {
    /// HTTP 状态码；网络层失败时为 None。
    pub status: Option<u16>,
    /// Telegram 的 `description`，或网络层错误文本。
    pub description: String,
    /// 429 时的 `parameters.retry_after`。
    pub retry_after: Option<u64>,
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.status {
            Some(code) => write!(f, "HTTP {}: {}", code, self.description),
            None => write!(f, "{}", self.description),
        }
    }
}

impl std::error::Error for SendError {}

pub struct TelegramClient {
    agent: ureq::Agent,
    /// 形如 `https://api.telegram.org/bot<token>`，不含方法名。
    base: String,
    chat_id: String,
    thread_id: Option<i64>,
    silent: bool,
    /// 上一次成功发送的时刻，用于同 chat 限流。
    last_send: Option<Instant>,
    /// 两次发送的最小间隔；生产用 `MIN_INTERVAL`，测试里设 0 避免等待。
    min_interval: Duration,
}

impl TelegramClient {
    pub fn new(cfg: &TelegramConfig) -> Result<Self> {
        cfg.validate()?;

        let agent: ureq::Agent = ureq::Agent::config_builder()
            // 4xx/5xx 也要读 body：Telegram 的错误描述（含 retry_after）在 JSON 里
            .http_status_as_error(false)
            .timeout_global(Some(REQUEST_TIMEOUT))
            .build()
            .into();

        let base = format!(
            "{}/bot{}",
            cfg.api_base(),
            cfg.bot_token.trim()
        );

        Ok(Self {
            agent,
            base,
            chat_id: cfg.chat_id.trim().to_string(),
            thread_id: cfg.thread_id(),
            silent: cfg.disable_notification,
            last_send: None,
            min_interval: MIN_INTERVAL,
        })
    }

    /// 发送一条文本；超长自动截断，429 按 `retry_after` 等待后重试。
    pub fn send_text(&mut self, text: &str) -> Result<(), SendError> {
        let text = truncate_keeping_last_line(text, MAX_TEXT_CHARS);
        self.throttle();
        self.with_rate_limit_retry(|c| c.post_send_message(&text))
    }

    /// 上传一张图片（`sendPhoto`），`caption` 可选。
    ///
    /// 调用方负责拿到图片字节；本函数只管上传与错误处理。Telegram 对
    /// `sendPhoto` 的限制是 10MB，超限会在本地直接拒绝，避免白传一次。
    pub fn send_photo(&mut self, data: &[u8], filename: &str, caption: Option<&str>) -> Result<(), SendError> {
        if data.is_empty() {
            return Err(SendError {
                status: None,
                description: "图片数据为空".into(),
                retry_after: None,
            });
        }
        if data.len() > MAX_PHOTO_BYTES {
            return Err(SendError {
                status: None,
                description: format!(
                    "图片 {} 字节超过 sendPhoto 上限 {} 字节",
                    data.len(),
                    MAX_PHOTO_BYTES
                ),
                retry_after: None,
            });
        }

        let caption = caption.map(|c| truncate_keeping_last_line(c, MAX_CAPTION_CHARS));
        self.throttle();
        self.with_rate_limit_retry(|c| c.post_send_photo(data, filename, caption.as_deref()))
    }

    /// 429 时按服务端给的 `retry_after` 等待重试，其余错误直接返回。
    fn with_rate_limit_retry<F>(&mut self, mut post: F) -> Result<(), SendError>
    where
        F: FnMut(&Self) -> Result<(), SendError>,
    {
        let mut attempt = 0u32;
        loop {
            match post(self) {
                Ok(()) => {
                    self.last_send = Some(Instant::now());
                    return Ok(());
                }
                Err(err) => {
                    if let (Some(429), Some(secs)) = (err.status, err.retry_after) {
                        if attempt < MAX_RATE_LIMIT_RETRIES {
                            attempt += 1;
                            eprintln!(
                                "[telegram] 触发限流，等待 {}s 后重试（第 {}/{} 次）",
                                secs, attempt, MAX_RATE_LIMIT_RETRIES
                            );
                            std::thread::sleep(Duration::from_secs(secs));
                            continue;
                        }
                    }
                    return Err(err);
                }
            }
        }
    }

    /// 仅测试用：把限流间隔设为 0，避免测试等 1 秒。
    #[cfg(test)]
    pub fn set_min_interval_for_test(&mut self, d: Duration) {
        self.min_interval = d;
    }

    /// 保证同一 chat 的发送间隔不小于 `MIN_INTERVAL`。
    fn throttle(&mut self) {
        if let Some(last) = self.last_send {
            let elapsed = last.elapsed();
            if elapsed < self.min_interval {
                std::thread::sleep(self.min_interval - elapsed);
            }
        }
    }

    fn post_send_message(&self, text: &str) -> Result<(), SendError> {
        let url = format!("{}/sendMessage", self.base);

        let mut body = json!({
            "chat_id": self.chat_id,
            "text": text,
            // 不设 parse_mode：内容里的 < * _ 会被当成标记而解析失败
            "link_preview_options": { "is_disabled": true },
        });
        if let Some(thread) = self.thread_id {
            body["message_thread_id"] = json!(thread);
        }
        if self.silent {
            body["disable_notification"] = json!(true);
        }

        let resp = self
            .agent
            .post(&url)
            .send_json(&body)
            .map_err(|e| SendError {
                // ureq 的错误文本不含 URL（实测 DNS/连接/状态码三类都不含 token）
                status: None,
                description: format!("请求失败: {e}"),
                retry_after: None,
            })?;

        self.interpret_response(resp)
    }

    fn post_send_photo(
        &self,
        data: &[u8],
        filename: &str,
        caption: Option<&str>,
    ) -> Result<(), SendError> {
        use ureq::unversioned::multipart::{Form, Part};

        let url = format!("{}/sendPhoto", self.base);

        // Form/Part 借用外部数据，所以字段都先算成局部变量，生命周期要盖住 send()
        let chat_id = self.chat_id.as_str();
        let thread = self.thread_id.map(|t| t.to_string());
        let silent = if self.silent { "true" } else { "false" };

        let mut form = Form::new().text("chat_id", chat_id);
        if let Some(t) = thread.as_deref() {
            form = form.text("message_thread_id", t);
        }
        if self.silent {
            form = form.text("disable_notification", silent);
        }
        if let Some(c) = caption.filter(|c| !c.is_empty()) {
            form = form.text("caption", c);
        }

        let part = Part::bytes(data)
            .file_name(filename)
            .mime_str(mime_for_filename(filename))
            .unwrap_or_else(|_| Part::bytes(data).file_name(filename));
        form = form.part("photo", part);

        let resp = self.agent.post(&url).send(form).map_err(|e| SendError {
            status: None,
            description: format!("上传失败: {e}"),
            retry_after: None,
        })?;

        self.interpret_response(resp)
    }

    /// 统一解析 Bot API 响应：`ok:true` 即成功，否则提取 description 与 retry_after。
    fn interpret_response(&self, resp: ureq::http::Response<ureq::Body>) -> Result<(), SendError> {
        let status = resp.status().as_u16();
        let parsed: Value = resp.into_body().read_json().unwrap_or(Value::Null);

        let ok = parsed.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
        if ok && (200..300).contains(&status) {
            return Ok(());
        }

        let description = parsed
            .get("description")
            .and_then(|v| v.as_str())
            .unwrap_or("Telegram 未返回 description")
            .to_string();
        let retry_after = parsed
            .get("parameters")
            .and_then(|p| p.get("retry_after"))
            .and_then(|v| v.as_u64());

        Err(SendError {
            status: Some(status),
            description,
            retry_after,
        })
    }
}

impl super::MessageSender for TelegramClient {
    fn send_text(&mut self, text: &str) -> Result<(), SendError> {
        TelegramClient::send_text(self, text)
    }

    fn send_photo(
        &mut self,
        data: &[u8],
        filename: &str,
        caption: Option<&str>,
    ) -> Result<(), SendError> {
        TelegramClient::send_photo(self, data, filename, caption)
    }
}

/// 构造客户端；配置缺失时返回 `Ok(None)`（不转发），配置有误时返回错误。
pub fn client_from_config(cfg: &TelegramConfig) -> Result<TelegramClient> {
    TelegramClient::new(cfg).context("Telegram 配置无效")
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── 封面图格式识别 ───────────────────────────────────────────────────

    #[test]
    fn image_ext_detects_common_formats() {
        assert_eq!(image_ext_from_magic(&[0xFF, 0xD8, 0xFF, 0xE0, 0, 0]), Some("jpg"));
        assert_eq!(
            image_ext_from_magic(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0]),
            Some("png")
        );
        assert_eq!(image_ext_from_magic(b"GIF89a...."), Some("gif"));
        assert_eq!(
            image_ext_from_magic(b"RIFF\0\0\0\0WEBPVP8 "),
            Some("webp")
        );
    }

    #[test]
    fn image_ext_rejects_non_image_and_svg() {
        // SVG / HTML / 空数据都不是 sendPhoto 能接受的位图
        assert_eq!(image_ext_from_magic(b"<svg xmlns=...>"), None);
        assert_eq!(image_ext_from_magic(b"<html>"), None);
        assert_eq!(image_ext_from_magic(&[]), None);
    }

    #[test]
    fn fetch_image_rejects_non_http_scheme() {
        assert!(fetch_image("weixin://x").is_err());
        assert!(fetch_image("file:///etc/passwd").is_err());
        assert!(fetch_image("").is_err());
    }

    // ── 截断 ─────────────────────────────────────────────────────────────

    #[test]
    fn short_text_is_unchanged() {
        assert_eq!(truncate_chars("hello", 4096), "hello");
    }

    #[test]
    fn text_at_limit_is_unchanged() {
        let s = "a".repeat(MAX_TEXT_CHARS);
        assert_eq!(truncate_chars(&s, MAX_TEXT_CHARS), s);
    }

    #[test]
    fn long_text_is_truncated_to_limit() {
        let s = "a".repeat(MAX_TEXT_CHARS + 100);
        let out = truncate_chars(&s, MAX_TEXT_CHARS);
        assert_eq!(out.chars().count(), MAX_TEXT_CHARS);
        assert!(out.ends_with('…'));
    }

    #[test]
    fn truncation_does_not_split_utf8() {
        // 中文每字 3 字节；按字节切会产生无效 UTF-8，按字符切不会
        let s = "中".repeat(5000);
        let out = truncate_chars(&s, MAX_TEXT_CHARS);
        assert_eq!(out.chars().count(), MAX_TEXT_CHARS);
        assert!(out.chars().all(|c| c == '中' || c == '…'));
        // 关键：结果是合法 UTF-8 且能正常取字符
        assert!(std::str::from_utf8(out.as_bytes()).is_ok());
    }

    #[test]
    fn truncation_handles_emoji() {
        let s = "😀".repeat(5000);
        let out = truncate_chars(&s, MAX_TEXT_CHARS);
        assert_eq!(out.chars().count(), MAX_TEXT_CHARS);
    }

    #[test]
    fn truncate_to_one_char_keeps_only_ellipsis() {
        let out = truncate_chars("abcdef", 1);
        assert_eq!(out, "…");
    }

    // ── URL 构造（不含 token 泄露）────────────────────────────────────────

    #[test]
    fn client_builds_url_with_token_in_path() {
        let cfg = TelegramConfig {
            bot_token: "123:SECRET".into(),
            chat_id: "-100".into(),
            chat_whitelist: vec![],
            api_base: Some("https://example.test/".into()),
            message_thread_id: None,
            disable_notification: false,
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
        };
        let c = TelegramClient::new(&cfg).unwrap();
        // 基地址去掉了尾部斜杠，token 在路径里
        assert_eq!(c.base, "https://example.test/bot123:SECRET");
    }

    #[test]
    fn client_rejects_invalid_config() {
        let cfg = TelegramConfig {
            bot_token: "".into(),
            chat_id: "-100".into(),
            chat_whitelist: vec![],
            api_base: None,
            message_thread_id: None,
            disable_notification: false,
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
        };
        assert!(TelegramClient::new(&cfg).is_err());
    }

    #[test]
    fn thread_id_zero_means_unset() {
        let cfg = TelegramConfig {
            bot_token: "1:a".into(),
            chat_id: "2".into(),
            chat_whitelist: vec![],
            api_base: None,
            message_thread_id: Some(0),
            disable_notification: false,
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
        };
        let c = TelegramClient::new(&cfg).unwrap();
        assert_eq!(c.thread_id, None);
    }

    // ── HTTP mock：真实发一次请求，校验 URL / body / 错误处理 ─────────────

    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;

    /// 起一个只处理一次请求的 mock server，返回 (api_base, 收到的请求文本)。
    fn mock_server(status_line: &'static str, body: &'static str) -> (String, mpsc::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx, rx) = mpsc::channel();

        std::thread::spawn(move || {
            if let Ok((mut sock, _)) = listener.accept() {
                let req = read_full_request(&mut sock);
                let _ = tx.send(req);
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            }
        });

        (format!("http://127.0.0.1:{port}"), rx)
    }

    /// 读完一个完整的 HTTP 请求（头 + 按 Content-Length 的 body）。
    ///
    /// 不能只 `read` 一次：请求头和 body 可能分在不同 TCP 段里到达，
    /// 单次读取会让断言随调度时机偶发失败。
    fn read_full_request(sock: &mut std::net::TcpStream) -> String {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            match sock.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(end) = find_headers_end(&buf) {
                        let headers = String::from_utf8_lossy(&buf[..end]).to_lowercase();
                        let want: usize = headers
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse().ok())
                            .unwrap_or(0);
                        if buf.len() >= end + want {
                            break;
                        }
                    }
                }
                Err(_) => break,
            }
        }
        String::from_utf8_lossy(&buf).to_string()
    }

    fn find_headers_end(buf: &[u8]) -> Option<usize> {
        buf.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i + 4)
    }

    fn test_client(api_base: &str) -> TelegramClient {
        let cfg = TelegramConfig {
            bot_token: "123:SECRET".into(),
            chat_id: "-100".into(),
            chat_whitelist: vec![],
            api_base: Some(api_base.to_string()),
            message_thread_id: None,
            disable_notification: false,
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
        };
        let mut c = TelegramClient::new(&cfg).unwrap();
        c.min_interval = Duration::ZERO; // 测试里不等 1s
        c
    }

    #[test]
    fn send_text_posts_to_correct_path_with_chat_and_text() {
        let (base, rx) = mock_server("200 OK", r#"{"ok":true,"result":{}}"#);
        let mut c = test_client(&base);
        c.send_text("你好").unwrap();

        let req = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(req.starts_with("POST /bot123:SECRET/sendMessage"), "got: {req}");
        assert!(req.contains("application/json"));
        assert!(req.contains("-100"), "应带 chat_id; got: {req}");
        assert!(req.contains("你好"), "应带消息正文");
        // 不设 parse_mode：内容里的标记字符才不会被解析
        assert!(!req.contains("parse_mode"));
    }

    #[test]
    fn send_text_reports_telegram_description_on_ok_false() {
        let (base, _rx) = mock_server(
            "400 Bad Request",
            r#"{"ok":false,"error_code":400,"description":"Bad Request: chat not found"}"#,
        );
        let mut c = test_client(&base);
        let err = c.send_text("x").unwrap_err();

        assert_eq!(err.status, Some(400));
        assert!(err.description.contains("chat not found"));
        // 错误文本里不能出现 token
        assert!(!err.to_string().contains("SECRET"));
    }

    #[test]
    fn send_text_retries_after_rate_limit_then_succeeds() {
        // 第一次 429 + retry_after=0（测试里不真等），第二次 200
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        std::thread::spawn(move || {
            for body in [
                r#"{"ok":false,"error_code":429,"description":"Too Many Requests: retry after 0","parameters":{"retry_after":0}}"#,
                r#"{"ok":true,"result":{}}"#,
            ] {
                let Ok((mut sock, _)) = listener.accept() else { return };
                let _ = read_full_request(&mut sock);
                let status = if body.contains("429") { "429 Too Many Requests" } else { "200 OK" };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            }
        });

        let mut c = test_client(&format!("http://127.0.0.1:{port}"));
        assert!(c.send_text("x").is_ok(), "429 后应按 retry_after 重试并成功");
    }

    #[test]
    fn send_text_surfaces_connection_failure_without_token() {
        // 端口 1 基本必然拒绝连接
        let mut c = test_client("http://127.0.0.1:1");
        let err = c.send_text("x").unwrap_err();
        assert!(err.status.is_none(), "网络层失败不应有 HTTP 状态码");
        assert!(!err.to_string().contains("SECRET"), "错误信息不能泄露 token");
    }

    #[test]
    fn send_text_truncates_long_body_before_sending() {
        let (base, rx) = mock_server("200 OK", r#"{"ok":true,"result":{}}"#);
        let mut c = test_client(&base);
        let long = "中".repeat(MAX_TEXT_CHARS + 500);
        c.send_text(&long).unwrap();

        let req = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        // 请求体里的正文已被裁到上限（JSON 转义后中文仍是原文）
        let sent_chars = req.matches('中').count();
        assert!(
            sent_chars <= MAX_TEXT_CHARS,
            "应截断到 {MAX_TEXT_CHARS} 字符以内，实际 {sent_chars}"
        );
    }
}

#[cfg(test)]
mod keep_last_line_tests {
    use super::*;

    /// 核心回归：长正文被截断时，末行的标签必须保住。
    ///
    /// `format_message` 把 `#微信 #群名` 放最后一行。旧的 `truncate_chars`
    /// 从尾部切，标签会先没掉——标签正是用来检索的，丢了等于没加。
    #[test]
    fn long_body_keeps_tag_line() {
        let body = "中".repeat(MAX_CAPTION_CHARS + 500);
        let text = format!("[t] [群]:\n{body}\n#微信 #家人群");
        let out = truncate_keeping_last_line(&text, MAX_CAPTION_CHARS);

        assert!(out.ends_with("#微信 #家人群"), "标签行必须保留，实际结尾: {}", &out[out.len().saturating_sub(30)..]);
        assert!(out.chars().count() <= MAX_CAPTION_CHARS, "不能超过上限");
        assert!(out.contains('…'), "被省略的正文要有省略标记");
        assert!(out.starts_with("[t] [群]:"), "首行信息也要保留");
    }

    /// 未超长时原样返回，不动内容。
    #[test]
    fn short_text_is_unchanged() {
        let t = "[t] [c]:\nhi\n#微信 #c";
        assert_eq!(truncate_keeping_last_line(t, MAX_CAPTION_CHARS), t);
    }

    /// 没有换行的单行文本退回普通截断。
    #[test]
    fn single_line_falls_back_to_plain_truncate() {
        let t = "中".repeat(100);
        let out = truncate_keeping_last_line(&t, 10);
        assert_eq!(out.chars().count(), 10);
        assert!(out.ends_with('…'));
    }

    /// 末行本身过长时无法保标签，退回普通截断（不能超限）。
    #[test]
    fn oversized_last_line_falls_back() {
        let t = format!("a\n{}", "b".repeat(100));
        let out = truncate_keeping_last_line(&t, 10);
        assert_eq!(out.chars().count(), 10, "必须仍遵守上限");
    }

    /// 文本消息用 4096 上限，同样保标签。
    #[test]
    fn long_text_message_keeps_tag_line() {
        let body = "字".repeat(MAX_TEXT_CHARS + 100);
        let text = format!("[t] [群] 某人:\n{body}\n#微信 #群");
        let out = truncate_keeping_last_line(&text, MAX_TEXT_CHARS);
        assert!(out.ends_with("#微信 #群"));
        assert!(out.chars().count() <= MAX_TEXT_CHARS);
    }

    /// 中文/emoji 不被劈开。
    #[test]
    fn does_not_split_utf8() {
        let body = "🎉".repeat(2000);
        let text = format!("h\n{body}\n#微信");
        let out = truncate_keeping_last_line(&text, 100);
        assert!(out.chars().count() <= 100);
        assert!(out.ends_with("#微信"));
        // 能正常解析成字符说明没劈开
        assert!(out.chars().all(|c| c != '\u{FFFD}'));
    }
}
