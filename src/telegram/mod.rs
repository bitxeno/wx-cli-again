//! `wx watch` 的 Telegram Bot 转发。
//!
//! 配置写在 config.json 的 `telegram` 段；整段缺失时 watch 行为与不转发时完全一致。
//!
//! ```json
//! {
//!   "telegram": {
//!     "bot_token": "123456789:AAH...",
//!     "chat_id": "-1001234567890",
//!     "chat_whitelist": ["wxid_abc123", "家人群"]
//!   }
//! }
//! ```

pub mod client;

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};

/// Telegram 转发配置（config.json 的 `telegram` 段）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelegramConfig {
    /// Bot token，形如 `123456789:AAH...`。等同凭据，不要提交到仓库。
    pub bot_token: String,
    /// 目标会话：数字 id（群/频道通常是负数）或 `@channelusername`。
    pub chat_id: String,
    /// 转发的 chat 白名单。为空或缺省时转发全部会话。
    ///
    /// 每一项按「username 或显示名」精确匹配，大小写不敏感。
    #[serde(default)]
    pub chat_whitelist: Vec<String>,
    /// Bot API 基地址，留空用官方地址；指向自建 server 时也要带上。
    #[serde(default)]
    pub api_base: Option<String>,
    /// 论坛话题 id；None/0 表示不指定。
    #[serde(default)]
    pub message_thread_id: Option<i64>,
    /// 静默发送（对方收到但不响铃）。
    #[serde(default)]
    pub disable_notification: bool,
    /// 是否同时转发公众号更新（`biz_message_*.db` 的推送文章）。
    ///
    /// 默认 `false`：公众号推送走的是独立的 biz 分片，不在普通会话消息流里，
    /// 需要单独开启。开启后 `wx watch` 会把匹配白名单的公众号新文章推到 Telegram。
    #[serde(default)]
    pub forward_biz_articles: bool,
    /// 公众号转发白名单（**仅作用于公众号文章**，与 `chat_whitelist` 相互独立）。
    ///
    /// 每一项按公众号 `username`（`gh_*` / 认证号 wxid）或**显示名**精确匹配，
    /// 大小写不敏感，同样刻意不做模糊匹配。为空或缺省时**回退到 `chat_whitelist`**
    /// ——这样已用 `chat_whitelist` 限定公众号的老配置行为不变。
    ///
    /// 有了它就能做到「普通消息全转发、公众号只看某几个」或反过来，互不干扰。
    #[serde(default)]
    pub biz_account_whitelist: Vec<String>,
}

/// 默认 Bot API 基地址。
pub const DEFAULT_API_BASE: &str = "https://api.telegram.org";

impl TelegramConfig {
    /// 校验必填项。缺 token / chat_id 时**必须硬失败**：
    /// 静默降级成"不转发"会让用户以为在转发，实际一条都没发出去。
    pub fn validate(&self) -> Result<()> {
        if self.bot_token.trim().is_empty() {
            bail!("telegram.bot_token 为空，无法转发（请填写 BotFather 给的 token）");
        }
        if self.chat_id.trim().is_empty() {
            bail!("telegram.chat_id 为空，无法转发（请填写目标会话 id 或 @channel）");
        }
        Ok(())
    }

    /// 实际使用的 API 基地址（去掉尾部斜杠）。
    pub fn api_base(&self) -> &str {
        match self.api_base.as_deref().map(str::trim) {
            Some(base) if !base.is_empty() => base.trim_end_matches('/'),
            _ => DEFAULT_API_BASE,
        }
    }

    /// 论坛话题 id：0 与负数都视为未指定。
    pub fn thread_id(&self) -> Option<i64> {
        self.message_thread_id.filter(|id| *id > 0)
    }

    /// 该消息是否应转发。
    ///
    /// 白名单为空 → 全部转发。非空时按 `username`（稳定 id）或 `chat`（显示名）
    /// 做**精确**匹配，大小写不敏感。
    ///
    /// 刻意不做模糊匹配：白名单里写个 `"群"` 若按子串匹配，会命中所有带「群」
    /// 字的会话，把私聊静默转发出去。宁可不匹配，也不要多匹配。
    pub fn should_forward(&self, username: &str, chat: &str) -> bool {
        match_whitelist(&self.chat_whitelist, username, chat)
    }

    /// 该**公众号文章**是否应转发。
    ///
    /// 优先用 `biz_account_whitelist`（专门限定公众号，与普通会话白名单解耦）；
    /// 该表为空时回退到 `chat_whitelist`，保持老配置行为不变。匹配规则同
    /// `should_forward`：按公众号 username 或显示名精确匹配、大小写不敏感。
    pub fn should_forward_account(&self, username: &str, display: &str) -> bool {
        if effective_whitelist(&self.biz_account_whitelist).is_empty() {
            match_whitelist(&self.chat_whitelist, username, display)
        } else {
            match_whitelist(&self.biz_account_whitelist, username, display)
        }
    }
}

/// 去掉空白的白名单项。
fn effective_whitelist(list: &[String]) -> Vec<String> {
    list.iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .collect()
}

/// 按 `username` 或 `display` 做精确、大小写不敏感的匹配。
/// 空白名单 → 全部命中（转发全部）。
fn match_whitelist(list: &[String], username: &str, display: &str) -> bool {
    let whitelist = effective_whitelist(list);
    if whitelist.is_empty() {
        return true;
    }
    let username = username.trim().to_lowercase();
    let display = display.trim().to_lowercase();
    whitelist.iter().any(|want| {
        let want = want.to_lowercase();
        want == username || want == display
    })
}

/// 发消息的能力。
///
/// 抽成 trait 是为了让 `wx watch` 的转发逻辑能在不联网的情况下测试
/// （见 `cli::watch::tests` 里的 `FakeSender`）。
pub trait MessageSender {
    fn send_text(&mut self, text: &str) -> Result<(), client::SendError>;

    /// 上传一张图片。默认实现返回"不支持"，让上层降级为文本。
    fn send_photo(
        &mut self,
        _data: &[u8],
        _filename: &str,
        _caption: Option<&str>,
    ) -> Result<(), client::SendError> {
        Err(client::SendError {
            status: None,
            description: "该 sender 不支持图片".into(),
            retry_after: None,
        })
    }
}

/// 这条消息是否图片消息（用于决定走 `sendPhoto` 还是 `sendMessage`）。
///
/// 依据 `type_code`（低 32 位 local_type）：3 = 图片。缺字段时按非图片处理。
pub fn is_image_message(msg: &serde_json::Value) -> bool {
    msg.get("type_code").and_then(|v| v.as_i64()) == Some(3)
}

/// 图片消息的 `local_id`（`[图片] local_id=N` 与 `AttachmentId` 都用它）。
pub fn message_local_id(msg: &serde_json::Value) -> Option<i64> {
    msg.get("local_id").and_then(|v| v.as_i64())
}

/// 把一条 `new_messages` 消息渲染成 Telegram 文本。
///
/// 两段式布局：
///
/// ```text
/// [2026-11-30 12:30] [家人群]:
/// 你好
/// #微信 #家人群
/// ```
///
/// 首行是时间与来源（群聊用群名，私聊用对方昵称），第二行起是消息正文，
/// 末行是标签：固定 `#微信`，再加一个话题标签——群聊取群名、私聊取对方昵称，
/// 方便在 Telegram 里按来源检索。
///
/// 空字段会整段省略，不留悬空的分隔符或空标签。
pub fn format_message(msg: &serde_json::Value) -> String {
    let time = msg.get("time").and_then(|v| v.as_str()).unwrap_or("");
    let chat = msg.get("chat").and_then(|v| v.as_str()).unwrap_or("");
    let sender = msg.get("sender").and_then(|v| v.as_str()).unwrap_or("");
    let content = msg.get("content").and_then(|v| v.as_str()).unwrap_or("");
    let is_group = msg
        .get("is_group")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    // ── 首行：[时间] [来源]: ─────────────────────────────────────────────
    // 群聊在来源后补发送者，否则看不出群里是谁说的。
    let mut head = String::new();
    if !time.is_empty() {
        head.push('[');
        head.push_str(time);
        head.push_str("] ");
    }
    head.push('[');
    head.push_str(chat);
    head.push(']');
    if is_group && !sender.is_empty() {
        head.push(' ');
        head.push_str(sender);
    }
    head.push(':');

    // ── 标签行：#微信 + 来源话题 ─────────────────────────────────────────
    // 标签名去掉空白并合并连续空格：Telegram 的 hashtag 遇到空格就断了，
    // "家人 群" 会变成两个标签，其中一个只剩半截名字。
    let mut tags = String::from("#微信");
    let topic = tag_name(chat);
    if !topic.is_empty() {
        tags.push_str(" #");
        tags.push_str(&topic);
    }

    if content.is_empty() {
        format!("{head}\n{tags}")
    } else {
        format!("{head}\n{content}\n{tags}")
    }
}

/// 把显示名转成可用的 Telegram hashtag 主体。
///
/// 去掉空白并合并连续空白；若结果为空则返回空串（调用方据此省略该标签）。
fn tag_name(display: &str) -> String {
    display.split_whitespace().collect::<Vec<_>>().join("_")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cfg(whitelist: &[&str]) -> TelegramConfig {
        TelegramConfig {
            bot_token: "123:abc".into(),
            chat_id: "-100".into(),
            chat_whitelist: whitelist.iter().map(|s| s.to_string()).collect(),
            api_base: None,
            message_thread_id: None,
            disable_notification: false,
            forward_biz_articles: false,
            biz_account_whitelist: vec![],
        }
    }

    // ── 校验 ─────────────────────────────────────────────────────────────

    #[test]
    fn validate_rejects_empty_token() {
        let mut c = cfg(&[]);
        c.bot_token = "   ".into();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("bot_token"), "got: {err}");
    }

    #[test]
    fn validate_rejects_empty_chat_id() {
        let mut c = cfg(&[]);
        c.chat_id = String::new();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("chat_id"), "got: {err}");
    }

    #[test]
    fn validate_accepts_complete_config() {
        assert!(cfg(&[]).validate().is_ok());
    }

    // ── 反序列化 ─────────────────────────────────────────────────────────

    #[test]
    fn deserialize_full_config() {
        let raw = json!({
            "bot_token": "123:abc",
            "chat_id": "-100",
            "chat_whitelist": ["wxid_a", "家人群"],
            "api_base": "https://example.test/",
            "message_thread_id": 42,
            "disable_notification": true
        });
        let c: TelegramConfig = serde_json::from_value(raw).unwrap();
        assert_eq!(c.chat_whitelist, vec!["wxid_a", "家人群"]);
        assert_eq!(c.api_base(), "https://example.test");
        assert_eq!(c.thread_id(), Some(42));
        assert!(c.disable_notification);
    }

    #[test]
    fn deserialize_minimal_config_uses_defaults() {
        let raw = json!({"bot_token": "1:a", "chat_id": "2"});
        let c: TelegramConfig = serde_json::from_value(raw).unwrap();
        assert!(c.chat_whitelist.is_empty());
        assert_eq!(c.api_base(), DEFAULT_API_BASE);
        assert_eq!(c.thread_id(), None);
        assert!(!c.disable_notification);
        assert!(!c.forward_biz_articles, "公众号转发默认关闭");
    }

    #[test]
    fn forward_biz_articles_defaults_off_and_can_enable() {
        // 缺省关闭：不加 forward_biz_articles 时行为与原来完全一致
        let off: TelegramConfig =
            serde_json::from_value(json!({"bot_token":"1:a","chat_id":"2"})).unwrap();
        assert!(!off.forward_biz_articles);
        // 显式开启
        let on: TelegramConfig = serde_json::from_value(
            json!({"bot_token":"1:a","chat_id":"2","forward_biz_articles":true}),
        )
        .unwrap();
        assert!(on.forward_biz_articles);
    }

    #[test]
    fn biz_account_whitelist_deserializes_and_defaults_empty() {
        let none: TelegramConfig =
            serde_json::from_value(json!({"bot_token":"1:a","chat_id":"2"})).unwrap();
        assert!(none.biz_account_whitelist.is_empty());
        let some: TelegramConfig = serde_json::from_value(json!({
            "bot_token":"1:a","chat_id":"2",
            "biz_account_whitelist":["gh_news","Datawhale"]
        }))
        .unwrap();
        assert_eq!(some.biz_account_whitelist, vec!["gh_news", "Datawhale"]);
    }

    #[test]
    fn should_forward_account_prefers_biz_whitelist() {
        let mut c = cfg(&["家人群"]); // 普通白名单只放行某个群
        c.biz_account_whitelist = vec!["gh_news".into()];
        // 公众号按 biz_account_whitelist 判定，与 chat_whitelist 无关
        assert!(c.should_forward_account("gh_news", "新闻号"));
        assert!(!c.should_forward_account("gh_other", "别的号"));
        // 普通消息仍走 chat_whitelist
        assert!(c.should_forward("1@chatroom", "家人群"));
        assert!(!c.should_forward("gh_news", "新闻号"));
    }

    #[test]
    fn should_forward_account_falls_back_to_chat_whitelist_when_biz_empty() {
        let c = cfg(&["gh_demo"]);
        assert!(c.biz_account_whitelist.is_empty());
        assert!(c.should_forward_account("gh_demo", "示例公众号"));
        assert!(!c.should_forward_account("gh_other", "别的号"));
    }

    #[test]
    fn should_forward_account_empty_everything_forwards_all() {
        let c = cfg(&[]);
        assert!(c.should_forward_account("gh_any", "任意号"));
    }

    #[test]
    fn should_forward_account_is_exact_and_case_insensitive() {
        let mut c = cfg(&[]);
        c.biz_account_whitelist = vec!["DataWhale".into()];
        assert!(c.should_forward_account("gh_datawhale", "Datawhale"));
        // 不做子串匹配：写 "Whale" 不能命中 "Datawhale"
        let mut c2 = cfg(&[]);
        c2.biz_account_whitelist = vec!["Whale".into()];
        assert!(!c2.should_forward_account("gh_datawhale", "Datawhale"));
    }

    #[test]
    fn missing_token_fails_deserialize() {
        let raw = json!({"chat_id": "2"});
        assert!(serde_json::from_value::<TelegramConfig>(raw).is_err());
    }

    // ── 白名单 ───────────────────────────────────────────────────────────

    #[test]
    fn empty_whitelist_forwards_everything() {
        let c = cfg(&[]);
        assert!(c.should_forward("wxid_a", "张三"));
        assert!(c.should_forward("any@chatroom", "任何群"));
    }

    #[test]
    fn whitelist_matches_username_exactly() {
        let c = cfg(&["wxid_abc123"]);
        assert!(c.should_forward("wxid_abc123", "张三"));
        assert!(!c.should_forward("wxid_other", "张三"));
    }

    #[test]
    fn whitelist_matches_display_name_exactly() {
        let c = cfg(&["家人群"]);
        assert!(c.should_forward("123@chatroom", "家人群"));
        assert!(!c.should_forward("456@chatroom", "同事群"));
    }

    #[test]
    fn whitelist_is_case_insensitive() {
        let c = cfg(&["WXID_ABC"]);
        assert!(c.should_forward("wxid_abc", "x"));
        let c2 = cfg(&["wxid_abc"]);
        assert!(c2.should_forward("WXID_ABC", "x"));
    }

    #[test]
    fn whitelist_does_not_substring_match() {
        // 关键安全属性：写 "群" 不能命中 "家人群"，否则会静默转发无关会话
        let c = cfg(&["群"]);
        assert!(!c.should_forward("1@chatroom", "家人群"));
        // 反向同理：写长名不能命中短名
        let c2 = cfg(&["家人群"]);
        assert!(!c2.should_forward("1@chatroom", "群"));
    }

    #[test]
    fn blank_whitelist_entries_are_ignored() {
        // 全是空白 → 等价于未配置 → 全转发
        let c = cfg(&["", "   "]);
        assert!(c.should_forward("wxid_a", "张三"));
    }

    #[test]
    fn whitelist_entries_are_trimmed() {
        let c = cfg(&["  wxid_abc  "]);
        assert!(c.should_forward("wxid_abc", "张三"));
    }

    // ── 格式化 ───────────────────────────────────────────────────────────

    #[test]
    fn format_group_message_uses_group_as_tag() {
        let msg = json!({
            "time": "2026-11-30 12:30",
            "chat": "家人群",
            "sender": "张三",
            "content": "你好",
            "is_group": true
        });
        assert_eq!(
            format_message(&msg),
            "[2026-11-30 12:30] [家人群] 张三:\n你好\n#微信 #家人群"
        );
    }

    #[test]
    fn format_private_message_uses_contact_as_tag() {
        // 私聊 sender 为空串（见 query.rs sender_username）
        let msg = json!({
            "time": "2026-11-30 12:31",
            "chat": "张三",
            "sender": "",
            "content": "好的",
            "is_group": false
        });
        assert_eq!(
            format_message(&msg),
            "[2026-11-30 12:31] [张三]:\n好的\n#微信 #张三"
        );
    }

    /// 群聊必须在首行带发送者，否则看不出群里是谁说的。
    #[test]
    fn format_group_keeps_sender_on_head_line() {
        let msg = json!({
            "time": "t", "chat": "家人群", "sender": "李四",
            "content": "x", "is_group": true
        });
        let out = format_message(&msg);
        assert!(out.starts_with("[t] [家人群] 李四:"), "实际: {out}");
    }

    /// 私聊即便带了 sender 也不显示（对方就是 chat 本身，重复）。
    #[test]
    fn format_private_ignores_sender() {
        let msg = json!({
            "time": "t", "chat": "张三", "sender": "张三",
            "content": "x", "is_group": false
        });
        let out = format_message(&msg);
        assert!(out.starts_with("[t] [张三]:"), "实际: {out}");
        assert!(!out.contains("[张三] 张三"), "私聊不应重复显示对方名字");
    }

    /// 缺 `is_group` 字段时按私聊处理（更保守：不额外塞 sender）。
    #[test]
    fn format_treats_missing_is_group_as_private() {
        let msg = json!({"time": "t", "chat": "c", "sender": "s", "content": "x"});
        assert_eq!(format_message(&msg), "[t] [c]:\nx\n#微信 #c");
    }

    #[test]
    fn format_tolerates_missing_fields() {
        assert_eq!(format_message(&json!({})), "[]:\n#微信");
        assert_eq!(format_message(&json!({"chat": "X"})), "[X]:\n#微信 #X");
    }

    /// 没有正文时不留空行，也不留悬空分隔符。
    #[test]
    fn format_keeps_empty_content_without_blank_line() {
        let msg = json!({"time": "t", "chat": "c", "content": ""});
        assert_eq!(format_message(&msg), "[t] [c]:\n#微信 #c");
    }

    /// 群名里的空格要合并，否则 Telegram 会把一个群名切成两个 hashtag。
    #[test]
    fn format_tag_joins_whitespace_in_chat_name() {
        let msg = json!({"time": "t", "chat": "家人 群  聊", "content": "x"});
        let out = format_message(&msg);
        assert!(out.ends_with("#微信 #家人_群_聊"), "实际: {out}");
    }

    /// 首行始终以冒号结尾，即使没有正文。
    #[test]
    fn format_head_always_ends_with_colon() {
        for content in ["", "x"] {
            let msg = json!({"time": "t", "chat": "c", "content": content});
            let first = format_message(&msg).lines().next().unwrap().to_string();
            assert!(first.ends_with(':'), "首行应以冒号结尾: {first}");
        }
    }

    #[test]
    fn format_does_not_escape_markup() {
        // 转发用纯文本发送，内容里的 * _ < > 应原样保留，不做转义/丢弃
        let msg = json!({"time": "t", "chat": "c", "content": "*粗* _斜_ <b>x</b>"});
        assert!(format_message(&msg).contains("*粗* _斜_ <b>x</b>"));
    }
}
