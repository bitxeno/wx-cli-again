//! 聊天附件提取链路（图片 / 视频 / 语音 / 文件本体的本地解码）
//!
//! 整条链：
//!   message_N.db (Msg_<md5>) → message_resource.db (ChatName2Id + MessageResourceInfo)
//!     → packed_info protobuf md5 提取 → xwechat_files/<wxid>/msg/attach/.../Img/<md5>[_t|_h].dat
//!     → magic 分发 (legacy XOR / V1 fixed-AES / V2 AES+XOR) → 写出实际图片
//!
//! 模块切分：
//! - `attachment_id`：跨 IPC / CLI 的不透明 ID（base64url(json)）
//! - `resolver`：从 `attachment_id` 反查 message_resource.db，定位本地 .dat
//! - `decoder`：根据文件 magic 分发到具体解码器（V1 / V2 等）
//! - `image_key`：V2 image AES key 提取（macOS / Windows / Linux）
//!
// 附件链路目前按平台提供 V2 key 提取实现；部分公开 API 仍保留给后续附件类型复用。
#![allow(dead_code)]

pub mod attachment_id;
pub mod decoder;
pub mod resolver;
pub mod image_key;

pub use attachment_id::{AttachmentId, AttachmentKind};
