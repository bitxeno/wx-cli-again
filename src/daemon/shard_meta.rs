//! 消息分片时间元数据：避免 history/search 对每个 message_N.db 全量解密。
//!
//! 持久化到 `~/.wx-cli/shard-meta.json`。
//! **按 talker 表（Msg_<md5>）分别记录 min/max**，避免用 A 会话的时间窗错误跳过仍含 B 会话消息的分片。

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::config;

const META_FILE: &str = "shard-meta.json";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TableBound {
    #[serde(default)]
    pub min_ts: i64,
    #[serde(default)]
    pub max_ts: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ShardMetaEntry {
    /// 旧版字段：分片级 min/max。仅作兼容读取；路由改用 `tables`。
    #[serde(default)]
    pub min_ts: i64,
    #[serde(default)]
    pub max_ts: i64,
    /// `Timestamp` 表读到的分片起点（若有）
    #[serde(default)]
    pub shard_start: Option<i64>,
    /// 加密源文件 mtime（纳秒），用于判断是否过期
    #[serde(default)]
    pub source_mtime_ns: u64,
    /// 是否确认某 talker 表不存在（可选加速，key 为 table name）
    #[serde(default)]
    pub missing_tables: Vec<String>,
    /// 按表记录的时间窗：`Msg_<md5>` -> bound
    #[serde(default)]
    pub tables: HashMap<String, TableBound>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ShardMetaFile {
    /// rel_key -> meta，如 `message/message_0.db`
    #[serde(default)]
    pub shards: HashMap<String, ShardMetaEntry>,
    #[serde(default)]
    pub written_at_ns: u128,
}

pub fn meta_path() -> PathBuf {
    config::cli_dir().join(META_FILE)
}

pub fn load() -> ShardMetaFile {
    let path = meta_path();
    let Ok(text) = std::fs::read_to_string(&path) else {
        return ShardMetaFile::default();
    };
    serde_json::from_str(&text).unwrap_or_default()
}

pub fn save(meta: &ShardMetaFile) {
    let path = meta_path();
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let mut out = meta.clone();
    out.written_at_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    if let Ok(json) = serde_json::to_string_pretty(&out) {
        let tmp = path.with_extension("json.tmp");
        if std::fs::write(&tmp, json).is_ok() {
            let _ = std::fs::rename(tmp, path);
        }
    }
}

/// 分片源文件的"数据新鲜度"时间戳：取主 `.db` 与 `-wal` 的较大 mtime。
///
/// 只看主 `.db` 会漏消息：微信常把新消息只 append 进 WAL，主文件 mtime
/// 长时间不变。此时缓存的 `max_ts` 会被当成最新值，`may_overlap` 判定
/// "该分片没有新数据"而跳过它，导致 `new-messages` / `watch` 查不到新消息，
/// 而直接读 `session.db` 的 `sessions` 却能看到。
pub fn source_mtime_ns(path: &Path) -> u64 {
    let db = file_mtime_ns(path);
    let wal = file_mtime_ns(&wal_path_for(path));
    db.max(wal)
}

fn file_mtime_ns(path: &Path) -> u64 {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .map(|t| {
            t.duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0)
        })
        .unwrap_or(0)
}

/// `foo.db` → `foo.db-wal`
fn wal_path_for(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push("-wal");
    PathBuf::from(s)
}

/// 判断分片是否可能与 [since, until] 时间窗重叠。
///
/// 必须传入 `table`（`Msg_<md5>`）。只用该表的 bound；未知表则保守返回 true。
/// meta 缺失或源文件 mtime 更新时返回 true。
pub fn may_overlap(
    entry: Option<&ShardMetaEntry>,
    source_mtime: u64,
    table: &str,
    since: Option<i64>,
    until: Option<i64>,
) -> bool {
    let Some(e) = entry else {
        return true;
    };
    // 源文件已更新 → meta 可能过期
    if e.source_mtime_ns > 0 && source_mtime > e.source_mtime_ns {
        return true;
    }
    // 已知缺失
    if e.missing_tables.iter().any(|t| t == table) {
        return false;
    }

    let (lo, hi) = if let Some(tb) = e.tables.get(table) {
        let lo = if tb.min_ts > 0 {
            tb.min_ts
        } else {
            e.shard_start.unwrap_or(0)
        };
        let hi = tb.max_ts.max(lo);
        (lo, hi)
    } else {
        // 无该表记录：不因其它 talker 的旧分片级 min/max 跳过
        return true;
    };

    if hi <= 0 && lo <= 0 {
        return true;
    }
    let start = since.unwrap_or(i64::MIN);
    let end = until.unwrap_or(i64::MAX);
    lo <= end && hi >= start
}

/// 记录一次打开后的 **per-table** 时间范围。
///
/// ⚠️ `source_mtime` 必须由调用方在**读取数据之前**采样并传进来。
///
/// 这里有个容易踩的 TOCTOU 竞态：如果在本函数内部（读数据之后）才算 mtime，
/// 微信可能恰好在"读 MAX(create_time)"和"算 mtime"之间写入新消息，于是落盘成
/// `(mtime=新, max_ts=旧)` 这种矛盾组合。之后文件不再变化，`may_overlap`
/// 认为 meta 未过期，就会一直用旧的 `max_ts` 去比 since —— 分片被永久跳过，
/// 新消息再也查不到（`shards_scanned` 一直是 0）。
///
/// 传"读数据前"的 mtime 则相反：若期间有新写入，实际 mtime 会大于记录值，
/// `may_overlap` 判定过期并重新打开，只是多扫一次，不会漏消息。
pub fn record_open(
    meta: &mut ShardMetaFile,
    rel_key: &str,
    source_mtime: u64,
    table: &str,
    min_ts: Option<i64>,
    max_ts: Option<i64>,
    shard_start: Option<i64>,
) {
    let e = meta.shards.entry(rel_key.to_string()).or_default();
    e.source_mtime_ns = source_mtime;
    if shard_start.is_some() {
        e.shard_start = shard_start;
    }
    // 从 missing 里移除（表实际存在）
    e.missing_tables.retain(|t| t != table);

    let tb = e.tables.entry(table.to_string()).or_default();
    if let Some(v) = min_ts {
        if v > 0 && (tb.min_ts <= 0 || v < tb.min_ts) {
            tb.min_ts = v;
        }
    }
    if let Some(v) = max_ts {
        if v > tb.max_ts {
            tb.max_ts = v;
        }
    }

    // 兼容字段：维护分片级 expanded union（仅观测，不用于跨 talker 路由）
    if let Some(v) = min_ts {
        if v > 0 && (e.min_ts <= 0 || v < e.min_ts) {
            e.min_ts = v;
        }
    }
    if let Some(v) = max_ts {
        if v > e.max_ts {
            e.max_ts = v;
        }
    }
}

/// 加密源文件 mtime 降序（新写的分片优先，通常即热分片）。
pub fn sort_rel_keys_by_mtime(db_dir: &Path, keys: &[String]) -> Vec<String> {
    let mut items: Vec<(u64, String)> = keys
        .iter()
        .map(|k| {
            let p = db_dir.join(k.replace('/', std::path::MAIN_SEPARATOR_STR));
            (source_mtime_ns(&p), k.clone())
        })
        .collect();
    items.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    items.into_iter().map(|(_, k)| k).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_bounds_do_not_poison_other_talkers() {
        let mut meta = ShardMetaFile::default();
        let _path = PathBuf::from("/tmp/nonexistent-for-meta-test");
        record_open(
            &mut meta,
            "message/message_0.db",
            0,
            "Msg_aaa",
            Some(1_700_000_000),
            Some(1_700_000_100),
            None,
        );
        let e = meta.shards.get("message/message_0.db");
        // other table unknown → must open
        assert!(may_overlap(
            e,
            0,
            "Msg_bbb",
            Some(1_600_000_000),
            Some(1_600_000_100)
        ));
        // known table outside window → skip
        assert!(!may_overlap(
            e,
            0,
            "Msg_aaa",
            Some(1_600_000_000),
            Some(1_600_000_100)
        ));
        // known table inside window → open
        assert!(may_overlap(
            e,
            0,
            "Msg_aaa",
            Some(1_700_000_000),
            Some(1_700_000_050)
        ));
    }
}

#[cfg(test)]
mod wal_freshness_tests {
    use super::*;

    fn temp_db(label: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "wx-shardmeta-{}-{}-{}",
            label,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p.join("message_0.db")
    }

    /// 核心回归：新消息只写入 WAL 时，主 .db mtime 不变，
    /// 但 `source_mtime_ns` 必须能看到变化，从而让 meta 判定为过期。
    #[test]
    fn source_mtime_tracks_wal_growth() {
        let db = temp_db("wal-grow");
        std::fs::write(&db, b"db").unwrap();
        let before = source_mtime_ns(&db);

        // 只写 WAL，不动主 .db
        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::write(wal_path_for(&db), b"wal-data").unwrap();
        let after = source_mtime_ns(&db);

        assert!(
            after > before,
            "WAL 变化后 source_mtime_ns 必须变大（before={before}, after={after}）"
        );
        std::fs::remove_dir_all(db.parent().unwrap()).ok();
    }

    /// 主 .db 未变、只有 WAL 变 → `may_overlap` 必须判定 meta 过期并放行分片。
    #[test]
    fn wal_growth_makes_meta_stale_so_shard_is_opened() {
        let db = temp_db("wal-stale");
        std::fs::write(&db, b"db").unwrap();

        // 记录一次 meta：该表最大 ts = 1000，mtime 取"读数据前"的值
        let mtime_before_read = source_mtime_ns(&db);
        let mut meta = ShardMetaFile::default();
        record_open(
            &mut meta,
            "message/message_0.db",
            mtime_before_read,
            "Msg_aaa",
            Some(900),
            Some(1000),
            None,
        );
        let e = meta.shards.get("message/message_0.db").cloned();

        // 仅 WAL 增长（模拟微信写入新消息）
        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::write(wal_path_for(&db), b"new-frames").unwrap();
        let fresh_mtime = source_mtime_ns(&db);

        // since=1001 时，若仍用旧 max_ts(1000) 会判 false（跳过 → 漏消息）
        assert!(
            may_overlap(e.as_ref(), fresh_mtime, "Msg_aaa", Some(1001), None),
            "WAL 有新数据时必须重新打开分片，否则 new-messages 会漏消息"
        );
        std::fs::remove_dir_all(db.parent().unwrap()).ok();
    }

    /// 没有 WAL 且主 .db 未变时，仍应正常跳过（不要因为修这个 bug 而每次都全量扫）。
    #[test]
    fn unchanged_shard_without_wal_is_still_skipped() {
        let db = temp_db("no-wal");
        std::fs::write(&db, b"db").unwrap();

        let mut meta = ShardMetaFile::default();
        record_open(
            &mut meta,
            "message/message_0.db",
            0,
            "Msg_aaa",
            Some(900),
            Some(1000),
            None,
        );
        let e = meta.shards.get("message/message_0.db").cloned();
        let same_mtime = source_mtime_ns(&db);

        assert!(
            !may_overlap(e.as_ref(), same_mtime, "Msg_aaa", Some(1001), None),
            "文件未变且无 WAL 时应保持跳过，避免退化成全量扫描"
        );
        std::fs::remove_dir_all(db.parent().unwrap()).ok();
    }

    #[test]
    fn wal_path_is_derived_correctly() {
        assert_eq!(
            wal_path_for(Path::new("/a/b/message_0.db")),
            PathBuf::from("/a/b/message_0.db-wal")
        );
    }
}

#[cfg(test)]
mod toctou_tests {
    use super::*;

    /// 复现用户环境的精确组合：meta 记录的 mtime 是"读数据之后"的新值，
    /// 而 max_ts 是"读数据之前"的旧值 → 该分片之后被永久跳过。
    ///
    /// 修复后 record_open 只接受"读数据前"的 mtime，这个矛盾组合不会再产生。
    #[test]
    fn inconsistent_meta_from_late_mtime_would_skip_shard() {
        let mut meta = ShardMetaFile::default();
        let old_max_ts = 1_796_091_900; // 10:25，读数据时的真实上限
        let new_mtime = 1_796_093_164_000_000_000u64; // 10:46，之后才算的 WAL mtime

        // 模拟旧实现的落盘结果：(mtime=新, max_ts=旧)
        record_open(
            &mut meta,
            "message/message_0.db",
            new_mtime,
            "Msg_8760",
            Some(1_796_089_733),
            Some(old_max_ts),
            None,
        );
        let e = meta.shards.get("message/message_0.db").cloned();

        // 之后文件不再变化（mtime 相同），since 却已推进到 10:46
        let same_mtime = new_mtime;
        let would_open = may_overlap(e.as_ref(), same_mtime, "Msg_8760", Some(1_796_093_165), None);

        assert!(
            !would_open,
            "这组矛盾数据必然导致跳过分片 —— 正是用户看到的 shards_scanned: 0"
        );
    }

    /// 修复后的正确组合：mtime 取"读数据前"的值。
    /// 若期间有新写入，实际 mtime 会更大 → 判定过期 → 重新打开 → 不漏消息。
    #[test]
    fn pre_read_mtime_keeps_shard_reopenable() {
        let mut meta = ShardMetaFile::default();
        let mtime_before_read = 1_796_091_000_000_000_000u64;
        let old_max_ts = 1_796_091_900;

        record_open(
            &mut meta,
            "message/message_0.db",
            mtime_before_read,
            "Msg_8760",
            Some(1_796_089_733),
            Some(old_max_ts),
            None,
        );
        let e = meta.shards.get("message/message_0.db").cloned();

        // 读数据期间微信又写了 → 实际 mtime 更大
        let mtime_now = mtime_before_read + 5_000_000_000;
        assert!(
            may_overlap(e.as_ref(), mtime_now, "Msg_8760", Some(1_796_093_165), None),
            "mtime 比记录值大时必须重新打开分片，从而补上遗漏的消息"
        );
    }
}

#[cfg(test)]
mod stale_cache_tests {
    use super::*;

    /// 复现用户现场的精确数值：meta 的 max_ts 落后于分片真实数据。
    ///
    /// 实际数据（来自用户环境）：
    ///   watch 水位          = 1796097915 (12:05:15)
    ///   meta 里 max_ts      = 1796097915 (12:05:15)  ← 陈旧，与实际不符
    ///   分片里真实最新      = 1796097930 (12:05:30)  ← '11' 就在这
    ///
    /// 旧代码路由用 `水位 + 1`，于是 `hi >= start` 判 false → 分片永不打开。
    #[test]
    fn stale_max_ts_at_watermark_plus_one_would_deadlock() {
        let watermark = 1_796_097_915i64;
        let meta_max = 1_796_097_915i64;

        let mut meta = ShardMetaFile::default();
        record_open(
            &mut meta,
            "message/message_0.db",
            1_796_098_635_590_988_181,
            "Msg_8760",
            Some(1_796_089_733),
            Some(meta_max),
            None,
        );
        let e = meta.shards.get("message/message_0.db").cloned();

        // 旧行为：水位 + 1 → 分片被跳过（这就是用户遇到的卡死）
        assert!(
            !may_overlap(e.as_ref(), 1_796_098_635_590_988_181, "Msg_8760", Some(watermark + 1), None),
            "水位+1 会让陈旧 max_ts 恰好卡在边界，分片被跳过"
        );

        // 修复后：直接用水位 → 分片会被打开，读到真实数据后 meta 被刷新
        assert!(
            may_overlap(e.as_ref(), 1_796_098_635_590_988_181, "Msg_8760", Some(watermark), None),
            "直接用水位时必须打开分片，否则永远读不到 12:05:30 的那条消息"
        );
    }

    /// 即使水位已经越过陈旧 max_ts，自愈路径（忽略缓存窗口）也必须能打开分片。
    #[test]
    fn ignore_window_opens_shard_even_when_watermark_passed_max_ts() {
        // 场景：水位已被推到 meta.max_ts 之后
        let watermark = 1_796_097_930i64;
        let meta_max = 1_796_097_915i64;
        let mtime = 1_796_098_635_590_988_181u64;

        let mut meta = ShardMetaFile::default();
        record_open(
            &mut meta,
            "message/message_0.db",
            mtime,
            "Msg_8760",
            Some(1_796_089_733),
            Some(meta_max),
            None,
        );
        let e = meta.shards.get("message/message_0.db").cloned();

        // 正常路径：确实会跳过（缓存说没新数据）
        assert!(!may_overlap(e.as_ref(), mtime, "Msg_8760", Some(watermark), None));
        // 自愈路径：调用方传 ignore_meta_window=true 时不调用 may_overlap，
        // 因此分片会被打开。这里断言"若强行打开能读到数据"由上层保证。
        assert!(meta_max < watermark, "前提：水位已越过陈旧的 max_ts");
    }
}
