//! Linux V2 image AES key 提取。
//!
//! 在 WeChat 主进程的私有可读写映射中滑动搜索 16 字节候选，并用 V2 模板密文反验。
//! 只缓存成功结果；key 不落盘，也不写入日志。

use anyhow::{bail, Context, Result};
use std::collections::{BTreeSet, HashMap};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::config;

use super::{
    attach_root_for_db_dir, configured_db_dir_for_wxid, derive_xor_key_from_v2_dat,
    find_v2_template_ciphertexts, normalize_wxid, verify_aes_key, xwechat_files_root,
    ImageKeyMaterial, ImageKeyProvider,
};

const CHUNK_SIZE: usize = 4 * 1024 * 1024;
const CHUNK_OVERLAP: usize = 15;
const MAX_MAPPING_SIZE: u64 = 0x320_0001;

pub struct LinuxImageKeyProvider {
    configured_db_dir: Result<PathBuf, String>,
    cache: Mutex<HashMap<String, ImageKeyMaterial>>,
}

impl LinuxImageKeyProvider {
    pub fn from_current_config() -> Self {
        let configured_db_dir = config::load_config()
            .map(|cfg| cfg.db_dir)
            .map_err(|err| err.to_string());
        Self {
            configured_db_dir,
            cache: Mutex::new(HashMap::new()),
        }
    }
}

impl ImageKeyProvider for LinuxImageKeyProvider {
    fn get_key(&self, wxid: &str) -> Result<ImageKeyMaterial> {
        let cache_key = normalize_wxid(wxid);
        if let Some(found) = self.cache.lock().unwrap().get(&cache_key).copied() {
            return Ok(found);
        }

        let configured_db_dir = self
            .configured_db_dir
            .as_ref()
            .map_err(|err| anyhow::anyhow!("读取 config.db_dir 失败: {}", err))?;
        let db_dir = configured_db_dir_for_wxid(configured_db_dir, wxid);
        let attach_dir = attach_root_for_db_dir(&db_dir);
        let key = derive_key_for_paths(&db_dir, &attach_dir, wxid)?;
        self.cache.lock().unwrap().insert(cache_key, key);
        Ok(key)
    }
}

fn derive_key_for_paths(
    db_dir: &Path,
    attach_dir: &Path,
    requested_wxid: &str,
) -> Result<ImageKeyMaterial> {
    let templates = find_v2_template_ciphertexts(attach_dir, 3, 64)?;
    if templates.is_empty() {
        bail!("在 {} 下找不到 V2 模板文件", attach_dir.display());
    }

    if let Some(key) = find_via_kvcomm(db_dir, requested_wxid, &templates)? {
        return Ok(key);
    }

    let xor_key = derive_xor_key_from_v2_dat(attach_dir, 10, 3)?
        .map(|(key, _, _)| key)
        .context("V2 .dat 样本不足，无法反推 XOR key")?;

    let pid =
        crate::scanner::find_wechat_pid().context("找不到 WeChat 进程，请确认微信正在运行")?;
    let aes_key = scan_memory_for_key(pid, &templates)?;
    Ok(ImageKeyMaterial { aes_key, xor_key })
}

fn find_via_kvcomm(
    db_dir: &Path,
    requested_wxid: &str,
    templates: &[[u8; 16]],
) -> Result<Option<ImageKeyMaterial>> {
    let codes = collect_kvcomm_codes(&kvcomm_dirs(db_dir));
    let raw_wxid = requested_wxid.trim();
    let normalized_wxid = normalize_wxid(raw_wxid);
    let mut identities = vec![raw_wxid];
    if !normalized_wxid.is_empty() && normalized_wxid != raw_wxid {
        identities.push(&normalized_wxid);
    }

    for code in codes {
        for wxid in &identities {
            let digest = format!("{:x}", md5::compute(format!("{code}{wxid}")));
            let mut aes_key = [0u8; 16];
            aes_key.copy_from_slice(&digest.as_bytes()[..16]);
            if verify_aes_key(&aes_key, templates) {
                return Ok(Some(ImageKeyMaterial {
                    aes_key,
                    xor_key: code as u8,
                }));
            }
        }
    }
    Ok(None)
}

fn kvcomm_dirs(db_dir: &Path) -> Vec<PathBuf> {
    let mut homes = Vec::new();
    if let Some(home) = dirs::home_dir() {
        homes.push(home);
    }
    if let Some(home) =
        xwechat_files_root(db_dir).and_then(|root| root.parent().map(Path::to_path_buf))
    {
        homes.push(home);
    }

    let mut dirs = BTreeSet::new();
    for home in homes {
        for root in [
            home.join(".xwechat"),
            home.join("Documents/.xwechat"),
            home.join("Documents/WeChat_Data/home/.xwechat"),
        ] {
            let Ok(entries) = std::fs::read_dir(root) else {
                continue;
            };
            for entry in entries.flatten() {
                let name = entry.file_name();
                if name.to_string_lossy().starts_with("net") {
                    let candidate = entry.path().join("kvcomm");
                    if candidate.is_dir() {
                        dirs.insert(candidate);
                    }
                }
            }
        }
    }
    dirs.into_iter().collect()
}

fn collect_kvcomm_codes(directories: &[PathBuf]) -> BTreeSet<u32> {
    let mut codes = BTreeSet::new();
    for directory in directories {
        let Ok(entries) = std::fs::read_dir(directory) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Some(rest) = name.strip_prefix("key_") else {
                continue;
            };
            let rest = rest.strip_suffix(".statistic").unwrap_or(rest);
            for token in rest.split('_') {
                if !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_digit()) {
                    if let Ok(code) = token.parse::<u32>() {
                        if code != 0 {
                            codes.insert(code);
                        }
                    }
                }
            }
        }
    }
    codes
}

fn scan_memory_for_key(pid: u32, templates: &[[u8; 16]]) -> Result<[u8; 16]> {
    let maps_path = format!("/proc/{pid}/maps");
    let maps = std::fs::read_to_string(&maps_path).with_context(|| {
        format!("读取 {maps_path} 失败；请使用有权限访问 WeChat 进程的用户运行")
    })?;
    let regions = parse_candidate_regions(&maps);
    if regions.is_empty() {
        bail!("WeChat 进程没有可扫描的私有可读写映射");
    }

    let mem_path = format!("/proc/{pid}/mem");
    let mut mem = std::fs::File::open(&mem_path)
        .with_context(|| format!("打开 {mem_path} 失败；请使用有权限访问 WeChat 进程的用户运行"))?;
    for (start, end) in regions {
        if let Some(key) = scan_region(&mut mem, start, end, templates)? {
            return Ok(key);
        }
    }

    bail!("WeChat 主进程内存中没有找到可由 V2 模板验证的 AES key")
}

fn parse_candidate_regions(maps: &str) -> Vec<(u64, u64)> {
    let mut regions = Vec::new();
    for line in maps.lines() {
        let mut fields = line.split_whitespace();
        let Some(range) = fields.next() else {
            continue;
        };
        let Some(perms) = fields.next() else {
            continue;
        };
        if perms != "rw-p" {
            continue;
        }
        let Some((start, end)) = range.split_once('-') else {
            continue;
        };
        let (Ok(start), Ok(end)) = (u64::from_str_radix(start, 16), u64::from_str_radix(end, 16))
        else {
            continue;
        };
        if start < end && end - start < MAX_MAPPING_SIZE {
            regions.push((start, end));
        }
    }
    regions
}

fn scan_region(
    mem: &mut std::fs::File,
    start: u64,
    end: u64,
    templates: &[[u8; 16]],
) -> Result<Option<[u8; 16]>> {
    let mut offset = 0u64;
    let region_len = end - start;

    while offset < region_len {
        let chunk_len = std::cmp::min(CHUNK_SIZE as u64, region_len - offset) as usize;
        let address = start + offset;
        let mut buf = vec![0u8; chunk_len];

        if mem.seek(SeekFrom::Start(address)).is_ok() {
            if let Ok(read) = mem.read(&mut buf) {
                buf.truncate(read);
                if let Some(key) = scan_candidate_buffer(&buf, templates) {
                    return Ok(Some(key));
                }
            }
        }

        if offset + chunk_len as u64 >= region_len {
            break;
        }
        let advance = chunk_len.saturating_sub(CHUNK_OVERLAP).max(1);
        offset += advance as u64;
    }

    Ok(None)
}

fn scan_candidate_buffer(buf: &[u8], templates: &[[u8; 16]]) -> Option<[u8; 16]> {
    for candidate in buf.windows(16) {
        // 当前 Linux 微信的 image AES key 是十六进制 ASCII；逐窗口检查，不要求字符串边界，
        // 因此 key 即使嵌在更长的 hex 字符串中也不会漏掉。
        if !candidate.iter().all(u8::is_ascii_hexdigit) {
            continue;
        }
        let key: [u8; 16] = candidate.try_into().ok()?;
        if verify_aes_key(&key, templates) {
            return Some(key);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{find_via_kvcomm, parse_candidate_regions, scan_candidate_buffer};
    use aes::cipher::{generic_array::GenericArray, BlockEncrypt, KeyInit};

    #[test]
    fn selects_small_private_read_write_mappings() {
        let maps = "00400000-00452000 r--p 00000000 08:01 123 /usr/bin/wechat\n\
                    00600000-00652000 rw-p 00052000 08:01 123 /usr/bin/wechat\n\
                    00700000-00752000 rw-s 00000000 00:00 0\n\
                    00000000-03200001 rw-p 00000000 00:00 0";
        assert_eq!(
            parse_candidate_regions(maps),
            vec![(0x0060_0000, 0x0065_2000)]
        );
    }

    #[test]
    fn candidate_is_accepted_only_when_template_decrypts_as_image() {
        let key = *b"0123456789abcdef";
        let cipher = aes::Aes128::new((&key).into());
        let mut block =
            GenericArray::clone_from_slice(b"\xff\xd8\xff\xe0\x00\x10JFIF\0\x01\x01\0\0\x01");
        cipher.encrypt_block(&mut block);
        let templates = [<[u8; 16]>::try_from(block.as_slice()).unwrap()];

        // 故意把 key 放在更长的 hex 序列内部，验证不依赖 ASCII run 的边界。
        let found = scan_candidate_buffer(
            b"ffffffffffffffff0123456789abcdefeeeeeeeeeeeeeeee",
            &templates,
        );
        assert_eq!(found, Some(key));
    }

    #[test]
    fn derives_key_from_local_kvcomm_filename_and_account_id() {
        use aes::cipher::{generic_array::GenericArray, BlockEncrypt, KeyInit};

        let root = std::env::temp_dir().join(format!(
            "wx-cli-linux-image-key-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let db_dir = root.join("xwechat_files/wxid_test/db_storage");
        let kvcomm = root.join(".xwechat/net/kvcomm");
        std::fs::create_dir_all(&db_dir).unwrap();
        std::fs::create_dir_all(&kvcomm).unwrap();

        let code = 123_456_789u32;
        std::fs::write(kvcomm.join(format!("key_{code}_sample.statistic")), b"").unwrap();
        let digest = format!("{:x}", md5::compute(format!("{code}wxid_test")));
        let mut expected_key = [0u8; 16];
        expected_key.copy_from_slice(&digest.as_bytes()[..16]);

        let cipher = aes::Aes128::new((&expected_key).into());
        let mut plaintext =
            GenericArray::clone_from_slice(b"\xff\xd8\xff\xe0\x00\x10JFIF\0\x01\x01\0\0\x01");
        cipher.encrypt_block(&mut plaintext);
        let templates = [<[u8; 16]>::try_from(plaintext.as_slice()).unwrap()];

        let found = find_via_kvcomm(&db_dir, "wxid_test", &templates).unwrap();
        assert_eq!(
            found,
            Some(super::ImageKeyMaterial {
                aes_key: expected_key,
                xor_key: code as u8,
            })
        );

        std::fs::remove_dir_all(root).unwrap();
    }
}
