#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
gy_autodl — fnOS 自动追剧/电影下载工作流
链路: Jackett(:9117) 搜索 → 光鸭网盘(:8998) 云下载 → 下载到 NAS(/vol3/1000/媒体库2) → 字幕
用法:
  search <关键词>              搜索资源(展示,不下载)
  add <标题> [--allow1080]     一次性下载(剧集单集或电影), 无4K时退出码2并列出候选
  addshow <剧名> --last SxxEyy 登记追剧
  rmshow <剧名> / shows        管理/列出追剧
  run [--dry] [--search-only]  cron 主循环: 云任务推进→NAS下载→字幕→搜新集
  poll                         只推进已有任务, 不搜新集
  status                       总览
  sub <视频文件>               手动补字幕
配置: config.json / shows.json / state.json (与本文件同目录)
"""
import argparse, copy, html as html_mod, io, json, os, re, shutil, socket, subprocess, sys, tempfile, threading, time, zipfile
import hashlib, gzip, struct, base64, http.cookiejar
from contextlib import contextmanager
try:
    import fcntl
except ImportError:
    fcntl = None
import urllib.request, urllib.parse, urllib.error
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

BASE = os.path.dirname(os.path.abspath(__file__))
# fpk 安装时: 代码在 ${TRIM_APPDEST}/server, 用户数据在 ${TRIM_PKGVAR}
# 脚本模式时: 配置与状态就在脚本同目录
_VAR = os.environ.get("TRIM_PKGVAR", "")
DATA = _VAR if (_VAR and os.path.isdir(_VAR)) else BASE
GY = os.environ.get("GY_URL", "http://127.0.0.1:8998").rstrip("/")
JT = os.environ.get("JACKETT_URL", "http://127.0.0.1:9117").rstrip("/")
LOG = os.path.join(DATA, "logs", "run.log")
EV = os.path.join(DATA, "logs", "events.log")
MB = 1024 * 1024
MAX_LOG_BYTES = 5 * MB
MAX_PROCESSED_HASHES = 500

DEFAULT_CFG = {
    "jackett_url": "http://127.0.0.1:9117",
    "jackett_apikey": "",
    "jackett_config": "",
    "indexers": ["thepiratebay", "knaben", "therarbg", "limetorrents", "torrentgalaxyclone", "uindex"],
    "native_sources": ["bt4g"],   # 不走 Jackett 的原生源: bt4g(RSS接口)
    "media_root": "/vol3/1000/媒体库2",
    "cloud_root": "自动下载",
    "min_video_mb": 300,
    "max_submit_per_run": 3,
    # ---- 下载节奏(针对已上线/批量补集) ----
    "batch_size": 2,           # 每次最多连续追下几集
    "batch_interval_hours": 6, # 攒批间隔: 这批下完后隔多久再下下一批
    "backfill_enabled": True,  # 是否允许连续补集(关闭=每次只追最新已上线的一集)
    "auto_download_new": True, # 未上线资源: 抓到符合条件即自动下载
    # ---- 追剧搜索周期 ----
    "search_interval_hours": 24,  # 多少小时搜一次新集(0=每次 cron 都搜)
    "search_at_hour": 13,         # 每天几点开始(仅 search_interval_hours=24 且整数天时生效)
    # ---- 资源筛选偏好 ----
    "wanted_quality": "2160p",       # 首选清晰度: 2160p / 1080p / any
    "quality_fallback": [],          # 首选没有时的降级顺序, 如 ["1080p"]; 空=不降级, 询问用户
    "prefer_format": ["mkv"],        # 首选容器格式(高到低), 空=不限
    "allow_format": [],              # 允许的格式白名单, 空=不限制; 如 ["mkv","mp4"]
    "size_min_gb": 0,                # 单片/单集大小下限(GB), 0=不限
    "size_max_gb": 0,                # 单片/单集大小上限(GB), 0=不限
    "prefer_codec": [],              # 编码偏好, 如 ["hevc","av1","h264"]; 空=不限
    "prefer_source": [],             # 片源偏好, 如 ["remux","bluray","web"]; 空=用默认权重
    "hdr_prefer": True,              # 是否优先 HDR/DV 版本
    # ---- 语种偏好 ----
    "wanted_lang": "en_prefer",      # en_prefer=只用英语版(外语版仅兜底) / en_only=排除含外语标签 / any=不限
    "search_timeout": 45,
    "cloud_stale_hours": 72,
    "subtitle_langs": ["zh"],
    # ---- 字幕下载与筛选偏好 ----
    "sub_prefer_lang": "bilingual",   # bilingual=简中英语双语优先 / chs=简体中文优先 / cht=繁体中文优先
    "sub_prefer_format": "ass",       # ass=优先 .ass(保留特效/样式) / srt=优先 .srt
    "sub_sources": ["embedded", "shooter", "zimuku", "subhd"], # 字幕源优先顺序与启用
    "zmk_enabled": True,              # 是否启用字幕库 (https://zmk.pw)
    "zmk_url": "https://zmk.pw",      # 字幕库网址 (默认 https://zmk.pw)
    "zmk_cookie": "",                 # 字幕库 Cookie (可选，填入 security_session_verify=... 可免盾)
    "subhd_email": "",
    "subhd_password": "",
}

_IO_LOCK = threading.RLock()

def rotate_log_if_needed(path, max_bytes=MAX_LOG_BYTES):
    """轻量级日志轮转: 超过阈值时保留一份 .1 历史备份，防止长期运行撑满系统分区"""
    try:
        if os.path.exists(path) and os.path.getsize(path) >= max_bytes:
            bak = path + ".1"
            os.replace(path, bak)
    except Exception:
        pass

def log(msg):
    line = f"[{datetime.now().strftime('%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    try:
        with _IO_LOCK:
            os.makedirs(os.path.dirname(LOG), exist_ok=True)
            rotate_log_if_needed(LOG)
            with open(LOG, "a", encoding="utf-8") as f:
                f.write(line + "\n")
    except Exception:
        pass

# ---------------------------------------------------------------- 错误防刷屏与节流
_LAST_ERRORS = {}

def log_throttled(key: str, msg: str, interval: int = 600):
    """
    对高频重复出现的错误进行节流记录：
    - 第一次出现立即输出详细日志；
    - 若相同错误持续，默认每 10 分钟最多汇总输出一次，彻底避免每 30 秒刷屏数千行；
    - 当状态恢复正常或错误变更时即时清除并输出。
    """
    now = time.time()
    with _IO_LOCK:
        info = _LAST_ERRORS.get(key)
        if not info or info.get("last_msg") != msg:
            _LAST_ERRORS[key] = {"last_msg": msg, "first_time": now, "last_log": now, "count": 1}
            should_log = msg
        else:
            info["count"] += 1
            if now - info["last_log"] >= interval:
                elapsed_min = round((now - info["first_time"]) / 60, 1)
                should_log = f"{msg} (已持续出现 {info['count']} 次，约 {elapsed_min} 分钟)"
                info["last_log"] = now
            else:
                should_log = None
    if should_log:
        log(should_log)

def clear_throttled_error(key: str, recovery_msg: str = None):
    """当异常状态恢复正常时调用，清除节流并在需要时输出恢复通知"""
    with _IO_LOCK:
        info = _LAST_ERRORS.pop(key, None)
    if info and recovery_msg and info.get("count", 0) > 1:
        log(recovery_msg)

def event(msg):
    log("EVENT " + msg)
    try:
        with _IO_LOCK:
            os.makedirs(os.path.dirname(EV), exist_ok=True)
            rotate_log_if_needed(EV)
            with open(EV, "a", encoding="utf-8") as f:
                f.write(f"{datetime.now().isoformat(timespec='seconds')}\t{msg}\n")
    except Exception:
        pass

@contextmanager
def file_lock(name="state", timeout=15.0):
    """跨进程 + 跨线程排他文件锁，避免 Web 控制台与后台 cron/poll 并发读写 JSON 引发竞态或丢数据"""
    with _IO_LOCK:
        lock_dir = "/tmp" if os.path.isdir("/tmp") else DATA
        os.makedirs(lock_dir, exist_ok=True)
        lock_path = os.path.join(lock_dir, f"gy_autodl_{name}.lock")
        fp = None
        locked = False
        try:
            fp = open(lock_path, "a+", encoding="utf-8")
            if fcntl is not None:
                deadline = time.time() + timeout
                while True:
                    try:
                        fcntl.flock(fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        locked = True
                        break
                    except (BlockingIOError, IOError):
                        if time.time() >= deadline:
                            break
                        time.sleep(0.05)
            yield
        finally:
            if fp is not None:
                try:
                    if locked and fcntl is not None:
                        fcntl.flock(fp, fcntl.LOCK_UN)
                except Exception:
                    pass
                try:
                    fp.close()
                except Exception:
                    pass

def load_json(path, default):
    try:
        with _IO_LOCK:
            with open(path, encoding="utf-8") as f:
                val = json.load(f)
                return copy.deepcopy(default) if val is None else val
    except Exception:
        return copy.deepcopy(default)

def save_json(path, data, mode=None):
    """并发安全的原子写盘: 唯一临时文件名 + fsync + replace 重试，杜绝多线程共享 .tmp 冲突或截断为空"""
    with _IO_LOCK:
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        orig_mode = mode
        if orig_mode is None and os.path.exists(path):
            try:
                orig_mode = os.stat(path).st_mode & 0o777
            except Exception:
                orig_mode = None
        tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=1)
                f.flush()
                try:
                    os.fsync(f.fileno())
                except Exception:
                    pass
            if orig_mode is not None:
                try:
                    os.chmod(tmp, orig_mode)
                except Exception:
                    pass
            for attempt in range(5):
                try:
                    os.replace(tmp, path)
                    break
                except PermissionError:
                    if attempt == 4:
                        raise
                    time.sleep(0.05 * (attempt + 1))
        finally:
            if os.path.exists(tmp):
                try:
                    os.unlink(tmp)
                except Exception:
                    pass

CFG_F = os.path.join(DATA, "config.json")
CFG = dict(DEFAULT_CFG, **load_json(CFG_F, {}))

def gy_base_url():
    return (CFG.get("guangya_url") or os.environ.get("GY_URL") or GY).strip().rstrip("/")

def jt_base_url():
    return (CFG.get("jackett_url") or os.environ.get("JACKETT_URL") or JT).strip().rstrip("/")

def save_cfg(updates):
    """原子更新并落盘 config.json, 同时刷新内存 CFG 与关联会话缓存"""
    global _ZMK_OP, _ZMK_CJ
    with file_lock("cfg"):
        cur = load_json(CFG_F, {})
        cur.update(updates or {})
        save_json(CFG_F, cur)
        CFG.update(updates or {})
        if updates and any(k in updates for k in ("zmk_url", "zmk_cookie")):
            _ZMK_OP = None
            _ZMK_CJ = None
    return CFG
SHOWS_F = os.path.join(DATA, "shows.json")
STATE_F = os.path.join(DATA, "state.json")
WISH_F = os.path.join(DATA, "wishlist.json")

def extract_infohash(s):
    """从磁链或任意字符串中提取 40位 Hex 或 32位 Base32 的 BitTorrent infohash"""
    if not s: return ""
    m = re.search(r"\b([A-Fa-f0-9]{40})\b", s)
    if m: return m.group(1).upper()
    m2 = re.search(r"btih:([A-Za-z2-7]{32})\b", s, re.I)
    if m2: return m2.group(1).upper()
    if "btih:" in s.lower():
        try:
            return s.split("btih:", 1)[1].split("&")[0].split("/")[0].upper()
        except Exception: pass
    return ""

# ---------------------------------------------------------------- HTTP
class MagnetRedirectException(Exception):
    def __init__(self, url):
        self.url = url

class MagnetRedirectHandler(urllib.request.HTTPRedirectHandler):
    """当上游 301/302 重定向到 magnet: 协议时阻止抛出异常，以便捕获磁链"""
    def redirect_request(self, req, fp, code, msg, hdrs, newurl):
        if newurl and newurl.startswith("magnet:"):
            raise MagnetRedirectException(newurl)
        return super().redirect_request(req, fp, code, msg, hdrs, newurl)

def http(url, data=None, headers=None, timeout=30, method=None):
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read()
    except urllib.error.HTTPError as e:
        err_msg = ""
        try:
            err_body = e.read().decode("utf-8", errors="ignore")
            # 尝试提取 json 里的 error 或 msg
            try:
                ej = json.loads(err_body)
                err_msg = ej.get("error") or ej.get("msg") or err_body
            except Exception:
                err_msg = err_body
        except Exception:
            pass
        if err_msg:
            raise RuntimeError(f"HTTP {e.code} 接口调用失败 ({url}): {err_msg}") from None
        raise RuntimeError(f"HTTP {e.code} 接口调用失败 ({url})") from None

def http_json(url, data=None, headers=None, timeout=30, method=None):
    raw = http(url, data, headers, timeout, method)
    return json.loads(raw.decode("utf-8"))

def gy_check_login():
    """检查光鸭云盘登录状态，若未登录或未启动则直接给出友好提示"""
    base = gy_base_url()
    try:
        d = http_json(base + "/api/user", timeout=5)
    except Exception as e:
        err_s = str(e)
        if any(w in err_s for w in ("无效token", "117", "401", "未登录")):
            raise RuntimeError("光鸭云盘当前未登录或登录态已失效！请先打开 fnOS 应用中心的「光鸭网盘」，扫码登录后再试") from None
        raise RuntimeError(f"无法连接光鸭云盘 App ({base}): {e}。请确保已在 fnOS 安装并启动光鸭网盘") from None
    if d.get("is_logged_in") is False or d.get("error"):
        raise RuntimeError("光鸭云盘当前未登录或登录态已失效！请先打开 fnOS 应用中心的「光鸭网盘」，扫码登录后再试")
    return d

def gy_is_logged_in():
    """轻量检查光鸭云盘当前是否已登录，不抛异常返回 bool"""
    try:
        gy_check_login()
        return True
    except Exception:
        return False

def has_recoverable_waiting(st):
    """判断等待列表中是否存在由于登录失效或暂时异常导致提交失败的项"""
    wt = st.get("waiting", {})
    if not wt: return False
    for v in wt.values():
        if isinstance(v, str):
            if any(w in v for w in ("失败", "失效", "未登录", "重试")):
                return True
        elif isinstance(v, dict):
            for sub_v in v.values():
                if isinstance(sub_v, str) and any(w in sub_v for w in ("失败", "失效", "未登录", "重试")):
                    return True
    return False

def gy_get(path, timeout=30):  return http_json(gy_base_url() + path, timeout=timeout)
def gy_post(path, body, timeout=60):
    return http_json(gy_base_url() + path, json.dumps(body).encode(), {"Content-Type": "application/json"}, timeout)

# ---------------------------------------------------------------- 光鸭云盘
def gy_list(pid):
    d = gy_get(f"/api/files?parentId={urllib.parse.quote(str(pid))}")
    items = d.get("list") or (d.get("data") or {}).get("list") or []
    return [i for i in items if i.get("fileName")]

def is_file_entry(e):  # dirType=1/有ext或gcid → 文件; 否则目录
    return bool(e.get("dirType") == 1 or e.get("ext") or e.get("gcid"))

def gy_find(name, pid):
    """按名找目录/文件。注意: 云盘目录条目 dirType 也=1, 不能用 is_file_entry 区分"""
    for e in gy_list(pid):
        if e.get("fileName", "").strip().lower() == name.strip().lower() and not (e.get("ext") or e.get("gcid")):
            return e["fileId"]
    return None

def gy_ensure_path(names, root=""):
    pid = root or ""
    for raw_n in names:
        n = sanitize(raw_n)
        if not n: continue
        fid = gy_find(n, pid)
        if not fid:
            created = False
            err_msg = ""
            for payload in [{"name": n, "dirName": n, "parentId": pid}, {"dirName": n, "parentId": pid}, {"name": n, "parentId": pid}]:
                try:
                    res = gy_post("/api/create-folder", payload, timeout=30)
                    if isinstance(res, dict):
                        if res.get("code") in (0, None):
                            created = True
                            new_fid = (res.get("data") or {}).get("fileId") or res.get("fileId")
                            if new_fid:
                                fid = new_fid
                                break
                        else:
                            err_msg = res.get("msg") or f"错误码 {res.get('code')}"
                    else:
                        created = True
                        break
                except Exception as e:
                    err_msg = str(e)
            
            if not fid:
                time.sleep(0.5)
                fid = gy_find(n, pid)
            if not fid:
                if err_msg:
                    log(f"⚠️ 网盘创建子目录 [{n}] 失败 ({err_msg})，自动降级挂载至上级目录 (ID: {pid or '根目录'}) 继续下载")
                else:
                    log(f"⚠️ 网盘未找到新建目录 [{n}]，自动降级挂载至上级目录 (ID: {pid or '根目录'}) 继续下载")
                return pid  # 优雅降级返回已成功确认的上一级 pid
        pid = fid
    return pid

def gy_resolve(url):
    return gy_post("/api/cloud-add/resolve", {"url": url}, timeout=90)

def gy_resolve_torrent(tbytes, filename="t.torrent"):
    b = "----gyautodl" + str(int(time.time()))
    body = (f"--{b}\r\nContent-Disposition: form-data; name=\"torrent\"; filename=\"{filename}\"\r\n"
            f"Content-Type: application/x-bittorrent\r\n\r\n").encode() + tbytes + f"\r\n--{b}--\r\n".encode()
    return http_json(gy_base_url() + "/api/cloud-add/resolve", body,
                     {"Content-Type": f"multipart/form-data; boundary={b}"}, timeout=90)

def gy_add_magnet(url, parent_id, file_indexes=None, new_name=None):
    body = {"url": url, "parentId": parent_id or ""}
    if file_indexes: body["fileIndexes"] = file_indexes
    if new_name: body["newName"] = sanitize(new_name)[:80]
    r = gy_post("/api/cloud-add/magnet", body, timeout=90)
    tid = (r.get("data") or {}).get("taskId") or r.get("taskId")
    if not tid:
        raise RuntimeError(f"云任务创建失败: {json.dumps(r, ensure_ascii=False)[:300]}")
    return str(tid)

def gy_cloud_tasks(pages=5, strict=False):
    """获取云端离线任务列表。strict=True 时，若首页请求即网络/鉴权失败则返回 None，避免调用方误判任务丢失"""
    out = []
    for p in range(pages):
        try:
            d = gy_get(f"/api/cloud-add/tasks?page={p}&pageSize=100", timeout=60)
            lst = d.get("list") or (d.get("data") or {}).get("list") or []
            out += lst
            clear_throttled_error("gy_cloud_tasks", "✅ 光鸭云盘连接及云任务列表已恢复正常")
            if len(lst) < 100: break
        except Exception as e:
            err_str = str(e)
            if any(w in err_str for w in ("无效token", "code\":117", "code\": 117", "401 Error calling")):
                friendly_msg = "⚠️ 光鸭网盘登录态已失效 (无效token/code:117)！请在 fnOS 打开「光鸭网盘」应用重新扫码登录"
            elif any(w in err_str for w in ("无法连接", "Connection refused", "Failed to establish")):
                friendly_msg = "⚠️ 无法连接光鸭网盘 App (端口 8998)，请确保已在 fnOS 启动「光鸭网盘」"
            else:
                friendly_msg = f"⚠️ 获取云任务列表第 {p} 页异常: {e}"
            log_throttled("gy_cloud_tasks", friendly_msg, interval=600)
            if strict and p == 0:
                return None
            break
    return out

def gy_download_url(fid): return gy_get(f"/api/download-url?fileId={fid}", timeout=30).get("signedURL")

def gy_nas_start(fid, fname, target_dir):
    res = gy_post("/api/download-task", {"fileId": fid, "fileName": fname, "targetDir": target_dir}, timeout=60)
    tid = (res.get("data") or {}).get("taskId") or res.get("taskId")
    if not tid:
        raise RuntimeError(f"NAS下载任务创建失败: {json.dumps(res, ensure_ascii=False)[:300]}")
    return str(tid)

def gy_cloud_task_delete(task_id, delete_file=False):
    """从光鸭云任务列表中删除离线任务"""
    try:
        return gy_post("/api/cloud-add/delete", {"taskId": str(task_id), "deleteFile": bool(delete_file)}, timeout=15)
    except Exception as e:
        log(f"删除光鸭云任务 {task_id} 异常: {e}")
        return None

def gy_transfer_delete(task_id, delete_file=False):
    """从光鸭 NAS 下载传输列表中删除记录"""
    try:
        return gy_post("/api/transfers/delete", {"taskId": str(task_id), "deleteFile": bool(delete_file)}, timeout=15)
    except Exception as e:
        log(f"删除光鸭传输任务 {task_id} 异常: {e}")
        return None

def gy_transfers(strict=False):
    """获取 NAS 下载传输状态，统一标准化映射为 {str(taskId): item_dict}。strict=True 时请求异常返回 None"""
    try:
        raw = gy_get("/api/transfers", timeout=30)
        clear_throttled_error("gy_transfers", "✅ 光鸭 NAS 传输列表已恢复正常")
    except Exception as e:
        err_str = str(e)
        if any(w in err_str for w in ("无效token", "code\":117", "code\": 117", "401 Error calling")):
            friendly_msg = "⚠️ 光鸭网盘登录态已失效 (无效token)！请在 fnOS 打开「光鸭网盘」应用重新扫码登录"
        elif any(w in err_str for w in ("无法连接", "Connection refused", "Failed to establish")):
            friendly_msg = "⚠️ 无法连接光鸭网盘 App (端口 8998)"
        else:
            friendly_msg = f"⚠️ 获取传输列表失败: {e}"
        log_throttled("gy_transfers", friendly_msg, interval=600)
        return None if strict else {}
    if isinstance(raw, dict):
        if "list" in raw and isinstance(raw["list"], list):
            return {str(item.get("taskId")): item for item in raw["list"] if isinstance(item, dict) and item.get("taskId")}
        if "data" in raw:
            d = raw["data"]
            if isinstance(d, list):
                return {str(item.get("taskId")): item for item in d if isinstance(item, dict) and item.get("taskId")}
            if isinstance(d, dict) and "list" in d and isinstance(d["list"], list):
                return {str(item.get("taskId")): item for item in d["list"] if isinstance(item, dict) and item.get("taskId")}
            if isinstance(d, dict):
                return {str(k): v for k, v in d.items() if isinstance(v, dict)}
        if "tasks" in raw and isinstance(raw["tasks"], list):
            return {str(item.get("taskId")): item for item in raw["tasks"] if isinstance(item, dict) and item.get("taskId")}
        return {str(k): v for k, v in raw.items() if isinstance(v, dict)}
    elif isinstance(raw, list):
        return {str(item.get("taskId")): item for item in raw if isinstance(item, dict) and item.get("taskId")}
    return {}

# ---------------------------------------------------------------- Jackett
def find_jackett_config():
    """多路径自动发现 Jackett 的 ServerConfig.json 文件"""
    env_cfg = os.environ.get("JACKETT_CONFIG")
    if env_cfg and os.path.isfile(env_cfg):
        return env_cfg

    cfg_val = CFG.get("jackett_config", "")
    if cfg_val and os.path.isfile(cfg_val):
        return cfg_val

    # 1. 扫描各存储卷 /vol*/@appdata/jackett/data/ServerConfig.json
    import glob
    for c in sorted(glob.glob("/vol*/@appdata/jackett/data/ServerConfig.json")):
        if os.path.isfile(c):
            return c

    # 2. 扫描 /volume*/@appdata/jackett/data/ServerConfig.json
    for c in sorted(glob.glob("/volume*/@appdata/jackett/data/ServerConfig.json")):
        if os.path.isfile(c):
            return c

    # 3. 常见 Linux 路径
    for p in [
        "/var/lib/jackett/data/ServerConfig.json",
        "/var/lib/jackett/ServerConfig.json",
        os.path.expanduser("~/.config/Jackett/ServerConfig.json"),
        "/root/.config/Jackett/ServerConfig.json",
        "/home/jackett/.config/Jackett/ServerConfig.json",
    ]:
        if os.path.isfile(p):
            return p

    # 4. 从运行中进程动态查找
    try:
        out = subprocess.check_output(["ps", "-eo", "args"], text=True, stderr=subprocess.DEVNULL)
        for line in out.splitlines():
            if "jackett" in line.lower() and "--DataFolder" in line:
                parts = line.split()
                for i, arg in enumerate(parts):
                    if arg == "--DataFolder" and i + 1 < len(parts):
                        cfg = os.path.join(parts[i+1], "ServerConfig.json")
                        if os.path.isfile(cfg):
                            return cfg
    except Exception:
        pass

    return None

def jt_key():
    """获取 Jackett APIKey：配置/环境变量优先，否则从 ServerConfig.json 自动读取"""
    val = (CFG.get("jackett_apikey") or "").strip()
    if val:
        return val

    env_key = os.environ.get("JACKETT_APIKEY", "").strip()
    if env_key:
        return env_key

    cfg_file = find_jackett_config()
    if cfg_file and os.path.isfile(cfg_file):
        try:
            with open(cfg_file, encoding="utf-8") as f:
                k = json.load(f).get("APIKey")
                if k:
                    return k.strip()
        except Exception as e:
            log(f"读取 Jackett 配置文件 {cfg_file} 失败: {e}")

    raise RuntimeError(
        "未找到 Jackett APIKey。请确认 Jackett 已安装并启动，"
        "或在控制台「设置」中填写 Jackett APIKey，"
        "或设置环境变量 JACKETT_CONFIG 指向 ServerConfig.json"
    )

def jackett_search(query, category=None):
    """并行搜索索引器 → 标准化结果列表"""
    key = jt_key()
    jt_url = jt_base_url()
    timeout = max(5, min(60, int(CFG.get("search_timeout", 30) or 30)))
    def one(idx):
        url = (f"{jt_url}/api/v2.0/indexers/{idx}/results?apikey={key}"
               + (f"&Category={category}" if category else "")
               + "&Query=" + urllib.parse.quote(query))
        try:
            with urllib.request.urlopen(url, timeout=timeout) as r:
                return idx, json.load(r).get("Results") or []
        except Exception as e:
            return idx, f"{type(e).__name__}: {e}"
    out = []
    indexers = CFG.get("indexers", [])
    if indexers:
        with ThreadPoolExecutor(min(8, len(indexers))) as ex:
            futures = {ex.submit(one, idx): idx for idx in indexers}
            for fut in as_completed(futures):
                idx, res = fut.result()
                if isinstance(res, str):
                    log(f"  索引器 {idx} 失败: {res}")
                    continue
                for r in res:
                    ih = (r.get("InfoHash") or "").upper()
                    mag = r.get("MagnetUri") or ""
                    if not ih and mag:
                        ih = extract_infohash(mag)
                    out.append({
                        "idx": idx, "title": r.get("Title") or "",
                        "size": int(r.get("Size") or 0), "seeders": int(r.get("Seeders") or 0),
                        "magnet": mag, "link": r.get("Link") or "",
                        "infohash": ih,
                        "pub": r.get("PublishDate") or "",
                    })
    # 原生源(不走 Jackett): bt4g(走 CF 豁免的 RSS 接口)
    if "bt4g" in CFG.get("native_sources", []):
        try:
            out += bt4g_search(query)
        except Exception as e:
            log(f"  原生源 bt4g 失败: {type(e).__name__}: {e}")
    return out

# ---------------------------------------------------------------- 原生源
BT4G = "https://bt4gprx.com"

def bt4g_search(query):
    """bt4g 官方 RSS 接口: /search?q=X&page=rss (该路径不受 Cloudflare 挑战限制)"""
    url = f"{BT4G}/search?q={urllib.parse.quote(query)}&page=rss"
    req = urllib.request.Request(url, headers={
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"})
    with urllib.request.urlopen(req, timeout=CFG.get("search_timeout", 30)) as r:
        xml = r.read().decode("utf-8", "ignore")
    out = []
    for item in re.findall(r"<item>(.*?)</item>", xml, re.S):
        def tag(t):
            m = re.search(rf"<{t}[^>]*>(.*?)</{t}>", item, re.S)
            return html_mod.unescape(m.group(1).strip()) if m else ""
        title = tag("title")
        link = tag("link")
        ih = extract_infohash(link)
        if not title or not ih:
            continue
        desc = tag("description")
        dm = re.search(r"<br\s*/?>([0-9.]+)\s*(GB|MB|KB)", desc, re.I)
        size = 0
        if dm:
            mult = {"GB": 1024**3, "MB": 1024**2, "KB": 1024}[dm.group(2).upper()]
            size = int(float(dm.group(1)) * mult)
        # RSS 不含做种数 → 给 0, 排序时靠其他索引器补充
        out.append({"idx": "bt4g", "title": title, "size": size, "seeders": 0,
                    "magnet": link, "link": "", "infohash": ih,
                    "pub": tag("pubDate")})
    return out

def extract_torrent_infohash(raw: bytes) -> str:
    """从 .torrent 文件二进制数据解析根字典并计算 info 的 SHA1 infohash"""
    def skip_bencode(data: bytes, pos: int) -> int:
        ch = data[pos:pos+1]
        if ch == b'i':
            end = data.find(b'e', pos + 1)
            if end == -1: raise ValueError("invalid bencoded int")
            return end + 1
        elif ch.isdigit():
            colon = data.find(b':', pos)
            if colon == -1: raise ValueError("invalid bencoded str")
            slen = int(data[pos:colon])
            return colon + 1 + slen
        elif ch in (b'l', b'd'):
            curr = pos + 1
            while data[curr:curr+1] != b'e':
                curr = skip_bencode(data, curr)
            return curr + 1
        raise ValueError(f"unknown bencode tag: {ch}")

    try:
        if not raw or raw[:1] != b'd':
            return ""
        pos = 1
        while pos < len(raw) and raw[pos:pos+1] != b'e':
            colon = raw.find(b':', pos)
            if colon == -1: break
            klen = int(raw[pos:colon])
            kstart = colon + 1
            kend = kstart + klen
            key = raw[kstart:kend]
            val_start = kend
            val_end = skip_bencode(raw, val_start)
            if key == b'info':
                return hashlib.sha1(raw[val_start:val_end]).hexdigest().upper()
            pos = val_end
    except Exception:
        pass
    return ""

def extract_torrent_meta(raw: bytes):
    """从 .torrent 种子提取 infohash 与 tracker"""
    ih = extract_torrent_infohash(raw)
    trackers = []
    try:
        m_ann = re.search(rb"8:announce(\d+):", raw)
        if m_ann:
            l = int(m_ann.group(1))
            start = m_ann.end()
            ann = raw[start:start+l].decode("utf-8", "ignore")
            if ann.startswith("http://") or ann.startswith("https://") or ann.startswith("udp://"):
                trackers.append(ann)
    except Exception:
        pass
    return ih, trackers

def to_magnet(res):
    """结果 → (magnet, resolved_hint) ; 种子链接先下载字节并用光鸭或本地快速解析"""
    mag = res.get("magnet") or ""
    if mag and mag.startswith("magnet:"):
        return mag, None
    link = res.get("link") or (mag if (mag.startswith("http://") or mag.startswith("https://")) else "")
    if link:
        opener = urllib.request.build_opener(MagnetRedirectHandler)
        try:
            req = urllib.request.Request(link, headers={"User-Agent": "Mozilla/5.0"})
            with opener.open(req, timeout=40) as resp:
                raw = resp.read()
                ih, trackers = extract_torrent_meta(raw)
                d = None
                try:
                    d = gy_resolve_torrent(raw)
                except Exception as ge:
                    log(f"光鸭上传解析种子字节异常: {ge}")
                if not ih and d:
                    data_obj = d.get("data") if isinstance(d.get("data"), dict) else {}
                    ih = data_obj.get("infohash") or d.get("infohash") or data_obj.get("hash") or d.get("hash")
                if not ih:
                    ih = res.get("infohash")
                if not ih:
                    return None, None
                mag_out = f"magnet:?xt=urn:btih:{ih.upper()}"
                if res.get("title"):
                    mag_out += f"&dn={urllib.parse.quote(res['title'])}"
                for tr in trackers[:3]:
                    mag_out += f"&tr={urllib.parse.quote(tr)}"
                return mag_out, d
        except MagnetRedirectException as me:
            return me.url, None
        except urllib.error.HTTPError as e:
            loc = e.headers.get("Location") or ""
            if e.code in (301, 302, 303, 307, 308) and loc.startswith("magnet:"):
                return loc, None
            if res.get("infohash"):
                return f"magnet:?xt=urn:btih:{res['infohash'].upper()}", None
            raise
        except Exception as e:
            log(f"下载种子并转换磁链失败 ({link}): {e}")
            if res.get("infohash"):
                return f"magnet:?xt=urn:btih:{res['infohash'].upper()}", None
            raise
    return None, None

# ---------------------------------------------------------------- 解析
RE_EP = re.compile(r"\bS(\d{1,2})\s?E(\d{1,3})(?:\s?[-~]\s?E?(\d{1,3}))?\b", re.I)
RE_SEASON = re.compile(r"\bS(\d{1,2})(?![E\d])", re.I)
RE_BAD = re.compile(r"\b(cam|telesync|\bts\b|tc\b|screener|dvdscr|hdts|hdcam)\b", re.I)
RE_Q2160 = re.compile(r"2160|4k|uhd", re.I)
RE_Q1080 = re.compile(r"1080", re.I)
RE_ITA = re.compile(r"\b(ita|italian)\b|\bmultip[le]*\b", re.I)
# 语种识别: 明确标注的语种标签(资源名常见形态)
LANG_TAGS = {
    "eng": r"\b(eng|english)\b",
    "ita": r"\b(ita|italian)\b", "ger": r"\b(ger|german|deutsch)\b",
    "fre": r"\b(fre|french|vff|vfq)\b", "spa": r"\b(spa|spanish|castellano)\b",
    "rus": r"\b(rus|russian)\b", "jpn": r"\b(jpn|japanese)\b",
    "kor": r"\b(kor|korean)\b", "chi": r"\b(chi|chinese|mandarin|cantonese)\b",
    "multi": r"\b(multi|multiple|multip)\b",
}
RE_LANG = {k: re.compile(v, re.I) for k, v in LANG_TAGS.items()}

def parse_langs(t):
    """从标题解析语种标签集合; 无标签返回空集合(大多数英文资源不标语种)"""
    return {k for k, pat in RE_LANG.items() if pat.search(t)}

def lang_ok(langs):
    """语种过滤: 按配置决定是否只保留英语资源"""
    mode = (CFG.get("wanted_lang") or "en_prefer").lower()
    if mode in ("any", ""):
        return True
    others = langs - {"eng", "multi"}
    if mode == "en_only":
        # 严格: 有任何非英语语种标签就排除(未标语种视为英语资源, 放行)
        return not others
    if mode == "en_prefer":   # 默认: 只用英语版本, 非英语资源仅在无英语版时兜底
        return True
    return True

def lang_score(langs):
    """语种排序权重: 越小越优先"""
    mode = (CFG.get("wanted_lang") or "en_prefer").lower()
    if mode in ("any", ""):
        return 0
    others = langs - {"eng", "multi"}
    if not others:
        return 0        # 纯英语 / 未标语种 / 多语 → 第一梯队
    if mode == "en_only":
        return 9        # 严格模式下已被 lang_ok 挡掉
    return 1            # 含外语标签 → 降权(仅兜底)

RE_FMT = {"mkv": r"\b(mkv|matroska)\b", "mp4": r"\b(mp4|m4v)\b",
         "avi": r"\bavi\b", "ts": r"\b(m2ts|ts)\b", "iso": r"\biso\b"}
RE_CODEC = {"hevc": r"\b(h\.?265|hevc|x265)\b", "h264": r"\b(h\.?264|avc|x264)\b",
            "av1": r"\bav1\b", "xvid": r"\b(xvid|divx)\b"}

def parse_format(t):
    """从标题判断容器格式; 标题未标注时返回 None(需在 resolve 后用扩展名确认)"""
    for fmt, pat in RE_FMT.items():
        if re.search(pat, t, re.I): return fmt
    return None

def parse_codec(t):
    for c, pat in RE_CODEC.items():
        if re.search(pat, t, re.I): return c
    return None

def size_ok(gb):
    """单集/单片的体积(GB)是否在用户设定区间内"""
    if not gb: return True
    lo, hi = float(CFG.get("size_min_gb") or 0), float(CFG.get("size_max_gb") or 0)
    if lo and gb < lo: return False
    if hi and gb > hi: return False
    return True

def format_allowed(p):
    """格式白名单检查; 标题没标格式的先放行, 到 resolve 后再用扩展名确认"""
    allow = [x.lower() for x in (CFG.get("allow_format") or [])]
    if not allow: return True
    return p.get("fmt") is None or p["fmt"] in allow

def pref_score(p):
    """偏好加权: 返回越小越优先的元组"""
    fmts = [x.lower() for x in (CFG.get("prefer_format") or [])]
    fmt_rank = fmts.index(p["fmt"]) if (p.get("fmt") in fmts) else len(fmts)
    codecs = [x.lower() for x in (CFG.get("prefer_codec") or [])]
    codec_rank = codecs.index(p["codec"]) if (p.get("codec") in codecs) else len(codecs)
    srcs = [x.lower() for x in (CFG.get("prefer_source") or [])]
    if srcs:
        src = 0 if p["remux"] else (1 if p["bluray"] else (2 if p["web"] else 3))
        names = {0: "remux", 1: "bluray", 2: "web", 3: "other"}
        src_rank = srcs.index(names[src]) if names[src] in srcs else len(srcs)
        return (fmt_rank, codec_rank, src_rank)
    return (fmt_rank, codec_rank)

def parse_title(t):
    d = {"title": t, "ep": None, "ep_end": None, "season": None, "season_pack": None,
         "quality": None, "bad": bool(RE_BAD.search(t)), "ita": bool(RE_ITA.search(t)),
         "langs": parse_langs(t),
         "proper": bool(re.search(r"\b(repack|proper)\b", t, re.I)),
         "dv": bool(re.search(r"\b(dv|dovi|dolby.?vision)\b", t, re.I)),
         "hdr": bool(re.search(r"hdr", t, re.I)), "remux": bool(re.search(r"remux", t, re.I)),
         "bluray": bool(re.search(r"blu.?ray|bdrip|bdremux", t, re.I)),
         "web": bool(re.search(r"web[\s.\-]?(dl|rip)?", t, re.I)),
         "fmt": parse_format(t), "codec": parse_codec(t)}
    m = RE_EP.search(t)
    if m:
        d["season"], d["ep"] = int(m.group(1)), int(m.group(2))
        if m.group(3): d["ep_end"] = int(m.group(3))
    else:
        ms = RE_SEASON.search(t)
        if ms: d["season_pack"] = int(ms.group(1))
    if RE_Q2160.search(t): d["quality"] = "2160p"
    elif RE_Q1080.search(t): d["quality"] = "1080p"
    else: d["quality"] = "other"
    return d

def rank_key(r):
    p = r["_p"]
    src = 0 if p["remux"] else (1 if p["bluray"] else (2 if p["web"] else 3))
    dv = 0 if ((p["dv"] or p["hdr"]) and CFG.get("hdr_prefer", True)) else (1 if not (p["dv"] or p["hdr"]) else 2)
    return (lang_score(p.get("langs") or set()), not p["proper"], src) + \
           pref_score(p) + (dv, -r["seeders"], -r["size"])

def sanitize(name):
    # 过滤文件系统与光鸭云盘非法字符: \ / : * ? " < > |
    return re.sub(r'[\\/:*?"<>|]+', " ", name).strip()[:120]

def show_key(name):
    clean = sanitize(name)
    return re.sub(r"\s+", " ", clean).strip().title()

def wanted_qualities():
    """本轮可接受的清晰度集合: 首选 + 显式允许的降级档; any=不限"""
    q = CFG.get("wanted_quality") or "2160p"
    if q == "any": return ("2160p", "1080p", "other")
    out = [q] + [x for x in (CFG.get("quality_fallback") or []) if x != q]
    return tuple(out)

# ---------------------------------------------------------------- 中文名→英文名(豆瓣)
RE_CN = re.compile(r"[\u4e00-\u9fff]")
RE_SEASON_CN = re.compile(r"第\s*([一二三四五六七八九十\d]+)\s*季")
CN_NUM = {"一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9, "十": 10}

def cn_season_num(s):
    """中文/阿拉伯数字 → int (支持 1~99，如 '十一'→11, '二十三'→23); 失败 None"""
    if not s: return None
    s = s.strip()
    if s.isdigit(): return int(s)
    if s in CN_NUM: return CN_NUM[s]
    if "十" in s:
        left, right = s.split("十", 1)
        tens = 1 if left == "" else CN_NUM.get(left)
        ones = 0 if right == "" else CN_NUM.get(right)
        if tens is not None and ones is not None:
            return tens * 10 + ones
    return None

def douban_lookup(q):
    """豆瓣 subject_suggest → [{title_cn, title_en, year, is_tv, season}]"""
    try:
        raw = http("https://movie.douban.com/j/subject_suggest?q=" + urllib.parse.quote(q),
                   headers={"User-Agent": SUB_UA["User-Agent"]}, timeout=12)
        out = []
        for x in json.loads(raw.decode("utf-8")):
            t = x.get("title") or ""
            m = RE_SEASON_CN.search(t)
            out.append({"title_cn": t, "title_en": x.get("sub_title") or "",
                        "year": x.get("year") or "", "id": x.get("id") or "",
                        "season": cn_season_num(m.group(1)) if m else None,
                        "is_tv": bool(m) or bool(re.search(r"第[一二三四五六七八九十\d]+季", t))})
        return out
    except Exception:
        return []

def cn2en(title):
    """中文标题 → 英文标题(带季号转换); 无中文或查不到时原样返回。
    '黑帮领地 第二季' → 'MobLand S02'; '奥本海默' → 'Oppenheimer'"""
    if not RE_CN.search(title):
        return title, None
    cands = douban_lookup(title)
    # 先精确匹配完整标题(含季号), 再退化到去季号查询
    if not cands:
        base = RE_SEASON_CN.sub("", title).strip()
        if base != title:
            cands = douban_lookup(base)
    if not cands:
        return title, None
    m = RE_SEASON_CN.search(title)
    want_season = m.group(1) if m else None
    pick = None
    if want_season:
        sn = cn_season_num(want_season)
        for c in cands:
            if c["season"] == sn and c["title_en"]:
                pick = c; break
    if not pick:
        pick = cands[0]
    en = pick["title_en"]
    if not en:
        return title, pick
    if want_season:
        sn = cn_season_num(want_season) or 1
        return f"{en} S{sn:02d}", pick
    return en, pick

def clean_release(title):
    t = re.sub(r"\[.*?\]|\(.*?\)", " ", title)
    return sanitize(re.sub(r"\s+", " ", t).strip(" .-")[:70])

NON_VIDEO_EXTS = {
    ".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt", ".sup",
    ".nfo", ".txt", ".jpg", ".jpeg", ".png", ".gif", ".webp",
    ".rar", ".zip", ".7z", ".tar", ".gz", ".exe", ".apk", ".torrent", ".url", ".html"
}

def is_video(name):
    return name.lower().endswith((".mkv", ".mp4", ".ts", ".m2ts", ".avi", ".mov", ".wmv", ".flv", ".rmvb"))

def is_non_video_artifact(name):
    ext = os.path.splitext((name or "").strip())[1].lower()
    return ext in NON_VIDEO_EXTS

def ensure_video_ext(name, default_ext=".mkv"):
    """确保文件名带有合法视频扩展名；若末尾是 .S01E02 / .2160p / .x265 等句点分隔词，直接追加后缀而非截断！"""
    if is_video(name):
        return name
    return f"{name}{default_ext}"

def ep_from_name(name):
    if not name: return None
    m = RE_EP.search(name)
    if m: return int(m.group(1)), int(m.group(2))
    return None

def parse_season_ep(name):
    """从文件名或提示词解析 (季, 集) 元组；兼容 S01E02 / 1x02 / EP02 / 第02集"""
    if not name: return None
    se = ep_from_name(name)
    if se: return se
    m_x = re.search(r"\b(\d{1,2})x(\d{1,3})\b", name, re.I)
    if m_x: return int(m_x.group(1)), int(m_x.group(2))
    m_ep = re.search(r"(?:\bEP?\.?\s*(\d{1,3})\b|第\s*(\d{1,3})\s*[集话話])", name, re.I)
    if m_ep:
        e_val = int(m_ep.group(1) or m_ep.group(2))
        ms = RE_SEASON.search(name)
        s_val = int(ms.group(1)) if ms else 1
        return s_val, e_val
    return None

# ---------------------------------------------------------------- 字幕
SUB_UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126 Safari/537.36"}

def ffprobe_streams(path):
    try:
        r = subprocess.run(["ffprobe", "-v", "error", "-show_entries",
                            "stream=index,codec_name,codec_type:stream_tags=language,title",
                            "-of", "json", path], capture_output=True, timeout=120)
        return json.loads(r.stdout or b"{}").get("streams") or []
    except Exception:
        return []

def score_sub_candidate(text, ext=""):
    """
    统一评分字幕候选:
    依据 CFG["sub_prefer_lang"] (默认 bilingual: 简英双语 > 简体 > 繁体 > 其他中文 > 英文)
    依据 CFG["sub_prefer_format"] (默认 ass: .ass/.ssa > .srt)
    返回排序元组 (lang_rank, fmt_rank, sdh_penalty)
    值越小越优先。
    """
    t = (text or "").lower()
    ext = (ext or "").lower().lstrip(".")

    bilingual = any(x in t for x in ["中英", "双语", "chs&eng", "cht&eng", "cn&en", "bilingual", "简英", "繁英"])
    chs = any(x in t for x in ["简", "chs", "gb", "sc", "chinese", "简体"])
    cht = any(x in t for x in ["繁", "cht", "big5", "tc", "繁体"])
    en = any(x in t for x in ["en", "eng", "english", "英文"])
    zh = bilingual or chs or cht or any(x in t for x in ["zh", "chi", "zho", "中", "国语"])

    pref_lang = CFG.get("sub_prefer_lang", "bilingual")
    if pref_lang == "chs":
        if chs and not bilingual: lang_rank = 0
        elif bilingual: lang_rank = 1
        elif cht: lang_rank = 2
        elif zh: lang_rank = 3
        elif en: lang_rank = 4
        else: lang_rank = 5
    elif pref_lang == "cht":
        if cht and not bilingual: lang_rank = 0
        elif bilingual: lang_rank = 1
        elif chs: lang_rank = 2
        elif zh: lang_rank = 3
        elif en: lang_rank = 4
        else: lang_rank = 5
    else:  # bilingual (默认：优先简中英语双语)
        if bilingual and (chs or "chs" in t or "简" in t or not cht): lang_rank = 0
        elif bilingual: lang_rank = 1
        elif chs: lang_rank = 2
        elif cht: lang_rank = 3
        elif zh: lang_rank = 4
        elif en: lang_rank = 5
        else: lang_rank = 6

    pref_fmt = CFG.get("sub_prefer_format", "ass")
    is_ass = ext in ("ass", "ssa")
    if pref_fmt == "srt":
        fmt_rank = 0 if ext == "srt" else (1 if is_ass else 2)
    else:  # ass (默认：优先 .ass 格式)
        fmt_rank = 0 if is_ass else (1 if ext == "srt" else 2)

    sdh_penalty = 1 if "sdh" in t else 0
    return (lang_rank, fmt_rank, sdh_penalty)

def pick_embedded_sub(video_path):
    """选最佳内嵌字幕流: 依据设置 (默认: 简英双语 > 简体 > 繁体, 优先 ass); 返回 {index, lang, codec} 或 None"""
    streams = ffprobe_streams(video_path)
    subs = [s for s in streams if s.get("codec_type") == "subtitle"
            and s.get("codec_name") not in ("hdmv_pgs_subtitle", "dvd_subtitle", "subrip_png")]
    if not subs:
        return None
    def score(s):
        lang = ((s.get("tags") or {}).get("language") or "").lower()
        title = (((s.get("tags") or {}).get("title")) or "").lower()
        combined = f"{lang} {title}"
        codec = (s.get("codec_name") or "").lower()
        ext = "ass" if codec in ("ass", "ssa") else ("srt" if "subrip" in codec or codec == "srt" else codec)
        return score_sub_candidate(combined, ext)
    subs.sort(key=score)
    best = subs[0]
    best_rank = score(best)
    if best_rank[0] > 5:
        return None
    lang_res = "zh" if best_rank[0] <= 4 else "en"
    return {"index": best["index"], "lang": lang_res, "codec": best.get("codec_name", "")}

def extract_embedded_sub(video_path, stream_index, dst_path):
    if dst_path.lower().endswith(".ass"):
        cmd = ["ffmpeg", "-y", "-v", "error", "-i", video_path,
               "-map", f"0:{stream_index}", "-c:s", "copy", dst_path]
    else:
        cmd = ["ffmpeg", "-y", "-v", "error", "-i", video_path,
               "-map", f"0:{stream_index}", "-c:s", "subrip", dst_path]
    r = subprocess.run(cmd, capture_output=True, timeout=600)
    if r.returncode == 0 and os.path.exists(dst_path) and os.path.getsize(dst_path) > 200:
        return True
    # 回退 copy
    cmd_fallback = ["ffmpeg", "-y", "-v", "error", "-i", video_path,
                    "-map", f"0:{stream_index}", "-c", "copy", dst_path]
    r2 = subprocess.run(cmd_fallback, capture_output=True, timeout=600)
    return r2.returncode == 0 and os.path.exists(dst_path) and os.path.getsize(dst_path) > 200

def subhd_session():
    """SubHD 登录会话(config.json 里 subhd_email/subhd_password 可选配置)"""
    email, pwd = CFG.get("subhd_email"), CFG.get("subhd_password")
    if not email or not pwd: return None
    try:
        import http.cookiejar
        cj = http.cookiejar.CookieJar()
        op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
        op.open(urllib.request.Request("https://subhd.tv/set/login", headers=SUB_UA), timeout=20).read()
        r = op.open(urllib.request.Request("https://subhd.tv/api/set/login",
            json.dumps({"email": email, "pwd": pwd}).encode(),
            {**SUB_UA, "Content-Type": "application/json; charset=utf-8",
             "Referer": "https://subhd.tv/set/login", "X-Requested-With": "XMLHttpRequest",
             "Origin": "https://subhd.tv"}), timeout=20).read().decode()
        if not json.loads(r).get("success"):
            log(f"SubHD 登录被拒: {r[:120]}"); return None
        return op
    except Exception as e:
        log(f"SubHD 登录失败: {e}")
        return None

def subhd_fetch(opener, kw, limit=3):
    """SubHD 全链路: 搜索→/a/版本页→prepare→/down/中转页→/api/sub/down→直链ZIP。403随机, 整体重试。
    返回下载成功的原始字节列表(最多 limit 个, 供调用方逐个解析选优)。"""
    raws = []
    for attempt in range(3):
        try:
            html = opener.open(urllib.request.Request(
                "https://subhd.tv/search/" + urllib.parse.quote(kw), headers=SUB_UA), timeout=20).read().decode("utf-8", "ignore")
            codes = list(dict.fromkeys(re.findall(r"href=['\"]/a/([A-Za-z0-9]{4,12})['\"]", html)))
            if not codes:
                log("SubHD 搜索无结果"); return raws
            for code in codes:
                if len(raws) >= limit: return raws
                raw = subhd_download_one(opener, code)
                if raw: raws.append(raw)
        except Exception as e:
            log(f"SubHD 查询失败(第{attempt+1}次): {e}")
        time.sleep(3)
    return raws

def subhd_download_one(opener, code):
    """单个版本短码: /a/{code} 详情页 → prepare-download → 中转页 → /api/sub/down → 文件直链"""
    try:
        ahtml = opener.open(urllib.request.Request("https://subhd.tv/a/" + code, headers=SUB_UA), timeout=20).read().decode("utf-8", "ignore")
        if "subtitle-prepare-download" not in ahtml: return None  # 未登录或无下载权
        pr = json.loads(opener.open(urllib.request.Request(
            "https://subhd.tv/api/sub/prepare-download", json.dumps({"sid": code}).encode(),
            {**SUB_UA, "Content-Type": "application/json; charset=utf-8",
             "Referer": "https://subhd.tv/a/" + code, "X-Requested-With": "XMLHttpRequest",
             "Origin": "https://subhd.tv"}), timeout=30).read().decode())
        if not (pr.get("success") and pr.get("url", "").startswith("/down/")): return None
        # 中转页: 间歇403, 快速重试(prepare→down 间隔要短, 拖久临时页失效)
        page = None
        for _ in range(4):
            try:
                page = opener.open(urllib.request.Request("https://subhd.tv" + pr["url"],
                    headers={**SUB_UA, "Referer": "https://subhd.tv/a/" + code,
                             "X-Requested-With": "XMLHttpRequest"}), timeout=30).read().decode("utf-8", "ignore")
                if len(page) > 5000: break
                page = None
            except Exception: pass
            time.sleep(2)
        if not page: return None
        dn = json.loads(opener.open(urllib.request.Request(
            "https://subhd.tv/api/sub/down", json.dumps({"sid": code}).encode(),
            {**SUB_UA, "Content-Type": "application/json; charset=utf-8",
             "Referer": "https://subhd.tv" + pr["url"], "X-Requested-With": "XMLHttpRequest",
             "Origin": "https://subhd.tv"}), timeout=30).read().decode())
        if not (dn.get("success") and dn.get("url")):
            log(f"SubHD down 未通过: {json.dumps(dn, ensure_ascii=False)[:120]}")
            return None
        return opener.open(urllib.request.Request(dn["url"],
            headers={**SUB_UA, "Referer": "https://subhd.tv" + pr["url"]}), timeout=120).read()
    except Exception as e:
        log(f"SubHD 下载 {code} 失败: {e}")
        return None

def _decode_zip_filename(info):
    """修复中文压缩包内 GBK/GB18030 文件名被 Python zipfile 默认按 CP437 解码产生乱码的问题"""
    name = info.filename
    if not (info.flag_bits & 0x800):
        try:
            raw_name = name.encode("cp437")
            for enc in ("utf-8", "gb18030", "big5"):
                try:
                    return raw_name.decode(enc)
                except UnicodeDecodeError:
                    continue
        except Exception:
            pass
    return name

def extract_sub_archive(raw, target_ep=None):
    """zip/rar → (bytes, ext)；也接受裸 srt/ass。支持根据目标集数精准筛选多集包"""
    if not raw: return None, None
    if raw[:2] == b"PK" or raw[:6].startswith(b"Rar!"):
        cands = []  # (decoded_name, size, data_bytes)
        if raw[:2] == b"PK":
            try:
                with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                    for i in zf.infolist():
                        if i.is_dir() or i.file_size <= 0 or i.file_size > 30 * MB:
                            continue
                        dec_name = _decode_zip_filename(i)
                        if dec_name.lower().endswith((".srt", ".ass", ".ssa")):
                            cands.append((dec_name, i.file_size, zf.read(i)))
            except Exception as e:
                log(f"解析 ZIP 字幕包异常: {e}")
                return None, None
        else:  # RAR (含 RAR5): 使用临时目录并在清理前完成字节读取，支持多解压工具回退
            tmpdir = tempfile.mkdtemp(prefix="gy_sub_")
            try:
                rar_path = os.path.join(tmpdir, "sub.rar")
                out_dir = os.path.join(tmpdir, "out")
                os.makedirs(out_dir, exist_ok=True)
                with open(rar_path, "wb") as f:
                    f.write(raw)
                extracted = False
                for cmd in (
                    ["7z", "x", "-y", f"-o{out_dir}", rar_path],
                    ["7zz", "x", "-y", f"-o{out_dir}", rar_path],
                    ["7za", "x", "-y", f"-o{out_dir}", rar_path],
                    ["unrar", "x", "-y", rar_path, out_dir + os.sep],
                    ["unar", "-f", "-o", out_dir, rar_path],
                ):
                    if not shutil.which(cmd[0]):
                        continue
                    r = subprocess.run(cmd, capture_output=True, timeout=120)
                    if r.returncode == 0:
                        extracted = True
                        break
                if extracted or os.listdir(out_dir):
                    for root, _, files in os.walk(out_dir):
                        for fn in files:
                            if fn.lower().endswith((".srt", ".ass", ".ssa")):
                                p = os.path.join(root, fn)
                                sz = os.path.getsize(p)
                                if 0 < sz <= 30 * MB:
                                    with open(p, "rb") as sf:
                                        cands.append((fn, sz, sf.read()))
            except Exception as e:
                log(f"解析 RAR 字幕包异常: {e}")
            finally:
                shutil.rmtree(tmpdir, ignore_errors=True)
        if not cands: return None, None

        # 单集匹配支持: 如果存在 target_ep (s, e)，优先挑选文件名包含目标集数的字幕
        if target_ep and isinstance(target_ep, (tuple, list)) and len(target_ep) >= 2 and target_ep[1] is not None:
            e_num = int(target_ep[1])
            ep_patterns = [
                re.compile(rf"[._\- \[]e0?{e_num}[._\- \]]", re.I),
                re.compile(rf"\bs\d{{1,2}}e0?{e_num}\b", re.I),
                re.compile(rf"ep0?{e_num}[._\- \]]", re.I),
                re.compile(rf"第0?{e_num}[集话話]", re.I),
                re.compile(rf"[._\- ]0?{e_num}[._\- ]", re.I)
            ]
            ep_cands = [c for c in cands if any(p.search(os.path.basename(c[0])) for p in ep_patterns)]
            if ep_cands:
                cands = ep_cands

        def sub_score(c):
            ext = c[0].rsplit(".", 1)[-1].lower()
            l_rank, f_rank, sdh = score_sub_candidate(c[0], ext)
            return (l_rank, f_rank, sdh, -c[1])

        best = min(cands, key=sub_score)
        return best[2], best[0].rsplit(".", 1)[-1].lower()

    # 裸字幕文本检测 (兼容 UTF-8 / UTF-8 BOM / UTF-16LE / UTF-16BE / GB18030)
    head_bytes = raw[:4096]
    head_txt = ""
    for enc in ("utf-8-sig", "utf-16", "gb18030"):
        try:
            head_txt = head_bytes.decode(enc).lstrip()
            break
        except Exception:
            continue
    if not head_txt:
        head_txt = head_bytes.decode("utf-8", "ignore").lstrip()
    if head_txt[:30].lower().startswith("[script info"):
        return raw, "ass"
    if "-->" in head_txt[:2000]:
        return raw, "srt"
    return None, None

def ass_to_srt(data, workdir):
    tmp = os.path.join(workdir, f".{os.getpid()}.{int(time.time()*1000)}.cvt.ass")
    srt = tmp[:-4] + ".srt"
    try:
        with open(tmp, "wb") as f:
            f.write(data)
        r = subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", tmp, srt], capture_output=True, timeout=120)
        if r.returncode == 0 and os.path.exists(srt) and os.path.getsize(srt) > 200:
            with open(srt, "rb") as sf:
                return sf.read()
        return None
    finally:
        for p in (tmp, srt):
            if os.path.exists(p):
                try: os.unlink(p)
                except Exception: pass

def shooter_file_hash(path):
    """计算射手网(Shooter)复合特征哈希: 4个4KB数据块的MD5拼接"""
    try:
        size = os.path.getsize(path)
        if size < 8192:
            return None
        offsets = [4096, int(size/3*2), int(size/3), size - 8192]
        hashes = []
        with open(path, 'rb') as f:
            for offset in offsets:
                f.seek(offset)
                block = f.read(4096)
                hashes.append(hashlib.md5(block).hexdigest())
        return ';'.join(hashes)
    except Exception:
        return None

def shooter_fetch(video_path):
    """通过射手网开放 API 获取中文字幕。无需登录，根据视频特征哈希直接秒级精准匹配。"""
    try:
        fhash = shooter_file_hash(video_path)
        if not fhash: return None
        fname = os.path.basename(video_path)
        url = "https://www.shooter.cn/api/subapi.php"
        data = urllib.parse.urlencode({
            "filehash": fhash,
            "pathinfo": fname,
            "format": "json"
        }).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers={"User-Agent": "ShooterPlayer"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read()
        if not raw or raw.strip() == b"\xff" or raw.strip() == b"":
            return None
        res_list = json.loads(raw.decode("utf-8", "ignore"))
        if not isinstance(res_list, list) or not res_list:
            return None
        candidates = []
        for item in res_list:
            desc = (item.get("Desc") or "").lower()
            files = item.get("Files") or []
            for f in files:
                link = f.get("Link")
                ext = (f.get("Ext") or "srt").lower()
                if link:
                    candidates.append({"desc": desc, "ext": ext, "link": link})
        if not candidates:
            return None
        def cand_score(c):
            return score_sub_candidate(c["desc"], c["ext"])
        candidates.sort(key=cand_score)
        best = candidates[0]
        req_dl = urllib.request.Request(best["link"], headers={"User-Agent": "ShooterPlayer"})
        with urllib.request.urlopen(req_dl, timeout=25) as resp_dl:
            sub_bytes = resp_dl.read()
        if sub_bytes.startswith(b"\x1f\x8b"):
            sub_bytes = gzip.decompress(sub_bytes)
        se = parse_season_ep(os.path.basename(video_path))
        data_clean, ext_clean = extract_sub_archive(sub_bytes, target_ep=se)
        if data_clean:
            return data_clean, ext_clean
        return sub_bytes, best["ext"]
    except Exception as e:
        log(f"射手网 (Shooter) 字幕查询异常: {e}")
        return None

# ---------------------------------------------------------------- 字幕库 (https://zmk.pw)
_ZMK_OCR_PATTERNS = {
    '0': [
        ['...##...', '.######.', '########', '###..###', '###..###', '##....##', '##.#####', '##.#####', '##.#####', '##....##', '##....##', '###..###', '###..###', '.#######', '.######.', '...##...'],
        ['...##...', '.######.', '.#######', '###..###', '###..###', '##....##', '##.#####', '##.#####', '##.#####', '##....##', '##....##', '###..###', '###..###', '#######.', '.######.', '...##...'],
        ['..####..', '.######.', '#######.', '###..###', '###..###', '##....##', '##.#####', '##.#####', '##.#####', '##....##', '##....##', '###..###', '###..###', '########', '.######.', '..####..'],
    ],
    '1': [
        ['..###..', '#####..', '#####..', '#####..', '..###..', '..###..', '..###..', '..###..', '..###..', '..###..', '..###..', '..###..', '..###..', '#######', '#######', '#######'],
        ['..##...', '#####..', '#####..', '#####..', '..###..', '..###..', '..###..', '..###..', '..###..', '..###..', '..###..', '..###..', '..###..', '#######', '#######', '#######'],
    ],
    '2': [
        ['.#####..', '#######.', '########', '#....###', '......##', '......##', '.....###', '.....###', '....###.', '...###..', '..####..', '.####...', '.###....', '########', '########', '########'],
        ['.#####..', '#######.', '########', '#....###', '......##', '......##', '.....###', '.....###', '....####', '...####.', '..####..', '.####...', '####....', '########', '########', '########'],
    ],
    '3': [
        ['.#####..', '#######.', '########', '#....###', '......##', '.....###', '..######', '..#####.', '..#####.', '.....###', '......##', '......##', '#....###', '########', '#######.', '.#####..'],
        ['.#####..', '#######.', '########', '#....###', '......##', '.....###', '..######', '..#####.', '..######', '.....###', '......##', '......##', '#....###', '########', '#######.', '.######.'],
        ['.#####..', '#######.', '########', '#....###', '......##', '.....###', '..######', '..######', '..#####.', '.....###', '......##', '......##', '#....###', '########', '#######.', '.#####..'],
    ],
    '4': [
        ['....###..', '....####.', '....####.', '...#####.', '..######.', '..######.', '.###.###.', '####.###.', '.##..###.', '###..###.', '#########', '#########', '#########', '.....###.', '.....###.', '......#..'],
        ['.....##..', '....####.', '...#####.', '...#####.', '...#####.', '..######.', '..##.###.', '.###.###.', '###..###.', '###..###.', '#########', '#########', '#########', '.....###.', '.....###.', '.....##..'],
    ],
    '5': [
        ['.######.', '#######.', '.######.', '###.....', '###.....', '.#####..', '########', '########', '.#...###', '......##', '......##', '......##', '#....###', '#######.', '#######.', '.####...'],
        ['...###..', '..#####.', '.#######', '####..#.', '###.....', '###.....', '#######.', '#######.', '########', '###..###', '##....##', '##....##', '###..###', '.#######', '.######.', '..#####.'],
        ['...###..', '..#####.', '.#######', '####..##', '###.....', '###.....', '#######.', '#######.', '########', '###..###', '##....##', '##....##', '###..###', '########', '.######.', '.#####..'],
    ],
    '6': [
        ['..####..', '.######.', '.######.', '.###..#.', '###.....', '###.....', '######..', '########', '########', '###..###', '##....##', '##....##', '###..###', '########', '.######.', '..####..'],
    ],
    '7': [
        ['########', '########', '########', '.....###', '.....###', '....###.', '....###.', '....###.', '...####.', '...###..', '...###..', '..####..', '..###...', '..###...', '.###....', '..#.....'],
        ['########', '########', '########', '.....##.', '.....###', '....####', '....###.', '....###.', '...####.', '...###..', '...###..', '..###...', '..###...', '..###...', '.####...', '..##....'],
        ['########', '########', '########', '.....###', '.....##.', '....###.', '....###.', '....###.', '...###..', '...###..', '...###..', '..####..', '..###...', '..###...', '.####...', '.###....'],
    ],
    '8': [
        ['..####..', '.######.', '########', '###..###', '##....##', '###..###', '#######.', '.######.', '########', '###..###', '##....##', '##....##', '###..###', '########', '.######.', '..#####.'],
        ['..####..', '.######.', '########', '###..###', '##....##', '###..###', '.#######', '#######.', '.#######', '###..###', '##....##', '##....##', '###..###', '########', '.######.', '.#####..'],
    ],
    '9': [
        ['..####..', '.######.', '########', '###..###', '##....##', '##....##', '###..###', '########', '.#######', '..######', '.....###', '.....###', '##..###.', '.######.', '.#####..', '..###...'],
        ['..####..', '.######.', '########', '###..###', '##....##', '##....##', '###..###', '########', '.#######', '.#######', '.....###', '.....###', '.#..####', '#######.', '.#####..', '.####...'],
        ['..####..', '.######.', '#######.', '###..###', '##....##', '##....##', '###..###', '########', '########', '.#######', '.....###', '.....###', '.#..####', '#######.', '.######.', '..####..'],
    ],
}

def solve_zmk_captcha(bmp_bytes):
    """毫秒级轻量字符模板匹配 OCR，100% 识别云锁防火墙 5 位数图形验证码"""
    try:
        width, height = struct.unpack_from('<ii', bmp_bytes, 18)
        offset = struct.unpack_from('<i', bmp_bytes, 10)[0]
        row_stride = (width * 3 + 3) & ~3
        grid = []
        for y in range(height - 1, -1, -1):
            row_data = bmp_bytes[offset + y * row_stride : offset + (y + 1) * row_stride]
            row = [0 if (row_data[x*3] > 200 and row_data[x*3+1] > 200 and row_data[x*3+2] > 200) else 1 for x in range(width)]
            grid.append(row)
        digits = []
        for slot in range(5):
            slot_x = slot * 20
            min_x, max_x, min_y, max_y = 999, -1, 999, -1
            for y in range(len(grid)):
                for x in range(slot_x, min(slot_x + 20, width)):
                    if grid[y][x]:
                        if x < min_x: min_x = x
                        if x > max_x: max_x = x
                        if y < min_y: min_y = y
                        if y > max_y: max_y = y
            if min_x > max_x or min_y > max_y:
                digits.append("0")
                continue
            box = [''.join('#' if grid[y][x] else '.' for x in range(min_x, max_x + 1)) for y in range(min_y, max_y + 1)]
            best_ch = '0'
            best_diff = 99999
            for ch, tpls in _ZMK_OCR_PATTERNS.items():
                for tpl in tpls:
                    if len(tpl) != len(box): continue
                    diff = 0
                    for r_idx in range(len(tpl)):
                        t_row = tpl[r_idx]
                        b_row = box[r_idx]
                        min_w = min(len(t_row), len(b_row))
                        for c_idx in range(min_w):
                            if t_row[c_idx] != b_row[c_idx]: diff += 1
                        diff += abs(len(t_row) - len(b_row))
                    if diff < best_diff:
                        best_diff = diff
                        best_ch = ch
            digits.append(best_ch)
        return ''.join(digits)
    except Exception as e:
        log(f"Zimuku 验证码解析异常: {e}")
        return ""

_ZMK_OP = None
_ZMK_CJ = None

def zmk_session():
    """获取或初始化字幕库(zmk.pw)网络会话，支持 Cookie 持久化与云锁自动认证"""
    global _ZMK_OP, _ZMK_CJ
    if _ZMK_OP is not None:
        return _ZMK_OP, _ZMK_CJ
    _ZMK_CJ = http.cookiejar.CookieJar()
    _ZMK_OP = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(_ZMK_CJ))

    base_url = (CFG.get("zmk_url") or "https://zmk.pw").strip().rstrip("/")
    domain = urllib.parse.urlparse(base_url).hostname or "zmk.pw"

    # 1. 用户自定义 Cookie 优先
    custom_cookie = (CFG.get("zmk_cookie") or "").strip()
    if custom_cookie:
        for part in custom_cookie.split(";"):
            if "=" in part:
                k, v = part.strip().split("=", 1)
                ck = http.cookiejar.Cookie(
                    version=0, name=k, value=v, port=None, port_specified=False,
                    domain=domain, domain_specified=True, domain_initial_dot=False,
                    path="/", path_specified=True, secure=False, expires=None, discard=True,
                    comment=None, comment_url=None, rest={}, rfc2109=False
                )
                _ZMK_CJ.set_cookie(ck)
        return _ZMK_OP, _ZMK_CJ

    # 2. 本地持久化缓存的 Cookie
    cookie_file = os.path.join(DATA, "zmk_cookie.json")
    if os.path.exists(cookie_file):
        try:
            with open(cookie_file, "r", encoding="utf-8") as f:
                c_data = json.load(f)
            for k, v in c_data.items():
                ck = http.cookiejar.Cookie(
                    version=0, name=k, value=v, port=None, port_specified=False,
                    domain=domain, domain_specified=True, domain_initial_dot=False,
                    path="/", path_specified=True, secure=False, expires=None, discard=True,
                    comment=None, comment_url=None, rest={}, rfc2109=False
                )
                _ZMK_CJ.set_cookie(ck)
        except Exception:
            pass

    return _ZMK_OP, _ZMK_CJ

def zmk_save_cookies():
    cookie_file = os.path.join(DATA, "zmk_cookie.json")
    try:
        if _ZMK_CJ:
            data = {c.name: c.value for c in _ZMK_CJ}
            save_json(cookie_file, data)
    except Exception:
        pass

def zmk_request(path_or_url, referer=None, timeout=25, is_binary=False):
    """请求字幕库页面或资源，若遇到云锁(Yunsuo)验证码则自动利用模板 OCR 秒级认证并写回会话"""
    base_url = (CFG.get("zmk_url") or "https://zmk.pw").strip().rstrip("/")
    url = path_or_url if path_or_url.startswith("http") else base_url + path_or_url
    domain = urllib.parse.urlparse(base_url).hostname or "zmk.pw"
    opener, cj = zmk_session()

    headers = {
        **SUB_UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9",
        "Referer": referer or (base_url + "/")
    }

    for attempt in range(3):
        try:
            req = urllib.request.Request(url, headers=headers)
            with opener.open(req, timeout=timeout) as resp:
                data = resp.read()
                if is_binary:
                    return data
                return data.decode("utf-8", "ignore")
        except urllib.error.HTTPError as e:
            raw_body = e.read()
            body_text = raw_body.decode("utf-8", "ignore")
            if "security_verify_img" in body_text or "YunsuoAutoJump" in body_text:
                m = re.search(r'data:image/bmp;base64,([A-Za-z0-9+/=]+)', body_text)
                if m:
                    code = solve_zmk_captcha(base64.b64decode(m.group(1)))
                    if code and len(code) == 5:
                        srcurl_hex = ''.join(f'{ord(c):02x}' for c in url)
                        ck = http.cookiejar.Cookie(
                            version=0, name='srcurl', value=srcurl_hex, port=None, port_specified=False,
                            domain=domain, domain_specified=True, domain_initial_dot=False,
                            path='/', path_specified=True, secure=False, expires=None, discard=True,
                            comment=None, comment_url=None, rest={}, rfc2109=False
                        )
                        cj.set_cookie(ck)
                        vurl = f"{base_url}/?security_verify_img={''.join(f'{ord(c):02x}' for c in code)}"
                        try:
                            vreq = urllib.request.Request(vurl, headers={**headers, "Referer": url})
                            opener.open(vreq, timeout=timeout)
                        except urllib.error.HTTPError:
                            pass
                        zmk_save_cookies()
                        time.sleep(1.0)
                        continue
            if attempt == 2:
                log_throttled("zmk_req_err", f"字幕库请求异常 ({url}): {e}")
                return None
            time.sleep(1.5)
        except Exception as e:
            log_throttled("zmk_req_err", f"字幕库连接异常 ({url}): {e}")
            return None
    return None

def zmk_fetch(video_path, hint):
    """
    通过字幕库 (https://zmk.pw) 获取中文字幕：
    - 支持智能剧集单集识别与提取
    - 结合配置优先选择「简中英语双语」与「.ass」格式
    """
    if not CFG.get("zmk_enabled", True):
        return None
    try:
        base_url = (CFG.get("zmk_url") or "https://zmk.pw").strip().rstrip("/")
        fname = os.path.basename(video_path)
        se = parse_season_ep(fname) or parse_season_ep(hint)

        raw_kw = re.sub(r"[._\-]", " ", hint).strip()
        raw_kw = re.sub(r"\b(?:2160p|1080p|720p|4k|uhd|bluray|web-dl|webrip|hdr|dv|h265|hevc|x264)\b.*", "", raw_kw, flags=re.I).strip()

        queries = []
        if se:
            s_num, e_num = se
            clean_name = re.sub(r"\bS\d+E\d+\b.*", "", raw_kw, flags=re.I).strip()
            clean_name = re.sub(r"\bS\d+\b.*", "", clean_name, flags=re.I).strip()
            if clean_name:
                queries.append(f"{clean_name} S{s_num:02d}E{e_num:02d}")
                queries.append(f"{clean_name} S{s_num:02d}")
                queries.append(clean_name)
        else:
            if raw_kw:
                queries.append(raw_kw)

        detail_candidates = []
        for q in queries:
            if not q.strip(): continue
            html = zmk_request(f"/search?q={urllib.parse.quote(q.strip())}")
            if not html: continue
            items = re.findall(r'<a[^>]+href=[\'"]([^\'"]*detail[^\'"]*)[\'"][^>]*>(.*?)</a>', html, re.DOTALL)
            for link, title_html in items:
                title = re.sub(r"<[^>]+>", " ", title_html).strip()
                if not title: continue
                is_match_ep = False
                if se:
                    s_num, e_num = se
                    if f"s{s_num:02d}e{e_num:02d}" in title.lower() or f"{s_num}x{e_num:02d}" in title.lower() or f"第{e_num}集" in title:
                        is_match_ep = True
                    elif f"s{s_num:02d}" in title.lower() or "全季" in title:
                        is_match_ep = True
                else:
                    is_match_ep = True

                l_rank, f_rank, sdh = score_sub_candidate(title, "ass" if ".ass" in title.lower() else "srt")
                ep_rank = 0 if is_match_ep else 1
                detail_candidates.append({
                    "link": link,
                    "title": title,
                    "score": (ep_rank, l_rank, f_rank, sdh)
                })
            if detail_candidates:
                break
            time.sleep(1.0)

        if not detail_candidates:
            return None

        detail_candidates.sort(key=lambda x: x["score"])

        for item in detail_candidates[:3]:
            d_link = item["link"]
            if d_link.startswith("//"): d_link = "https:" + d_link
            elif d_link.startswith("/"): d_link = base_url + d_link

            d_html = zmk_request(d_link, referer=base_url + "/")
            if not d_html: continue

            dld_links = re.findall(r'href=[\'"]([^\'"]*dld[^\'"]*)[\'"]', d_html)
            if not dld_links: continue
            dld_url = dld_links[0]
            if dld_url.startswith("//"): dld_url = "https:" + dld_url
            elif dld_url.startswith("/"): dld_url = base_url + dld_url

            down_page = zmk_request(dld_url, referer=d_link)
            if not down_page: continue

            real_downs = re.findall(r'href=[\'"]([^\'"]*(?:down|download)[^\'"]*)[\'"]', down_page)
            if not real_downs: continue

            down_target = real_downs[0]
            if down_target.startswith("//"): down_target = "https:" + down_target
            elif down_target.startswith("/"): down_target = base_url + down_target

            raw_bytes = zmk_request(down_target, referer=dld_url, is_binary=True)
            if not raw_bytes or len(raw_bytes) < 100: continue

            data_clean, ext_clean = extract_sub_archive(raw_bytes, target_ep=se)
            if data_clean:
                return data_clean, ext_clean
            time.sleep(1.0)

        return None
    except Exception as e:
        log_throttled("zmk_fetch_err", f"字幕库(zmk.pw) 抓取异常: {e}")
        return None

def find_subtitle(video_path, hint):
    """字幕策略:
    1) 已有同名外部字幕跳过
    2) 依据配置 sub_sources 顺序执行对应字幕源 (默认: 内嵌 -> 射手网 -> 字幕库 -> SubHD)
    3) 兜底: 内嵌英文字幕提取 (.en.srt)
    """
    base = os.path.splitext(video_path)[0]
    if any(os.path.exists(p) for p in [f"{base}.zh.ass", f"{base}.zh.srt", f"{base}.chs.srt",
                                        f"{base}.cht.srt", f"{base}.srt", f"{base}.ass"]):
        return ["已有"]

    sources = CFG.get("sub_sources", ["embedded", "shooter", "zimuku", "subhd"])
    pick = None

    for src in sources:
        if src == "embedded":
            pick = pick_embedded_sub(video_path)
            if pick and pick["lang"] == "zh":
                pref_fmt = CFG.get("sub_prefer_format", "ass")
                target_ext = "ass" if (pref_fmt == "ass" and pick.get("codec") in ("ass", "ssa")) else ("srt" if pref_fmt == "srt" else ("ass" if pick.get("codec") in ("ass", "ssa") else "srt"))
                for ext_out in (target_ext, "srt" if target_ext != "srt" else "ass"):
                    dst = f"{base}.zh.{ext_out}"
                    if extract_embedded_sub(video_path, pick["index"], dst):
                        try: os.chmod(dst, 0o666)
                        except Exception: pass
                        return [f"内嵌提取(zh) → {os.path.basename(dst)}"]

        elif src == "shooter":
            sh_res = shooter_fetch(video_path)
            if sh_res:
                data, ext = sh_res
                dst = f"{base}.zh.{ext}"
                try:
                    with open(dst, "wb") as f: f.write(data)
                    try: os.chmod(dst, 0o666)
                    except Exception: pass
                    return [f"射手网(Shooter) → {os.path.basename(dst)}"]
                except Exception as e:
                    log(f"写入射手网字幕失败: {e}")

        elif src == "zimuku":
            zmk_res = zmk_fetch(video_path, hint)
            if zmk_res:
                data, ext = zmk_res
                dst = f"{base}.zh.{ext}"
                try:
                    with open(dst, "wb") as f: f.write(data)
                    try: os.chmod(dst, 0o666)
                    except Exception: pass
                    return [f"字幕库(zmk.pw) → {os.path.basename(dst)}"]
                except Exception as e:
                    log(f"写入字幕库字幕失败: {e}")

        elif src == "subhd":
            op = subhd_session()
            if op:
                for raw in subhd_fetch(op, hint, limit=3):
                    se = parse_season_ep(os.path.basename(video_path)) or parse_season_ep(hint)
                    data, ext = extract_sub_archive(raw, target_ep=se)
                    if data:
                        dst = f"{base}.zh.{ext}"
                        try:
                            with open(dst, "wb") as f: f.write(data)
                            try: os.chmod(dst, 0o666)
                            except Exception: pass
                            return [f"SubHD → {os.path.basename(dst)}"]
                        except Exception as e:
                            log(f"写入 SubHD 字幕失败: {e}")

    # 兜底: 内嵌英文字幕
    if pick is None:
        pick = pick_embedded_sub(video_path)
    if pick and pick["lang"] == "en":
        dst = f"{base}.en.srt"
        if extract_embedded_sub(video_path, pick["index"], dst):
            try: os.chmod(dst, 0o666)
            except Exception: pass
            return [f"内嵌提取(en兜底) → {os.path.basename(dst)}"]

    return ["未找到中文字幕"]

# ---------------------------------------------------------------- 状态
_TLS = threading.local()

def _trim_processed(lst):
    if not lst:
        return []
    seen = set()
    out_rev = []
    for x in reversed(lst):
        if not x: continue
        u = str(x).upper()
        if u not in seen:
            seen.add(u)
            out_rev.append(u)
            if len(out_rev) >= MAX_PROCESSED_HASHES:
                break
    out_rev.reverse()
    return out_rev

def state():
    st = load_json(STATE_F, {"tasks": {}, "processed": [], "waiting": {}})
    if not isinstance(st, dict):
        st = {"tasks": {}, "processed": [], "waiting": {}}
    if not isinstance(st.get("tasks"), dict): st["tasks"] = {}
    if not isinstance(st.get("processed"), list): st["processed"] = []
    if not isinstance(st.get("waiting"), dict): st["waiting"] = {}
    return st

def save_state(s, base_snapshot=None):
    """并发安全保存 state.json。支持长周期 cycle 的三路状态合并，防止覆盖并发新增/删除的任务与排队项"""
    snap = base_snapshot if base_snapshot is not None else getattr(_TLS, "base_snapshot", None)
    with file_lock("state"):
        if snap is not None and os.path.exists(STATE_F):
            disk = state()
            orig_tasks = snap.get("tasks", {})
            cur_tasks = s.get("tasks", {})
            disk_tasks = disk.get("tasks", {})
            merged_tasks = {}
            for k, v in cur_tasks.items():
                if k in orig_tasks and k not in disk_tasks:
                    continue
                merged_tasks[k] = v
            for k, v in disk_tasks.items():
                if k not in orig_tasks and k not in merged_tasks:
                    merged_tasks[k] = v
            s["tasks"] = merged_tasks

            orig_wt = snap.get("waiting", {})
            cur_wt = s.get("waiting", {})
            disk_wt = disk.get("waiting", {})
            merged_wt = {}
            for k, v in cur_wt.items():
                if k in orig_wt and k not in disk_wt and v == orig_wt.get(k):
                    continue
                merged_wt[k] = v
            for k, v in disk_wt.items():
                if k not in orig_wt and k not in merged_wt:
                    merged_wt[k] = v
            s["waiting"] = merged_wt

            orig_proc = {str(x).upper() for x in snap.get("processed", []) if x}
            disk_proc = [str(x).upper() for x in disk.get("processed", []) if x]
            disk_proc_set = set(disk_proc)
            removed_proc = orig_proc - disk_proc_set
            combined_proc = list(disk_proc) + [
                str(x).upper() for x in s.get("processed", [])
                if x and str(x).upper() not in disk_proc_set and str(x).upper() not in removed_proc
            ]
            s["processed"] = _trim_processed(combined_proc)
        else:
            s["processed"] = _trim_processed(s.get("processed", []))
        save_json(STATE_F, s)
        if snap is not None:
            snap["tasks"] = copy.deepcopy(s.get("tasks", {}))
            snap["waiting"] = copy.deepcopy(s.get("waiting", {}))
            snap["processed"] = list(s.get("processed", []))

def mutate_state(fn):
    """排他短事务更新 state.json: 读取最新磁盘状态 → 执行变更 → 原子落盘"""
    with file_lock("state"):
        st = state()
        res = fn(st)
        st["processed"] = _trim_processed(st.get("processed", []))
        save_json(STATE_F, st)
        return res

def shows():
    lst = load_json(SHOWS_F, [])
    return lst if isinstance(lst, list) else []

def save_shows(x):
    with file_lock("shows"):
        save_json(SHOWS_F, x)

def mutate_shows(fn):
    with file_lock("shows"):
        lst = shows()
        res, changed = fn(lst)
        if changed:
            save_json(SHOWS_F, lst)
        return res

def mutate_wishes(fn):
    with file_lock("wish"):
        wl = load_json(WISH_F, {})
        if not isinstance(wl, dict): wl = {}
        res, changed = fn(wl)
        if changed:
            save_json(WISH_F, wl)
        return res

def already_have_video(show, s, e, quality_prefix=None):
    """NAS 上已有该集有效完整视频文件则跳过 (排除 .aria2 未完成文件，兼容重命名后的无分辨率后缀文件及降级策略)"""
    d = os.path.join(CFG["media_root"], show)
    if not os.path.isdir(d): return False
    strict_4k = (
        quality_prefix == "2160"
        or (quality_prefix is None and CFG.get("wanted_quality") == "2160p"
            and "1080p" not in (CFG.get("quality_fallback") or []))
    )
    try:
        entries = os.listdir(d)
    except Exception:
        return False
    for f in entries:
        if f.endswith(".aria2") or not is_video(f):
            continue
        m = ep_from_name(f)
        if m != (s, e):
            continue
        full = os.path.join(d, f)
        if os.path.exists(full + ".aria2"):
            continue
        try:
            if os.path.getsize(full) < 50 * MB:
                continue
        except OSError:
            continue
        if strict_4k and re.search(r"\b(1080p|720p|480p)\b", f, re.I) and not RE_Q2160.search(f):
            continue
        return True
    return False

# ---------------------------------------------------------------- 提交
def best_for_episode(results, s, e, quality="2160p"):
    cands = []
    for r in results:
        p = parse_title(r["title"])
        if p["bad"] or p["quality"] != quality: continue
        if not format_allowed(p) or not size_ok(r["size"] / (1024 ** 3)): continue
        if not lang_ok(p.get("langs") or set()): continue
        if p["ep"] == e and p["season"] == s: cands.append(r)          # 单集
        elif p["ep"] and p["season"] == s and p["ep"] <= e <= (p["ep_end"] or p["ep"]): cands.append(r)  # 范围包
        elif p["season_pack"] == s and p["ep"] is None: cands.append(r)  # 整季包
        else: continue
        cands[-1]["_p"] = p
    return min(cands, key=rank_key, default=None)

def best_for_movie(results, quality="2160p"):
    cands = []
    for r in results:
        p = parse_title(r["title"])
        if p["bad"] or p["quality"] != quality or p["ep"] is not None: continue
        if not format_allowed(p) or not size_ok(r["size"] / (1024 ** 3)): continue
        if not lang_ok(p.get("langs") or set()): continue
        r["_p"] = p; cands.append(r)
    return min(cands, key=rank_key, default=None)

def submit(res, label, parent_path, wanted_eps=None, min_mb=None):
    """resolve → 选文件 → 建云任务。返回 (taskId, magnet, picked_files)"""
    gy_check_login()
    magnet, resolved_hint = to_magnet(res)
    if not magnet: raise RuntimeError("无法获得磁链")

    resolved = None
    if resolved_hint:
        hint_data = resolved_hint.get("data") if isinstance(resolved_hint.get("data"), dict) else None
        if hint_data and (hint_data.get("files") or hint_data.get("totalSize")):
            resolved = hint_data
        elif resolved_hint.get("files") or resolved_hint.get("totalSize"):
            resolved = resolved_hint

    if not resolved:
        resolved = gy_resolve(magnet)

    res_data = resolved.get("data") if isinstance(resolved.get("data"), dict) else {}
    files = resolved.get("files") or res_data.get("files") or []
    raw_has_files = bool(files)
    total_size = resolved.get("totalSize") or res_data.get("totalSize") or 0
    title_cloud = resolved.get("title") or res_data.get("title") or ""

    # 单文件磁力兜底: 光鸭 resolve 后 files 可能为空，但 title/totalSize 明确代表单文件 (注意句点分隔片名如 Movie.2160p 的 splitext 后缀为 .2160p)
    if not files and total_size >= (min_mb or CFG["min_video_mb"]) * MB:
        single_title = title_cloud or label
        if is_video(single_title) or (not is_non_video_artifact(single_title) and (is_video(res.get("title") or "") or parse_title(res.get("title") or "").get("quality") in ("2160p", "1080p", "720p", "other"))):
            single_title = ensure_video_ext(single_title)
            files = [{
                "fileIndex": 0,
                "fileName": single_title,
                "fileSize": total_size,
                "selected": True
            }]

    vids = [f for f in files if is_video(f.get("fileName") or "")
            and (f.get("fileSize") or 0) >= (min_mb or CFG["min_video_mb"]) * MB
            and "sample" not in (f.get("fileName") or "").lower()]

    # 若过滤为空，但有且仅有一个大文件且非字幕/压缩包/图片等非视频后缀，兜底视为无后缀视频文件
    if not vids and len(files) == 1 and (files[0].get("fileSize") or 0) >= (min_mb or CFG["min_video_mb"]) * MB:
        fn0 = files[0].get("fileName") or ""
        if not is_non_video_artifact(fn0):
            files[0]["fileName"] = ensure_video_ext(fn0)
            vids = [files[0]]

    # 格式白名单: 用真实文件扩展名做二次确认(标题可能没标格式)
    allow = [x.lower() for x in (CFG.get("allow_format") or [])]
    if allow:
        kept = [f for f in vids
                if os.path.splitext(f.get("fileName") or "")[1].lstrip(".").lower() in allow]
        if not kept:
            raise RuntimeError(f"资源内无允许格式({','.join(allow)})的视频: "
                               f"{[f.get('fileName') for f in vids][:5]}")
        vids = kept
    # 单文件体积区间: 用真实文件大小复核
    hi = float(CFG.get("size_max_gb") or 0)
    if hi:
        kept = [f for f in vids if (f.get("fileSize") or 0) <= hi * 1024 ** 3]
        if kept: vids = kept
    if wanted_eps:
        wanted_set = {tuple(x) for x in wanted_eps if isinstance(x, (list, tuple)) and len(x) >= 2}
        picked = [f for f in vids if ep_from_name(f.get("fileName") or "") in wanted_set]
        if picked: vids = picked
    if not vids:
        raise RuntimeError(f"资源中无可选视频文件(>={CFG['min_video_mb']}MB): {[f.get('fileName') for f in files][:5]}")
    # 注意: 若原始 resolve 结果中 files 为空 (单文件磁力)，光鸭 API 不接受 fileIndexes 参数 (传 [0] 会报错误码 112: 参数错误)
    idxs = [f["fileIndex"] for f in vids if "fileIndex" in f] if raw_has_files else None

    # 确定目标文件名后缀并保持完整扩展名 (彻底解决光鸭网盘和落地 NAS 无后缀名问题)
    vid_ext = ""
    if vids:
        vid_ext = os.path.splitext(vids[0].get("fileName") or "")[1].lower()
    if not vid_ext and title_cloud:
        vid_ext = os.path.splitext(title_cloud)[1].lower()
    if not vid_ext or vid_ext not in (".mkv", ".mp4", ".ts", ".avi", ".mov", ".wmv", ".flv", ".rmvb"):
        vid_ext = ".mkv"

    clean_lbl = sanitize(label)
    if idxs is None or len(vids) == 1:
        cloud_name = ensure_video_ext(clean_lbl, vid_ext)
    else:
        cloud_name = clean_lbl

    parent_id = gy_ensure_path(parent_path)
    tid = gy_add_magnet(magnet, parent_id, idxs, cloud_name)
    return tid, magnet, vids

# ---------------------------------------------------------------- 推进任务
def phase_cloud(st):
    """stage=cloud: 查云任务, 完成则启动 NAS 下载"""
    cloud_items = [t for t in st.get("tasks", {}).values() if t.get("stage") == "cloud"]
    if not cloud_items:
        return
    cloud_list = gy_cloud_tasks(pages=5, strict=True)
    if cloud_list is None:
        # 光鸭离线或登录态失效时跳过本轮，绝不误判云任务丢失
        return
    tasks = {str(t.get("taskId")): t for t in cloud_list if t.get("taskId") is not None}
    for k, t in list(st["tasks"].items()):
        if t.get("stage") != "cloud": continue
        try:
            ct = tasks.get(str(t.get("cloudTaskId")))
            if not ct:
                found = [c for c in tasks.values()
                         if t.get("hash") and t["hash"] in (c.get("res") or "").upper()]
                ct = found[0] if found else None
                if ct: t["cloudTaskId"] = str(ct.get("taskId"))
            if not ct:
                if time.time() - t.get("added", 0) > 86400:
                    t["stage"] = "failed"; t["error"] = "云任务列表中未找到(24h)"
                    event(f"失败 {t['label']}: 云任务丢失")
                continue
            # 异常状态判定: status=3 代表云端出错(如 errCode 112: 参数错误, 或离线下载失败)
            if ct.get("status") == 3:
                err_msg = ct.get("errMsg") or f"错误码 {ct.get('errCode')}"
                t["stage"] = "failed"; t["error"] = f"云端任务失败: {err_msg}"
                event(f"失败 {t['label']}: 云端任务失败({err_msg})")
                continue
            # 完成判定: progress 可能是 None(新版API不下发) → 以目录内或文件自身是否可下载为准
            prog = ct.get("progress")
            done = ct.get("status") == 2
            if not done and prog is not None:
                try:
                    done = float(str(prog).rstrip("%").strip()) >= 100.0
                except Exception:
                    done = False
            fid = ct.get("fileId")
            if not done and fid:
                try:
                    # 若任务本身为单文件直落，或者目录下已有完成的视频文件
                    vids = walk_videos(fid, default_name=ct.get("fileName") or t.get("label"), default_size=ct.get("totalSize") or 0)
                    done = bool(vids)
                except Exception:
                    done = False
            if done and fid:
                t["cloudFileId"] = fid
                start_nas_for_task(st, k, t, fallback_name=ct.get("fileName") or t.get("label"), fallback_size=ct.get("totalSize") or 0)
            elif time.time() - t.get("added", 0) > CFG["cloud_stale_hours"] * 3600:
                t["stage"] = "failed"; t["error"] = f"云任务超时 progress={prog}"
                event(f"失败 {t['label']}: 云任务超时")
        except Exception as e:
            t["cloud_advance_retries"] = t.get("cloud_advance_retries", 0) + 1
            log_throttled(f"cloud_adv_{k}", f"⚠️ 推进云任务 {t.get('label')} 异常 (第{t['cloud_advance_retries']}次): {e}", interval=300)
            if t["cloud_advance_retries"] > 6:
                t["stage"] = "failed"
                t["error"] = f"启动NAS拉取连续失败: {e}"
                event(f"失败 {t.get('label')}: {t['error']}")

def walk_videos(fid, depth=0, default_name=None, default_size=0):
    """递归云盘目录, 返回 [(fileId, fileName, size)]。若 fid 本身即为单文件直链，直接返回单文件元组。"""
    if depth > 4: return []
    out = []
    entries = gy_list(fid)
    if not entries:
        # 如果列不出子项，探测该 fid 是否自身就是可下载的文件直链
        try:
            if gy_download_url(fid):
                name = ensure_video_ext(default_name or f"file_{fid}.mkv")
                return [(fid, name, default_size)]
        except Exception:
            pass
        return []

    for e in entries:
        if is_file_entry(e):
            fn = e.get("fileName") or ""
            sz = e.get("fileSize") or 0
            if is_video(fn):
                out.append((e["fileId"], fn, sz))
            elif not is_non_video_artifact(fn) and sz >= CFG["min_video_mb"] * MB:
                # 兼容旧版本或句点分隔片名上传后缺少视频后缀的大体积文件
                out.append((e["fileId"], ensure_video_ext(fn), sz))
        else:
            out += walk_videos(e["fileId"], depth + 1)
    return out

def start_nas_for_task(st, k, t, fallback_name=None, fallback_size=0):
    vids = walk_videos(t["cloudFileId"], default_name=fallback_name, default_size=fallback_size)
    if not vids:
        t["empty_cloud_retries"] = t.get("empty_cloud_retries", 0) + 1
        if t["empty_cloud_retries"] <= 3:
            log(f"⚠️ 云盘暂未索引到视频文件，等待下轮重试({t['empty_cloud_retries']}/3): {t['label']}")
            return
        t["stage"] = "failed"; t["error"] = "云目录中无视频文件"
        event(f"失败 {t['label']}: 云目录无视频"); return
    # 选片: 单集任务取目标集数(注意 JSON 反序列化后 wanted 为 list[list]，必须归一化为 set[tuple]); 电影取最大主视频
    vids.sort(key=lambda v: -v[2])
    if t["kind"] == "tv" and len(vids) > 1 and t.get("wanted"):
        wanted_set = {tuple(x) for x in t["wanted"] if isinstance(x, (list, tuple)) and len(x) >= 2}
        picked = [v for v in vids if ep_from_name(v[1]) in wanted_set] or [vids[0]]
    else:
        picked = [vids[0]]
    if t["kind"] == "movie" and len(vids) > 1:
        picked = [vids[0]]
    target = t["nas_dir"]
    os.makedirs(target, exist_ok=True)
    try:
        os.chmod(target, 0o777)
    except OSError:
        pass
    t["nas"] = []
    for fid, fname, size in picked:
        # 严格保证下载到 NAS 的文件名包含合法视频后缀，且绝不截断句点分隔的季集号/分辨率词！
        fname = ensure_video_ext(fname)
        clean_fname = sanitize(fname)
        out = os.path.join(target, clean_fname)
        if (os.path.exists(out) and not os.path.exists(out + ".aria2")
                and os.path.getsize(out) >= size * 0.95 and size > 0):
            t["nas"].append({"nasTaskId": "", "file": out, "size": size, "fileId": fid, "pre_done": True})
            continue  # 已完整存在(仍记入 t["nas"] 以便后续补字幕)
        # 中断残留(prealloc 全尺寸但无活跃下载进程): 仅当 .aria2 超过 10 分钟未刷新时才清理重下，绝不误删正在写入的大文件
        aria2_f = out + ".aria2"
        if os.path.exists(aria2_f):
            try:
                if time.time() - os.path.getmtime(aria2_f) > 600:
                    if os.path.exists(out): os.remove(out)
                    os.remove(aria2_f)
            except Exception:
                pass
        tid = gy_nas_start(fid, clean_fname, target)
        t["nas"].append({"nasTaskId": tid, "file": out, "size": size, "fileId": fid})
    if all(x.get("pre_done") for x in t["nas"]):
        finish_task(st, k, t)
        return
    t["stage"] = "nas"
    event(f"开始NAS下载 {t['label']}: {len(t['nas'])}个文件 → {target}")

def phase_nas(st):
    """stage=nas: 查 aria2 传输, 全部完成→字幕→收尾"""
    nas_items = [t for t in st.get("tasks", {}).values() if t.get("stage") == "nas"]
    if not nas_items:
        return
    transfers = gy_transfers(strict=True)
    if transfers is None:
        # 光鸭接口不可达或未登录时跳过本轮，避免误判 NAS 下载失败或误删正在传输的文件
        return
    for k, t in list(st["tasks"].items()):
        if t.get("stage") != "nas": continue
        try:
            all_completed = True
            has_failed = False
            target_dir = t.get("nas_dir")
            task_ep = tuple(t["ep"]) if (t.get("kind") == "tv" and isinstance(t.get("ep"), (list, tuple)) and len(t["ep"]) >= 2) else None

            for n in t.get("nas", []):
                if n.get("pre_done"):
                    continue
                nid = str(n.get("nasTaskId") or "")
                in_transfers = bool(nid and nid in transfers)
                tr = transfers.get(nid) if in_transfers else {}
                st_status = str(tr.get("status") if tr.get("status") is not None else "").lower().strip()
                st_pct = tr.get("percent")
                try:
                    prog_val = float(str(tr.get("progress") or 0).rstrip("%").strip())
                except Exception:
                    prog_val = 0.0

                if in_transfers:
                    # 1. 显式完成状态检测
                    is_tr_done = (st_status in ("completed", "complete", "finished", "done", "success", "2")
                                  or st_pct == 100 or prog_val >= 100.0)
                    if is_tr_done:
                        continue
                    # 2. 显式失败状态检测
                    if st_status in ("failed", "cancelled", "canceled", "error", "3", "-1"):
                        has_failed = True
                        all_completed = False
                        continue
                    # 3. 只要任务仍在 transfers 队列中且非完成/非失败 (含 downloading/pending/paused/queued/0/1 等任意中间态)，均视为传输进行中！
                    all_completed = False
                    continue

                # 4. transfers 中确已无该任务 (Guangya 已将完成任务移出 transfers 队列，或者服务重启)
                path = n.get("file")
                # 若本地 .aria2 控制文件最近仍在活跃更新 (<10 分钟)，说明底层 aria2c 正在写入，继续等待
                if path and os.path.exists(path + ".aria2"):
                    try:
                        if time.time() - os.path.getmtime(path + ".aria2") < 600:
                            all_completed = False
                            continue
                    except OSError:
                        pass

                file_found = False

                # (a) 首先检查登记的绝对路径
                if path and os.path.exists(path) and not os.path.exists(path + ".aria2") and is_video(path):
                    sz = os.path.getsize(path)
                    expected = n.get("size", 0)
                    if (expected and sz >= expected * 0.95) or (not expected and sz >= 50 * MB):
                        file_found = True

                # (b) 若登记路径未直接匹配，在 target_dir 中精确查找同名/同集的完整视频文件 (绝不跨集误匹配同目录其他剧集！)
                if not file_found and target_dir and os.path.isdir(target_dir):
                    base_name = os.path.splitext(os.path.basename(path))[0] if path else ""
                    expected_ep = task_ep or ep_from_name(base_name)
                    for candidate in os.listdir(target_dir):
                        if candidate.endswith(".aria2") or not is_video(candidate):
                            continue
                        cand_path = os.path.join(target_dir, candidate)
                        if not os.path.isfile(cand_path) or os.path.exists(cand_path + ".aria2"):
                            continue
                        cand_size = os.path.getsize(cand_path)
                        expected = n.get("size", 0)
                        size_match = (expected and cand_size >= expected * 0.95) or (not expected and cand_size >= 50 * MB)
                        if not size_match:
                            continue
                        if expected_ep:
                            if ep_from_name(candidate) == expected_ep:
                                n["file"] = cand_path
                                file_found = True
                                break
                        elif (base_name and base_name.lower() in candidate.lower()) or (t.get("kind") == "movie" and expected and cand_size >= expected * 0.95):
                            n["file"] = cand_path
                            file_found = True
                            break

                if file_found:
                    continue
                else:
                    has_failed = True
                    all_completed = False

            if has_failed:
                t["retries"] = t.get("retries", 0) + 1
                if t["retries"] <= 3:
                    log(f"⚠️ NAS下载未检测到完成，重试 {t['label']} (第{t['retries']}/3次)")
                    start_nas_for_task(st, k, t)
                else:
                    t["stage"] = "failed"
                    t["error"] = "NAS下载失败(重试3次未检测到落地文件)"
                    event(f"失败 {t['label']}: NAS下载失败")
                continue

            if all_completed:
                finish_task(st, k, t)
        except Exception as e:
            log_throttled(f"nas_adv_{k}", f"⚠️ 推进NAS任务 {t.get('label')} 异常: {e}", interval=300)

def _match_movie_wish(t, wk, w):
    w_name_key = show_key(w.get("name", ""))
    if t.get("wish_key") and (wk == t["wish_key"] or w_name_key == t["wish_key"]):
        return True
    aliases = {show_key(a) for a in (t.get("movie_aliases") or []) if a}
    if wk in aliases or w_name_key in aliases:
        return True
    lbl_key = show_key(t.get("label", ""))
    return bool(lbl_key and (w_name_key == lbl_key or wk == lbl_key))

def finish_task(st, k, t):
    t["stage"] = "done"  # 1. 率先置为 done，绝不会因为字幕失败被篡改为 failed！
    t["done_at"] = time.time()
    if t.get("kind") == "tv" and t.get("show"):
        sh_name = t["show"]
        if isinstance(st.get("waiting", {}).get(sh_name), dict) and t.get("ep"):
            ep_s, ep_e = t["ep"][0], t["ep"][1]
            st["waiting"][sh_name].pop(f"S{ep_s:02d}E{ep_e:02d}", None)
            if not st["waiting"][sh_name]:
                st["waiting"].pop(sh_name, None)
        else:
            st["waiting"].pop(sh_name, None)
    elif t.get("kind") == "movie":
        for alias in [t.get("wish_key"), *(t.get("movie_aliases") or [])]:
            if alias:
                st["waiting"].pop(alias, None)
                st["waiting"].pop(show_key(alias), None)

    # 2. 尝试提取/下载字幕（即使出错也不影响主任务入库）
    subs = []
    try:
        for n in t.get("nas", []):
            fpath = n.get("file")
            if not fpath or not os.path.exists(fpath): continue
            hint = t.get("sub_hint") or os.path.splitext(os.path.basename(fpath))[0][:40]
            try:
                r = find_subtitle(fpath, hint)
                subs.append(f"{os.path.basename(fpath)}: {','.join(r)}")
            except Exception as se:
                log(f"字幕抓取异常({fpath}): {se}")
    except Exception as e:
        log(f"字幕处理外层异常: {e}")

    # 3. 剧集 / 电影 心愿单状态持久化 (支持并发批量完成时的连续集数安全推进，防止后一集先完成跳过失败的前一集)
    try:
        if t.get("kind") == "tv" and t.get("show"):
            show_name = t["show"]
            done_eps = {
                tuple(tk["ep"])
                for tk in st.get("tasks", {}).values()
                if tk.get("kind") == "tv" and tk.get("show") == show_name
                and tk.get("stage") == "done" and isinstance(tk.get("ep"), (list, tuple)) and len(tk["ep"]) >= 2
            }
            for w_ep in (t.get("wanted") or []):
                if isinstance(w_ep, (list, tuple)) and len(w_ep) >= 2:
                    done_eps.add((int(w_ep[0]), int(w_ep[1])))
            s, e = tuple(t.get("ep", (0, 0)))
            if s > 0 and e > 0:
                done_eps.add((s, e))
                def _upd_show(cur_shows):
                    changed = False
                    for sh in cur_shows:
                        if show_key(sh["name"]) != show_name:
                            continue
                        cur_s, cur_e = tuple(sh.get("last", (0, 0)))
                        inflight_or_failed_earlier = any(
                            tk.get("kind") == "tv" and tk.get("show") == show_name
                            and tk.get("stage") in ("cloud", "nas", "failed")
                            and isinstance(tk.get("ep"), (list, tuple)) and len(tk["ep"]) >= 2
                            and int(tk["ep"][0]) == s and cur_e < int(tk["ep"][1]) < e
                            and not already_have_video(show_name, s, int(tk["ep"][1]))
                            for tk in st.get("tasks", {}).values()
                        )
                        if s > cur_s:
                            adv_e = 0
                            while (s, adv_e + 1) in done_eps or already_have_video(show_name, s, adv_e + 1):
                                adv_e += 1
                            new_last = [s, adv_e] if adv_e > 0 else ([s, e] if not inflight_or_failed_earlier else [s, 0])
                            if tuple(new_last) > (cur_s, cur_e):
                                sh["last"] = new_last
                                changed = True
                        elif s == cur_s and e > cur_e:
                            adv_e = cur_e if inflight_or_failed_earlier else e
                            while (s, adv_e + 1) in done_eps or already_have_video(show_name, s, adv_e + 1):
                                adv_e += 1
                            if adv_e > cur_e:
                                sh["last"] = [s, adv_e]
                                changed = True
                        break
                    return None, changed
                mutate_shows(_upd_show)
        elif t.get("kind") == "movie":
            def _upd_wish(wl):
                changed = False
                for wk, w in wl.items():
                    if _match_movie_wish(t, wk, w):
                        w["status"] = "done"
                        st["waiting"].pop(wk, None)
                        changed = True
                return None, changed
            mutate_wishes(_upd_wish)
    except Exception as pe:
        log(f"状态更新持久化异常: {pe}")

    save_state(st)
    event(f"完成 {t['label']} | 字幕: {'; '.join(subs) or '无'}")
    if CFG.get("cleanup_cloud") and t.get("cloudTaskId"):
        try: gy_post("/api/cloud-add/delete", {"taskId": t["cloudTaskId"], "deleteFile": True})
        except Exception: pass

# ---------------------------------------------------------------- 搜新集与追踪
def _collect_episode_candidates(results, target_s, min_e=0):
    """收集目标季候选资源，支持单集(S01E05)、连集包(S01E05-E06)与整季包兜底"""
    by_ep = {}
    season_packs = []
    for r in results:
        p = parse_title(r["title"])
        if p["bad"] or p["quality"] not in wanted_qualities():
            continue
        if not format_allowed(p) or not size_ok(r["size"] / (1024 ** 3)):
            continue
        if not lang_ok(p.get("langs") or set()):
            continue
        r["_p"] = p
        if p["season"] == target_s and p["ep"] is not None:
            ep_start = p["ep"]
            ep_end = p["ep_end"] if (p["ep_end"] and p["ep_end"] >= ep_start) else ep_start
            if ep_end <= min_e:
                continue
            for ep_num in range(max(ep_start, min_e + 1), ep_end + 1):
                if ep_num not in by_ep or rank_key(r) < rank_key(by_ep[ep_num]):
                    by_ep[ep_num] = r
        elif p["season_pack"] == target_s and p["ep"] is None:
            season_packs.append(r)
    # 若该季仅发布了整季合集包而无任何单集种子(常见于流媒体一次性放出整季)，用最优整季包尝试下一集提取
    if not by_ep and season_packs:
        best_pack = min(season_packs, key=rank_key)
        by_ep[min_e + 1] = best_pack
    return by_ep

def search_new_episodes(st, dry=False):
    submitted = 0
    cur_shows = shows()
    season_updates = {}
    for sh in cur_shows:
        if not sh.get("enabled", True): continue
        name = show_key(sh["name"])
        last_s, last_e = tuple(sh.get("last", [0, 0]))
        if last_s == 0:
            last_s = 1
            last_e = 0
            season_updates[name] = [1, 0]
        try:
            results = jackett_search(f"{sh['name']} S{last_s:02d}", category=5000)
        except Exception as e:
            log(f"搜索失败 {name}: {e}"); continue
        by_ep = _collect_episode_candidates(results, last_s, min_e=last_e)
        # 排除本地已有或任务队列中已在途/已完成(含乱序先完成的后序集)的集数
        existing_eps = set()
        for t in st["tasks"].values():
            if t.get("show") == name and t.get("stage") in ("cloud", "nas", "done"):
                if isinstance(t.get("ep"), (list, tuple)) and len(t["ep"]) >= 2 and int(t["ep"][0]) == last_s:
                    existing_eps.add(int(t["ep"][1]))
                for w_ep in (t.get("wanted") or []):
                    if isinstance(w_ep, (list, tuple)) and len(w_ep) >= 2 and int(w_ep[0]) == last_s:
                        existing_eps.add(int(w_ep[1]))
        wanted = [e for e in sorted(by_ep)
                  if e > last_e and e not in existing_eps and not already_have_video(name, last_s, e)]

        # 跨季探测: 若当前季无新集且已有进度(last_e > 0)，自动探测下一季第1集上线
        if not wanted and last_e > 0:
            next_s = last_s + 1
            try:
                next_results = jackett_search(f"{sh['name']} S{next_s:02d}", category=5000)
                next_by_ep = _collect_episode_candidates(next_results, next_s, min_e=0)
                next_existing = {
                    int(t["ep"][1]) for t in st["tasks"].values()
                    if t.get("show") == name and t.get("stage") in ("cloud", "nas", "done")
                    and isinstance(t.get("ep"), (list, tuple)) and len(t["ep"]) >= 2 and int(t["ep"][0]) == next_s
                }
                next_wanted = [e for e in sorted(next_by_ep)
                               if e not in next_existing and not already_have_video(name, next_s, e)]
                if next_wanted:
                    log(f"🎉 检测到 {name} 新一季上线 (S{next_s:02d}E{next_wanted[0]:02d})，自动转入第 {next_s} 季追踪")
                    last_s = next_s
                    last_e = 0
                    season_updates[name] = [next_s, 0]
                    by_ep = next_by_ep
                    wanted = next_wanted
            except Exception as ex_next:
                log(f"跨季探测异常 {name}: {ex_next}")

        if not wanted:
            st["waiting"].pop(name, None)
            continue
        # ---- 下载节奏控制 ----
        # (1) 未上线资源自动下载开关: 若用户关闭, 仅记录不提交
        if not CFG.get("auto_download_new", True):
            st["waiting"][name] = {f"S{last_s:02d}E{e:02d}": "已就绪, 自动下载已关闭" for e in wanted}
            continue
        # (2) 仍在下载中的集数计入本批配额, 避免一次性全吐出去
        inflight = sum(1 for t in st["tasks"].values()
                       if t.get("show") == name and t.get("stage") in ("cloud", "nas"))
        quota = max(0, int(CFG.get("batch_size", 2)) - inflight)
        if quota <= 0:
            log(f"{name}: 本批已满({inflight}集在下载, batch_size={CFG.get('batch_size', 2)}), 等待完成")
            st["waiting"][name] = {f"S{last_s:02d}E{e:02d}": "等待本批完成" for e in wanted}
            continue
        # (3) 攒批间隔: 上一批刚下完不到 N 小时, 先不下
        gap_h = float(CFG.get("batch_interval_hours", 0) or 0)
        if gap_h > 0:
            last_done = max([t.get("done_at", 0) for t in st["tasks"].values()
                             if t.get("show") == name] or [0])
            if last_done and time.time() - last_done < gap_h * 3600:
                nxt = datetime.fromtimestamp(last_done + gap_h * 3600).strftime("%m-%d %H:%M")
                log(f"{name}: 攒批间隔未到(上次完成 {datetime.fromtimestamp(last_done).strftime('%m-%d %H:%M')}, 下次 {nxt})")
                st["waiting"][name] = {f"S{last_s:02d}E{e:02d}": f"攒批中, {nxt} 后开始" for e in wanted}
                continue
        # (4) 补集模式: 关闭时每次只追最新一集
        if not CFG.get("backfill_enabled", True):
            wanted = wanted[-1:]
        wanted = wanted[:quota]
        if dry:
            print(f"[dry] {name}: 待下 {['S%02dE%02d' % (last_s, e) for e in wanted]}")
            for e in wanted:
                r = by_ep[e]
                print(f"   S{last_s:02d}E{e:02d} ← {r['title'][:60]} ({r['seeders']}seeds, {r['size']//MB}MB, {r['idx']})")
            continue
        submitted_sigs = set()
        for e in wanted:
            if submitted >= CFG["max_submit_per_run"]:
                log(f"{name}: 本轮提交已达上限({CFG['max_submit_per_run']}), E{e:02d} 等下轮")
                break
            r = by_ep[e]
            sig = (r.get("infohash") or r.get("magnet") or r.get("link") or r.get("title") or "").strip().upper()
            if sig and sig in submitted_sigs:
                continue
            # 若同一个多集包覆盖本批多个目标集，合并进单次云任务拉取，避免重复创建相同离线任务
            covered_eps = [ep_x for ep_x in wanted
                           if (by_ep[ep_x].get("infohash") or by_ep[ep_x].get("magnet") or by_ep[ep_x].get("link") or by_ep[ep_x].get("title") or "").strip().upper() == sig] if sig else [e]
            max_e = max(covered_eps)
            label = f"{name} S{last_s:02d}E{e:02d}" if len(covered_eps) == 1 else f"{name} S{last_s:02d}E{min(covered_eps):02d}-E{max_e:02d}"
            try:
                wanted_tuples = [(last_s, ep_x) for ep_x in covered_eps]
                tid, magnet, vids = submit(r, label, [CFG["cloud_root"], name], wanted_eps=set(wanted_tuples))
                k = f"t{int(time.time()*1000)}-{e}"
                ih = extract_infohash(magnet)
                st["tasks"][k] = {"kind": "tv", "show": name, "season": last_s, "ep": [last_s, max_e],
                                  "label": label, "cloudTaskId": str(tid), "hash": ih, "idx": r.get("idx", ""),
                                  "nas_dir": os.path.join(CFG["media_root"], name),
                                  "sub_hint": f"{sh['name']} S{last_s:02d}E{e:02d}",
                                  "added": time.time(), "stage": "cloud", "wanted": wanted_tuples}
                if ih: st["processed"].append(ih)
                if sig: submitted_sigs.add(sig)
                # 成功提交后，立即清除 waiting 中针对该集的等待/失败记录
                if name in st.get("waiting", {}) and isinstance(st["waiting"][name], dict):
                    for ep_x in covered_eps:
                        st["waiting"][name].pop(f"S{last_s:02d}E{ep_x:02d}", None)
                    if not st["waiting"][name]:
                        st["waiting"].pop(name, None)
                submitted += 1
                event(f"已提交 {label} ← {r['title'][:60]} ({r['idx']}, {r['seeders']}seeds)")
                time.sleep(2)
            except Exception as ex:
                log(f"提交失败 {label}: {ex}")
                st["waiting"].setdefault(name, {})[f"S{last_s:02d}E{e:02d}"] = f"提交失败: {ex}"
    if season_updates and not dry:
        def _apply_season_updates(lst):
            ch = False
            for sh in lst:
                sk = show_key(sh["name"])
                if sk in season_updates and tuple(sh.get("last", [0, 0])) < tuple(season_updates[sk]):
                    sh["last"] = season_updates[sk]
                    ch = True
            return None, ch
        mutate_shows(_apply_season_updates)

def _has_complete_movie_video(dir_path):
    if not dir_path or not os.path.isdir(dir_path):
        return False
    try:
        for f in os.listdir(dir_path):
            if f.endswith(".aria2") or not is_video(f):
                continue
            full = os.path.join(dir_path, f)
            if os.path.isfile(full) and not os.path.exists(full + ".aria2") and os.path.getsize(full) >= 50 * MB:
                return True
    except Exception:
        pass
    return False

def search_movies(st, dry=False):
    """周期追踪心愿单中未完成的电影：搜索 2160p 资源，上线即自动提交下载"""
    wl = load_json(WISH_F, {})
    if not wl: return
    status_updates = {}
    submitted = 0
    for key, item in list(wl.items()):
        name = item.get("name", "").strip()
        kind = item.get("kind", "auto")
        if not name: continue
        if kind == "tv" or is_tv_query(name): continue
        if item.get("status") == "done": continue

        clean_name = show_key(name)
        trans_title, _ = cn2en(name)
        en_name = show_key(trans_title) if trans_title else clean_name
        aliases = sorted({clean_name, en_name} - {""})

        # 同时检查中文片名目录与英文译名目录，彻底杜绝手动下载与心愿单追踪路径不一致引发二次重复下载
        candidate_dirs = [os.path.join(CFG["media_root"], "电影", d_name) for d_name in dict.fromkeys([clean_name, en_name]) if d_name]
        if any(_has_complete_movie_video(d) for d in candidate_dirs):
            if item.get("status") != "done":
                status_updates[key] = "done"
            st["waiting"].pop(clean_name, None)
            st["waiting"].pop(en_name, None)
            continue

        in_tasks = any(
            t.get("kind") == "movie" and t.get("stage") in ("cloud", "nas") and _match_movie_wish(t, key, item)
            for t in st["tasks"].values()
        )
        if in_tasks:
            if item.get("status") != "downloading":
                status_updates[key] = "downloading"
            continue

        movie_dir = os.path.join(CFG["media_root"], "电影", en_name or clean_name)
        search_query = trans_title or name
        try:
            results = jackett_search(search_query, category=2000)
        except Exception as e:
            log(f"电影追踪搜索失败 {name}: {e}")
            continue

        best_4k = best_for_movie(results, CFG["wanted_quality"])
        target_res = best_4k
        if not target_res and "1080p" in (CFG.get("quality_fallback") or []):
            target_res = best_for_movie(results, "1080p")

        if not target_res:
            st["waiting"][clean_name] = "未找到 4K 资源，等待上线中"
            if item.get("status") != "waiting_4k":
                status_updates[key] = "waiting_4k"
            continue

        if dry:
            print(f"[dry] 电影 {clean_name} 匹配到: {target_res['title']} ({target_res['seeders']}seeds)")
            continue

        if submitted >= CFG.get("max_submit_per_run", 3):
            log(f"电影 {clean_name}: 本轮提交已达上限，等下轮")
            break

        label = clean_release(target_res["title"])
        try:
            tid, magnet, vids = submit(target_res, label, [CFG["cloud_root"], "电影", en_name or clean_name])
            k = f"t{int(time.time()*1000)}"
            ih = extract_infohash(magnet)
            st["tasks"][k] = {
                "kind": "movie", "label": label, "cloudTaskId": str(tid),
                "hash": ih, "idx": target_res.get("idx", ""),
                "wish_key": key, "movie_aliases": aliases,
                "nas_dir": movie_dir, "sub_hint": search_query[:40],
                "added": time.time(), "stage": "cloud"
            }
            if ih: st["processed"].append(ih)
            submitted += 1
            status_updates[key] = "downloading"
            st["waiting"].pop(clean_name, None)
            st["waiting"].pop(en_name, None)
            event(f"电影自动追踪提交: {clean_name} ← {target_res['title'][:60]} ({target_res['idx']})")
            time.sleep(2)
        except Exception as ex:
            log(f"电影 {clean_name} 自动提交失败: {ex}")
            st["waiting"][clean_name] = f"提交失败: {ex}"

    if status_updates and not dry:
        def _apply_wish_updates(cur_wl):
            ch = False
            for wk, new_st in status_updates.items():
                if wk in cur_wl and cur_wl[wk].get("status") != new_st:
                    cur_wl[wk]["status"] = new_st
                    ch = True
            return None, ch
        mutate_wishes(_apply_wish_updates)

def search_due(st):
    """判断本轮是否该跑「搜新集」。返回 (是否该跑, 说明)"""
    if not st.get("last_search"):
        return True, "首次搜索"
    # 若存在排队失败项且云盘登录态已恢复，立即重试无需等待24小时周期
    if has_recoverable_waiting(st) and gy_is_logged_in():
        return True, "检测到排队失败项且云盘登录已恢复，自动触发重试"
    gap_h = float(CFG.get("search_interval_hours", 24) or 0)
    if gap_h <= 0:
        return True, "每次循环都搜(间隔=0)"
    elapsed = (time.time() - st["last_search"]) / 3600.0
    if elapsed >= gap_h:
        return True, f"距上次 {elapsed:.1f}h ≥ {gap_h}h"
    nxt = datetime.fromtimestamp(st["last_search"] + gap_h * 3600).strftime("%m-%d %H:%M")
    return False, f"距上次 {elapsed:.1f}h < {gap_h}h, 下次 {nxt}"

def cycle(st, dry=False, search=True, force_search=False, advance=True):
    # 云/NAS 推进不受搜索周期限制, 每轮都做 (dry 演练或仅搜索模式下不推进现有任务)
    if advance and not dry:
        phase_cloud(st)
        phase_nas(st)
    if search:
        due, why = search_due(st)
        if force_search or due or dry:
            reason = "dry-run演练" if dry else ("强制立即执行" if force_search else why)
            log(f"开始搜新集与电影({reason})")
            search_new_episodes(st, dry=dry)
            search_movies(st, dry=dry)
            if not dry:
                st["last_search"] = time.time()
        else:
            log(f"跳过搜新集与电影({why})")
    if not dry:
        # 清理 done/failed > 30天
        now = time.time()
        for k in [k for k, t in st["tasks"].items() if t.get("stage") in ("done", "failed")
                  and now - t.get("added", 0) > 30 * 86400]:
            st["tasks"].pop(k, None)

# ---------------------------------------------------------------- CLI
def is_tv_query(t): return bool(RE_EP.search(t) or RE_SEASON.search(t))

def prompt_or_fallback_1080(results, args, filter_fn=None):
    """当 4K 资源不存在时，根据 --allow1080 配置或终端交互询问用户是否降级为 1080p"""
    candidates = []
    for r in results:
        p = parse_title(r["title"])
        if p["bad"] or p["quality"] != "1080p": continue
        if filter_fn and not filter_fn(r): continue
        r["_p"] = p
        candidates.append(r)
    candidates.sort(key=rank_key)
    if not candidates:
        return None

    if getattr(args, "allow1080", False) or "1080p" in (CFG.get("quality_fallback") or []):
        print(f"💡 未找到 2160p(4K) 资源，根据允许降级策略自动选用最佳 1080p: {candidates[0]['title'][:60]}")
        return candidates[0]

    if sys.stdin.isatty():
        print("\n⚠️ 未找到 2160p(4K) 优质资源，检测到以下 1080p 候选资源：")
        for i, c in enumerate(candidates[:5], 1):
            sz = round(c["size"] / (1024*1024*1024), 2)
            print(f"  [{i}] {c['title'][:66]} | {c['seeders']}做种 | {sz}GB | {c['idx']}")
        try:
            ans = input("\n是否降级下载最佳 1080p 资源？[Y/n/序号]: ").strip()
            if ans == "" or ans.lower() in ("y", "yes"):
                return candidates[0]
            elif ans.isdigit() and 1 <= int(ans) <= len(candidates[:5]):
                return candidates[int(ans) - 1]
            else:
                print("用户取消下载。")
                sys.exit(2)
        except (KeyboardInterrupt, EOFError):
            print("\n已取消")
            sys.exit(2)
    return None

def cmd_search(args):
    trans, meta = cn2en(args.title)
    if trans != args.title: print(f"(识别: {args.title} → {trans})")
    args.title = trans
    kind = "tv" if is_tv_query(args.title) else "movie"
    cat = 5000 if kind == "tv" else 2000
    results = jackett_search(args.title, category=cat)
    pick = best_for_episode if kind == "tv" else best_for_movie
    p0 = parse_title(args.title)
    if kind == "tv":
        m = RE_EP.search(args.title)
        best = pick(results, int(m.group(1)), int(m.group(2)), CFG["wanted_quality"]) if m else None
    else:
        best = pick(results, CFG["wanted_quality"])
    print(f"共 {len(results)} 条 (类别={'tv' if kind=='tv' else 'movie'})")
    q4k = []
    for r in results:
        p = parse_title(r["title"])
        if p["quality"] == "2160p" and not p["bad"]:
            r["_p"] = p; q4k.append(r)
    q4k.sort(key=rank_key)
    seen, uniq = set(), []
    for r in q4k:
        sig = re.sub(r"[^a-z0-9]", "", r["title"].lower())[:35]
        if sig in seen: continue
        seen.add(sig); uniq.append(r)
    for r in uniq[:12]:
        p = parse_title(r["title"])
        print(f"  2160p | {r['title'][:62]} | {r['seeders']}seeds | {r['size']//MB}MB | {r['idx']}"
              f"{(' | ' + ','.join(sorted(l.upper() for l in p['langs']))) if p['langs'] else ''}"
              f"{' | magnet' if r['magnet'] else ' | 种子'}")
    if best:
        print(f"\n★ 推荐: {best['title']}\n  {best['seeders']}seeds {best['size']//MB}MB {best['idx']}")
    elif q4k:
        print("\n(有2160p但无精确匹配)")
    else:
        lo = sorted([r for r in results if parse_title(r["title"])["quality"] == "1080p"],
                    key=lambda r: -r["seeders"])[:5]
        if lo:
            print("\n无2160p资源。1080p候选:")
            for r in lo: print(f"  1080p | {r['title'][:62]} | {r['seeders']}seeds | {r['idx']}")
        else:
            print("\n无可用资源")

def _link_movie_wish_on_submit(aliases):
    """手动提交电影时若命中已登记心愿单，自动关联 wish_key 并更新心愿状态为 downloading"""
    alias_keys = {show_key(a) for a in aliases if a}
    def _upd(wl):
        matched_key = None
        ch = False
        for wk, w in wl.items():
            if wk in alias_keys or show_key(w.get("name", "")) in alias_keys:
                matched_key = wk
                if w.get("status") != "downloading":
                    w["status"] = "downloading"
                    ch = True
                break
        return matched_key, ch
    return mutate_wishes(_upd)

def cmd_add(args):
    orig_title = args.title
    orig_key = show_key(orig_title)
    title, meta = cn2en(args.title)
    if title != args.title: print(f"(识别: {args.title} → {title})")
    args.title = title
    m = RE_EP.search(title)
    st = state()
    exact_title = getattr(args, "exact_title", "") or ""
    direct_magnet = getattr(args, "magnet", "") or ""
    direct_infohash = getattr(args, "infohash", "") or ""

    if direct_magnet:
        # 用户在前端或命令行明确选中某个资源，直接提交该资源，无需二次检索
        name = show_key(title)
        is_tv = bool(m) or is_tv_query(title)
        clean_lbl = clean_release(exact_title or title)
        target_hash = (direct_infohash or (extract_infohash(direct_magnet) if direct_magnet.startswith("magnet:") else "")).upper()

        # 防重复下载守卫：若该资源已在进行中队列 (cloud/nas)，坚决跳过，杜绝光鸭云端重复创建离线任务
        existing_active = [
            t for t in st.get("tasks", {}).values()
            if t.get("stage") in ("cloud", "nas") and (
                (target_hash and t.get("hash", "").upper() == target_hash)
                or (clean_lbl and (t.get("label") == clean_lbl or t.get("label") == (exact_title or title)))
            )
        ]
        if existing_active:
            cur_stage = existing_active[0].get("stage")
            print(f"⚠️ 资源已在下载推进中 (阶段: {cur_stage})，跳过重复提交: {clean_lbl}")
            return

        # 若在 1 小时内刚完成入库，避免误触再次重复拉取
        if target_hash and target_hash in [h.upper() for h in st.get("processed", [])]:
            existing_done = [
                t for t in st.get("tasks", {}).values()
                if (target_hash and t.get("hash", "").upper() == target_hash)
            ]
            if existing_done and time.time() - existing_done[-1].get("done_at", 0) < 3600:
                print(f"⚠️ 资源在1小时内刚已入库，跳过重复提交: {clean_lbl}")
                return

        if is_tv:
            if m:
                s, e = int(m.group(1)), int(m.group(2))
                show_guess = re.split(r"\bS\d{1,2}\s?E\d{1,3}\b", title, flags=re.I)[0]
                name = show_key(show_guess) or name
            else:
                se_exact = ep_from_name(exact_title)
                s, e = se_exact if se_exact else (1, 1)
                show_guess = re.split(r"\bS\d{1,2}\b", title, flags=re.I)[0]
                name = show_key(show_guess) or name
            parent_p = [CFG["cloud_root"], name]
            nas_p = os.path.join(CFG["media_root"], name)
            sub_hint = f"{name} S{s:02d}E{e:02d}"
            label = f"{name} S{s:02d}E{e:02d}"
            task_kind = "tv"
            wanted = {(s, e)}
        else:
            parent_p = [CFG["cloud_root"], "电影", name]
            nas_p = os.path.join(CFG["media_root"], "电影", name)
            sub_hint = title[:40]
            label = clean_lbl
            task_kind = "movie"
            wanted = None

        is_mag = direct_magnet.startswith("magnet:")
        res_direct = {
            "magnet": direct_magnet if is_mag else "",
            "link": direct_magnet if not is_mag else "",
            "infohash": direct_infohash or (extract_infohash(direct_magnet) if is_mag else ""),
            "title": exact_title or title,
            "size": 0, "seeders": 1, "idx": "direct"
        }
        print(f"直接提交选中资源: {label}")
        tid, magnet, vids = submit(res_direct, label, parent_p, wanted_eps=wanted)
        k = f"t{int(time.time()*1000)}"
        ih = extract_infohash(magnet) or direct_infohash
        task_data = {"kind": task_kind, "label": label, "cloudTaskId": str(tid),
                     "hash": ih, "nas_dir": nas_p, "sub_hint": sub_hint,
                     "added": time.time(), "stage": "cloud"}
        if is_tv:
            task_data.update({"show": name, "season": s, "ep": [s, e], "wanted": [(s, e)]})
        else:
            aliases = sorted({orig_key, name} - {""})
            wk = _link_movie_wish_on_submit(aliases)
            task_data.update({"wish_key": wk, "movie_aliases": aliases})

        def _commit_direct(cur_st):
            cur_st["tasks"][k] = task_data
            if ih: cur_st["processed"].append(ih)
            if is_tv:
                if name in cur_st.get("waiting", {}) and isinstance(cur_st["waiting"][name], dict):
                    cur_st["waiting"][name].pop(f"S{s:02d}E{e:02d}", None)
                    if not cur_st["waiting"][name]:
                        cur_st["waiting"].pop(name, None)
            else:
                for ak in (orig_key, name):
                    if ak: cur_st["waiting"].pop(ak, None)
        mutate_state(_commit_direct)
        event(f"已创建指定资源云下载: {label}")
        print(f"云任务 {tid} 已创建, 之后 run/poll 会自动推进到NAS并补字幕")
        return

    if m:  # 单集
        s, e = int(m.group(1)), int(m.group(2))
        show_guess = re.split(r"\bS\d{1,2}\s?E\d{1,3}\b", title, flags=re.I)[0]
        name = show_key(show_guess)
        results = jackett_search(title, category=5000)
        best = None
        if exact_title:
            matches = [r for r in results if r["title"] == exact_title or exact_title in r["title"]]
            if matches: best = matches[0]
        if not best:
            best = best_for_episode(results, s, e, CFG["wanted_quality"])
        if not best:
            best = prompt_or_fallback_1080(results, args, lambda r: best_for_episode([r], s, e, "1080p"))
        if not best:
            no4k_exit(results)
        cand_hash = (best.get("infohash") or extract_infohash(best.get("magnet") or "")).upper()
        if cand_hash and any(t.get("stage") in ("cloud", "nas") and t.get("hash", "").upper() == cand_hash for t in state().get("tasks", {}).values()):
            print(f"⚠️ 该集资源已在下载推进中，跳过重复提交: {name} S{s:02d}E{e:02d}")
            return
        print(f"提交: {name} S{s:02d}E{e:02d} ← {best['title'][:70]}")
        tid, magnet, vids = submit(best, f"{name} S{s:02d}E{e:02d}", [CFG["cloud_root"], name],
                                   wanted_eps={(s, e)})
        k = f"t{int(time.time()*1000)}"
        ih = extract_infohash(magnet)
        task_obj = {"kind": "tv", "show": name, "season": s, "ep": [s, e],
                    "label": f"{name} S{s:02d}E{e:02d}", "cloudTaskId": str(tid),
                    "hash": ih, "idx": best.get("idx", ""),
                    "nas_dir": os.path.join(CFG["media_root"], name),
                    "sub_hint": f"{name} S{s:02d}E{e:02d}",
                    "added": time.time(), "stage": "cloud", "wanted": [(s, e)]}
        def _commit_ep(cur_st):
            cur_st["tasks"][k] = task_obj
            if ih: cur_st["processed"].append(ih)
            if name in cur_st.get("waiting", {}) and isinstance(cur_st["waiting"][name], dict):
                cur_st["waiting"][name].pop(f"S{s:02d}E{e:02d}", None)
                if not cur_st["waiting"][name]:
                    cur_st["waiting"].pop(name, None)
        mutate_state(_commit_ep)
        event(f"已创建追剧云下载: {name} S{s:02d}E{e:02d}")
        print(f"云任务 {tid} 已创建, 之后 run/poll 会自动推进到NAS并补字幕")
    elif is_tv_query(title):
        sys.exit("暂不支持整季包下载, 请用单集标题(如 剧名 S02E07)或 addshow 登记追踪")
    else:
        name = show_key(title)
        results = jackett_search(title, category=2000)
        best = None
        if exact_title:
            matches = [r for r in results if r["title"] == exact_title or exact_title in r["title"]]
            if matches: best = matches[0]
        if not best:
            best = best_for_movie(results, CFG["wanted_quality"])
        if not best:
            best = prompt_or_fallback_1080(results, args, lambda r: best_for_movie([r], "1080p"))
        if not best:
            no4k_exit(results)
        print(f"提交电影: {name} ← {best['title'][:70]}")
        label = clean_release(best["title"])
        cand_hash = (best.get("infohash") or extract_infohash(best.get("magnet") or "")).upper()
        if any(t.get("stage") in ("cloud", "nas") and ((cand_hash and t.get("hash", "").upper() == cand_hash) or t.get("label") == label) for t in state().get("tasks", {}).values()):
            print(f"⚠️ 该电影资源已在下载推进中，跳过重复提交: {label}")
            return
        tid, magnet, vids = submit(best, label, [CFG["cloud_root"], "电影", name])
        k = f"t{int(time.time()*1000)}"
        ih = extract_infohash(magnet)
        aliases = sorted({orig_key, name} - {""})
        wk = _link_movie_wish_on_submit(aliases)
        task_obj = {"kind": "movie", "label": label, "cloudTaskId": str(tid),
                    "hash": ih, "idx": best.get("idx", ""),
                    "wish_key": wk, "movie_aliases": aliases,
                    "nas_dir": os.path.join(CFG["media_root"], "电影", name), "sub_hint": title[:40],
                    "added": time.time(), "stage": "cloud"}
        def _commit_mv(cur_st):
            cur_st["tasks"][k] = task_obj
            if ih: cur_st["processed"].append(ih)
            for ak in (orig_key, name, show_key(name)):
                if ak: cur_st["waiting"].pop(ak, None)
        mutate_state(_commit_mv)
        event(f"已创建电影云下载: {label}")
        print(f"云任务 {tid} 已创建, 之后 run/poll 会自动推进到NAS并补字幕")

def no4k_exit(results):
    lo = sorted([r for r in results if parse_title(r["title"])["quality"] == "1080p"],
                key=lambda r: -r["seeders"])[:8]
    print("NO4K: 未找到2160p资源。", file=sys.stderr)
    if lo:
        print("1080p候选:", file=sys.stderr)
        for r in lo: print(f"  1080p | {r['title'][:66]} | {r['seeders']}seeds", file=sys.stderr)
    sys.exit(2)

def cmd_addshow(args):
    trans, meta = cn2en(args.name)
    if trans != args.name:
        print(f"(识别: {args.name} → {trans})")
        args.name = trans
    # 若转换结果带 S02 等季号后缀，剥离季号作为干净剧名，并将季号作为默认起始季
    m_s = RE_SEASON.search(args.name)
    clean_raw_name = RE_SEASON.sub("", args.name).strip() if (m_s and not RE_EP.search(args.name)) else args.name
    name = show_key(clean_raw_name)
    last = [1, 0]
    if not args.last:
        if meta and meta.get("season"):
            last = [meta["season"], 0]
        elif m_s:
            last = [int(m_s.group(1)), 0]
    if args.last:
        m = RE_EP.search(args.last)
        if not m:
            ms_only = RE_SEASON.search(args.last)
            if ms_only:
                last = [int(ms_only.group(1)), 0]
            else:
                sys.exit("--last 格式应为 SxxEyy (如 S02E06)")
        else:
            last = [int(m.group(1)), int(m.group(2))]

    def _do_addshow(lst):
        for sh in lst:
            if show_key(sh["name"]) == name:
                if args.last:
                    sh["last"] = last
                sh["enabled"] = True
                return f"已更新 {name} last=S{sh['last'][0]:02d}E{sh['last'][1]:02d}", True
        lst.append({"name": clean_raw_name, "last": last, "enabled": True, "added": datetime.now().isoformat(timespec="seconds")})
        return f"已登记追剧: {name} (从 S{last[0]:02d}E{last[1]+1:02d} 开始追踪)", True

    msg = mutate_shows(_do_addshow)
    print(msg)

def cmd_rmshow(args):
    target_k = show_key(RE_SEASON.sub("", args.name).strip() or args.name)
    def _do_rm(lst):
        before = len(lst)
        kept = [s for s in lst if show_key(s["name"]) != target_k and show_key(s["name"]) != show_key(args.name)]
        lst[:] = kept
        return len(kept) < before, len(kept) < before
    mutate_shows(_do_rm)
    def _clean_wt(st):
        st.get("waiting", {}).pop(target_k, None)
        st.get("waiting", {}).pop(show_key(args.name), None)
    mutate_state(_clean_wt)
    print(f"已移除 {args.name}")

def cmd_shows(args):
    for s in shows():
        print(f"  {show_key(s['name'])} | 追至 S{s['last'][0]:02d}E{s['last'][1]:02d} | {'启用' if s.get('enabled',True) else '停用'}")

def cmd_status(args):
    st = state()
    print("== 追剧 ==")
    cmd_shows(args)
    due, why = search_due(st)
    print(f"  搜索周期: 每 {CFG.get('search_interval_hours', 24)} 小时 | {'🔍 现在会搜' if due else '⏳ 等待中'}({why})")
    print("\n== 进行中任务 ==")
    n = 0
    for k, t in st["tasks"].items():
        if t["stage"] in ("cloud", "nas"):
            n += 1
            extra = ""
            if t["stage"] == "nas":
                trs = gy_transfers()
                pct = [trs.get(str(x["nasTaskId"]), {}).get("percent", "?") for x in t.get("nas", [])]
                extra = f" NAS进度{pct}"
            print(f"  [{t['stage']}] {t['label']}{extra}")
    if not n: print("  (无)")
    print("\n== 近期事件 ==")
    try:
        with open(EV, encoding="utf-8") as f: lines = f.readlines()[-10:]
        for l in lines: print("  " + l.strip())
    except Exception: pass

def cmd_run(args):
    st = state()
    force = getattr(args, "force", False)
    _TLS.base_snapshot = copy.deepcopy(st)
    try:
        cycle(st, dry=args.dry, search=True, force_search=force or args.search_only, advance=not args.search_only)
        if not args.dry:
            save_state(st)
    finally:
        _TLS.base_snapshot = None
    if args.dry: print("(dry-run: 未提交任何任务)")

def cmd_poll(args):
    st = state()
    _TLS.base_snapshot = copy.deepcopy(st)
    try:
        cycle(st, dry=False, search=False, advance=True)
        save_state(st)
    finally:
        _TLS.base_snapshot = None

def cmd_sub(args):
    r = find_subtitle(args.file, os.path.splitext(os.path.basename(args.file))[0][:40])
    print(r)

def delete_task(task_key):
    """原子从 state.json 中删除任务，并尽可能取消/删除光鸭云任务与传输任务"""
    def _pop_task(st):
        if task_key not in st.get("tasks", {}):
            return None
        t = st["tasks"].pop(task_key)
        th = (t.get("hash") or "").upper()
        if th and isinstance(st.get("processed"), list):
            st["processed"] = [h for h in st["processed"] if str(h).upper() != th]
        return t

    t = mutate_state(_pop_task)
    if t is None:
        return False, "任务不存在"
    # 尝试删除光鸭端对应的离线任务 (锁外执行网络 IO，避免阻塞并发状态读写)
    cid = t.get("cloudTaskId")
    if cid:
        gy_cloud_task_delete(cid)
    for n in t.get("nas", []):
        nid = n.get("nasTaskId")
        if nid:
            gy_transfer_delete(nid)
    log(f"已手动删除任务: {task_key} ({t.get('label')})")
    return True, f"已删除任务 {t.get('label')}"

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("search"); p.add_argument("title"); p.set_defaults(fn=cmd_search)
    p = sub.add_parser("add"); p.add_argument("title"); p.add_argument("--allow1080", action="store_true"); p.add_argument("--exact-title", default=""); p.add_argument("--magnet", default=""); p.add_argument("--infohash", default=""); p.set_defaults(fn=cmd_add)
    p = sub.add_parser("addshow"); p.add_argument("name"); p.add_argument("--last", default=""); p.set_defaults(fn=cmd_addshow)
    p = sub.add_parser("rmshow"); p.add_argument("name"); p.set_defaults(fn=cmd_rmshow)
    p = sub.add_parser("shows"); p.set_defaults(fn=cmd_shows)
    p = sub.add_parser("status"); p.set_defaults(fn=cmd_status)
    p = sub.add_parser("run"); p.add_argument("--dry", action="store_true"); p.add_argument("--search-only", action="store_true"); p.add_argument("--force", action="store_true"); p.set_defaults(fn=cmd_run)
    p = sub.add_parser("poll"); p.set_defaults(fn=cmd_poll)
    p = sub.add_parser("sub"); p.add_argument("file"); p.set_defaults(fn=cmd_sub)
    args = ap.parse_args()
    if args.cmd in ("run", "poll"):
        lock_file = "/tmp/gy_autodl.lock" if os.path.isdir("/tmp") else os.path.join(DATA, "autodl.lock")
        lock = None
        try:
            lock = open(lock_file, "w")
            if fcntl:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except Exception:
            if lock:
                try: lock.close()
                except Exception: pass
            log("已有 run/poll 在执行, 跳过"); return
        try:
            args.fn(args)
        finally:
            if lock:
                try:
                    if fcntl: fcntl.flock(lock, fcntl.LOCK_UN)
                    lock.close()
                except Exception:
                    pass
    else:
        args.fn(args)

if __name__ == "__main__":
    main()
