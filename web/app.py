#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""gy_autodl Web 控制台 — 登记追剧/电影, 查看任务进度, 手动操作。
依赖 gy_autodl.py (上一级目录), 复用其 Jackett/光鸭/字幕链路。
端口 8770, 仅监听局域网。"""
import json, os, re, sys, time, threading, subprocess, traceback, glob, socket
import urllib.request, urllib.parse, urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, BASE)
# fpk 安装时用户数据在 TRIM_PKGVAR, 脚本模式在代码目录
_VAR = os.environ.get("TRIM_PKGVAR", "")
DATA = _VAR if (_VAR and os.path.isdir(_VAR)) else BASE
import gy_autodl as g  # noqa: E402

CONFIG_KEYS = ["batch_size", "batch_interval_hours", "backfill_enabled",
               "auto_download_new", "max_submit_per_run", "wanted_quality",
               "search_interval_hours",
               # 路径设置
               "media_root", "cloud_root",
               # 资源筛选偏好
               "quality_fallback", "prefer_format", "allow_format",
               "size_min_gb", "size_max_gb", "prefer_codec", "prefer_source", "hdr_prefer",
               "wanted_lang",
               # 字幕源与抓取偏好
               "sub_prefer_lang", "sub_prefer_format", "sub_sources",
               "zmk_enabled", "zmk_url", "zmk_cookie", "subhd_email", "subhd_password",
               # 服务与依赖配置
               "jackett_url", "jackett_apikey", "jackett_config"]

WEB_DIR = os.path.dirname(os.path.abspath(__file__))
PORT = 8770
WISH_F = os.path.join(DATA, "wishlist.json")   # {key: {name,kind,added,note}}

# ----------------- 后台搜索任务管理 (避免浏览器关闭/断连导致搜索失效) -----------------
_SEARCH_LOCK = threading.Lock()
_IN_FLIGHT_ADDS = {}  # {dedup_key: timestamp}
_IN_FLIGHT_LOCK = threading.Lock()
_SEARCH_TASK = {
    "id": 0,
    "q": "",
    "status": "idle",  # idle | running | done | error
    "start_time": 0,
    "finish_time": 0,
    "data": None,
    "error": None
}

def _bg_search_worker(task_id, q_orig):
    global _SEARCH_TASK
    try:
        q = q_orig
        orig = q
        trans, meta = g.cn2en(q)
        if trans != q: q = trans
        kind = "tv" if g.is_tv_query(q) else "movie"
        cat = 5000 if kind == "tv" else 2000
        results = g.jackett_search(q, category=cat)
        pick = g.best_for_episode if kind == "tv" else g.best_for_movie
        # 2160p 去重列表 + 推荐
        q4k = []
        for r in results:
            p = g.parse_title(r["title"])
            if p["quality"] == "2160p" and not p["bad"]:
                r["_p"] = p; q4k.append(r)
        q4k.sort(key=g.rank_key)
        seen, uniq = set(), []
        for r in q4k:
            sig = re.sub(r"[^a-z0-9]", "", r["title"].lower())[:35]
            if sig in seen: continue
            seen.add(sig); uniq.append(r)
        items = [{"title": r["title"], "seeders": r["seeders"], "size": r["size"],
                  "size_gb": round(r["size"] / (g.MB * 1024), 1), "idx": r["idx"],
                  "magnet_url": r.get("magnet") or r.get("link") or "",
                  "has_magnet": bool(r.get("magnet")),
                  "infohash": r.get("infohash") or "",
                  "hdr": bool(r.get("_p", {}).get("hdr")),
                  "codec": r.get("_p", {}).get("codec") or "",
                  "quality": r.get("_p", {}).get("quality") or "2160p",
                  "langs": sorted(r["_p"].get("langs") or [])}
                 for r in uniq[:25]]
        best = pick(results, g.CFG["wanted_quality"]) if kind == "movie" else \
            (pick(results, int(re.search(r"S(\d+)E(\d+)", q, re.I).group(1)),
                  int(re.search(r"S(\d+)E(\d+)", q, re.I).group(2)),
                  g.CFG["wanted_quality"]) if re.search(r"S(\d+)E(\d+)", q, re.I) else None)
        lo = sorted([r for r in results if g.parse_title(r["title"])["quality"] == "1080p" and not g.parse_title(r["title"])["bad"]],
                    key=lambda r: -r["seeders"])[:15]
        lo_items = [{"title": r["title"], "seeders": r["seeders"], "size": r["size"],
                     "size_gb": round(r["size"] / (g.MB * 1024), 1), "idx": r["idx"],
                     "magnet_url": r.get("magnet") or r.get("link") or "",
                     "has_magnet": bool(r.get("magnet")),
                     "infohash": r.get("infohash") or "",
                     "hdr": bool(g.parse_title(r["title"]).get("hdr")),
                     "codec": g.parse_title(r["title"]).get("codec") or "",
                     "quality": "1080p",
                     "langs": sorted(g.parse_title(r["title"]).get("langs") or [])} for r in lo]

        payload = {
            "kind": kind, "total": len(results), "q4k": items,
            "has_4k": bool(items),
            "best": best["title"] if best else None,
            "best_magnet": (best.get("magnet") or best.get("link") or "") if best else None,
            "best_infohash": (best.get("infohash") or "") if best else None,
            "lo1080": lo_items, "recognized": trans if trans != orig else None, "orig": orig,
            "meta": meta
        }
        with _SEARCH_LOCK:
            if _SEARCH_TASK["id"] == task_id:
                _SEARCH_TASK["status"] = "done"
                _SEARCH_TASK["finish_time"] = time.time()
                _SEARCH_TASK["data"] = payload
    except Exception as ex:
        traceback.print_exc()
        with _SEARCH_LOCK:
            if _SEARCH_TASK["id"] == task_id:
                _SEARCH_TASK["status"] = "error"
                _SEARCH_TASK["finish_time"] = time.time()
                _SEARCH_TASK["error"] = str(ex)

def start_search_task(q):
    global _SEARCH_TASK
    q = q.strip()
    with _SEARCH_LOCK:
        # 如果当前相同的词正在搜索中或刚搜索完(<5分钟)，直接复用
        now = time.time()
        if _SEARCH_TASK["q"] == q and _SEARCH_TASK["status"] == "running":
            return dict(_SEARCH_TASK)
        if _SEARCH_TASK["q"] == q and _SEARCH_TASK["status"] == "done" and (now - _SEARCH_TASK["finish_time"] < 300):
            return dict(_SEARCH_TASK)

        new_id = _SEARCH_TASK["id"] + 1
        _SEARCH_TASK = {
            "id": new_id,
            "q": q,
            "status": "running",
            "start_time": now,
            "finish_time": 0,
            "data": None,
            "error": None
        }
    t = threading.Thread(target=_bg_search_worker, args=(new_id, q), daemon=True)
    t.start()
    return dict(_SEARCH_TASK)

def get_search_task_status():
    with _SEARCH_LOCK:
        d = dict(_SEARCH_TASK)
        if d.get("data"):
            d["data"] = dict(d["data"])
        return d

_HEALTH_CACHE = {"time": 0, "data": None}
_HEALTH_LOCK = threading.Lock()

def check_service_health():
    global _HEALTH_CACHE
    now = time.time()
    with _HEALTH_LOCK:
        if _HEALTH_CACHE["data"] and (now - _HEALTH_CACHE["time"] < 6):
            return _HEALTH_CACHE["data"]

    try:
        g.CFG.update(g.load_json(g.CFG_F, {}))
    except Exception:
        pass

    gy_ok, gy_msg = False, "未连接"
    try:
        gy_url = g.gy_base_url() + "/api/user"
        d = g.http_json(gy_url, timeout=3)
        if d.get("is_logged_in") is not False and not d.get("error"):
            gy_ok, gy_msg = True, "正常"
        else:
            gy_msg = "未登录(需扫码)"
    except Exception as e:
        err_s = str(e)
        if any(w in err_s for w in ("无效token", "117", "401", "未登录")):
            gy_msg = "登录态失效(需扫码)"
        elif "HTTP 500" in err_s:
            gy_msg = "服务异常(500)"
        else:
            gy_msg = "未连接"

    jt_ok, jt_msg = False, "未连接"
    jt_url = g.jt_base_url()

    # 优先尝试使用 Jackett APIKey 探测官方 Torznab 协议 caps 端点 (不依赖 Cookie，最精准且高效)
    key = (g.CFG.get("jackett_apikey") or "").strip()
    if not key:
        try:
            key = g.jt_key()
        except Exception:
            pass

    # 1. 如果有 APIKey，探测官方 Torznab caps 规范接口
    if key:
        test_url = f"{jt_url}/api/v2.0/indexers/all/results/torznab/api?apikey={urllib.parse.quote(key)}&t=caps"
        try:
            req = urllib.request.Request(test_url, headers={"User-Agent": "autodl/health"})
            with urllib.request.urlopen(req, timeout=4) as r:
                body = r.read().decode("utf-8", "ignore")
                if "<caps" in body:
                    jt_ok, jt_msg = True, "正常"
                elif "Invalid API Key" in body or "<error code=" in body:
                    jt_ok, jt_msg = False, "APIKey错误"
                elif r.status in (200, 204):
                    jt_ok, jt_msg = True, "正常"
        except urllib.error.HTTPError as he:
            if he.code == 401:
                jt_ok, jt_msg = False, "APIKey错误"
            else:
                try:
                    err_b = he.read().decode("utf-8", "ignore")
                    if "Invalid API Key" in err_b:
                        jt_ok, jt_msg = False, "APIKey错误"
                    elif he.code == 400 and "Cookies required" in err_b:
                        jt_ok, jt_msg = True, "正常"
                except Exception:
                    pass
        except Exception:
            pass

    # 2. 如果无 APIKey 或 API 探测未果，使用备用端点与 Web / 端口探测
    if not jt_ok and jt_msg != "APIKey错误":
        candidates = [
            f"{jt_url}/api/v2.0/indexers/all/results/torznab/api?t=caps",
            f"{jt_url}/api/v2.0/server/config",
            f"{jt_url}/UI/Dashboard",
            jt_url
        ]
        for test_url in candidates:
            try:
                req = urllib.request.Request(test_url, headers={"User-Agent": "autodl/health"})
                with urllib.request.urlopen(req, timeout=4) as r:
                    if r.status in (200, 204, 301, 302, 303, 307, 308):
                        jt_ok, jt_msg = True, "正常"
                        break
            except urllib.error.HTTPError as he:
                if he.code in (200, 204, 301, 302, 303, 307, 308, 401, 403):
                    jt_ok, jt_msg = True, "正常"
                    break
                try:
                    err_b = he.read().decode("utf-8", "ignore")
                    # Jackett Kestrel 框架在无 Cookie 访问时的标准响应即为 400 Cookies required
                    if he.code == 400 and "Cookies required" in err_b:
                        jt_ok, jt_msg = True, "正常"
                        break
                except Exception:
                    pass
            except Exception:
                pass

    # 3. 兜底探测：TCP Socket 端口在线检测
    if not jt_ok and jt_msg != "APIKey错误":
        try:
            p = urllib.parse.urlsplit(jt_url)
            host = p.hostname or "127.0.0.1"
            port = p.port or 9117
            with socket.create_connection((host, port), timeout=2):
                jt_ok, jt_msg = True, "正常"
        except Exception:
            pass

    status = "normal" if (gy_ok and jt_ok) else "retry"
    summary = "Jackett & 云盘心跳正常" if (gy_ok and jt_ok) else "服务重试中..."
    if not jt_ok and gy_ok:
        summary = f"Jackett 连接异常: {jt_msg}"
    elif jt_ok and not gy_ok:
        summary = f"云盘连接异常: {gy_msg}"
    elif not jt_ok and not gy_ok:
        summary = "Jackett 与云盘均未连接"

    space_info = "空间充裕"
    try:
        import shutil
        mr = g.CFG.get("media_root")
        if mr and os.path.exists(mr):
            total, used, free = shutil.disk_usage(mr)
            free_gb = round(free / (1024**3), 1)
            space_info = f"剩余 {free_gb} GB"
    except Exception:
        pass

    data = {
        "ok": gy_ok and jt_ok,
        "status": status,
        "summary": summary,
        "storage": space_info,
        "guangya": {"ok": gy_ok, "msg": gy_msg},
        "jackett": {"ok": jt_ok, "msg": jt_msg},
        "daemon": {"ok": True, "msg": "运行中"},
        "time": now
    }
    with _HEALTH_LOCK:
        _HEALTH_CACHE = {"time": now, "data": data}
    return data

def get_root_volumes():
    vols = []
    if sys.platform == "win32":
        import string
        from ctypes import windll
        try:
            bitmask = windll.kernel32.GetLogicalDrives()
            for letter in string.ascii_uppercase:
                if bitmask & 1:
                    p = f"{letter}:\\"
                    vols.append({"name": f"{letter}: 盘", "path": p})
                bitmask >>= 1
        except Exception:
            vols.append({"name": "C: 盘", "path": "C:\\"})
    else:
        # 飞牛 NAS / Linux 常见挂载卷
        candidates = sorted(glob.glob("/vol*") + glob.glob("/volume*"))
        for c in candidates:
            if os.path.isdir(c) and not os.path.basename(c).startswith("."):
                name = os.path.basename(c)
                vols.append({"name": f"存储空间 ({name})", "path": c})
        for m in ["/mnt", "/media", "/data", "/home"]:
            if os.path.isdir(m):
                vols.append({"name": m, "path": m})
        if not vols:
            vols.append({"name": "系统根目录 (/)", "path": "/"})
    return vols

def list_directories(req_path=""):
    req_path = (req_path or "").strip()
    curr_mr = (g.CFG.get("media_root") or "").strip()

    # 默认路径：优先当前配置的 media_root 或其父目录
    if not req_path:
        if curr_mr and os.path.isdir(curr_mr):
            req_path = os.path.abspath(curr_mr)
        elif curr_mr and os.path.isdir(os.path.dirname(curr_mr)):
            req_path = os.path.abspath(os.path.dirname(curr_mr))
        else:
            vols = get_root_volumes()
            req_path = vols[0]["path"] if vols else ("/" if sys.platform != "win32" else "C:\\")

    req_path = os.path.abspath(req_path)
    if not os.path.exists(req_path):
        return {
            "ok": False,
            "error": f"路径不存在: {req_path}",
            "current": req_path.replace("\\", "/") if sys.platform != "win32" else req_path,
            "dirs": [],
            "vols": get_root_volumes(),
            "configured": curr_mr
        }

    if not os.path.isdir(req_path):
        req_path = os.path.dirname(req_path)

    parent = os.path.dirname(req_path)
    if parent == req_path:
        parent = None

    dirs = []
    IGNORED = {
        "@appdata", "@eadir", "@snapshot", "@tmp", "lost+found",
        "proc", "sys", "dev", "run", "$recycle.bin", "system volume information"
    }

    try:
        with os.scandir(req_path) as it:
            for entry in it:
                try:
                    if entry.name.startswith("."):
                        continue
                    if entry.name.lower() in IGNORED:
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        p = entry.path.replace("\\", "/") if sys.platform != "win32" else entry.path
                        dirs.append({"name": entry.name, "path": p})
                except (PermissionError, OSError):
                    continue
    except PermissionError:
        return {
            "ok": False,
            "error": f"无权限访问: {req_path}",
            "current": req_path.replace("\\", "/") if sys.platform != "win32" else req_path,
            "parent": (parent.replace("\\", "/") if sys.platform != "win32" else parent) if parent else None,
            "dirs": [],
            "vols": get_root_volumes(),
            "configured": curr_mr
        }
    except Exception as e:
        return {
            "ok": False,
            "error": str(e),
            "current": req_path.replace("\\", "/") if sys.platform != "win32" else req_path,
            "parent": (parent.replace("\\", "/") if sys.platform != "win32" else parent) if parent else None,
            "dirs": [],
            "vols": get_root_volumes(),
            "configured": curr_mr
        }

    dirs.sort(key=lambda x: x["name"].lower())

    norm_current = req_path.replace("\\", "/") if sys.platform != "win32" else req_path
    norm_parent = (parent.replace("\\", "/") if sys.platform != "win32" else parent) if parent else None

    return {
        "ok": True,
        "current": norm_current,
        "parent": norm_parent,
        "dirs": dirs,
        "vols": get_root_volumes(),
        "configured": curr_mr
    }

def create_directory(parent, name):
    parent = (parent or "").strip()
    name = (name or "").strip()
    if not parent or not name:
        return {"ok": False, "error": "父路径和文件夹名称不能为空"}
    if "/" in name or "\\" in name or name in (".", ".."):
        return {"ok": False, "error": "文件夹名称不能包含特殊路径字符"}
    target = os.path.join(parent, name)
    if os.path.exists(target):
        return {"ok": False, "error": "该文件夹已存在"}
    try:
        os.makedirs(target, exist_ok=True)
        return {"ok": True, "path": target.replace("\\", "/") if sys.platform != "win32" else target}
    except Exception as e:
        return {"ok": False, "error": f"创建失败: {e}"}

def wishes():
    d = g.load_json(WISH_F, {})
    return d if isinstance(d, dict) else {}

def save_wishes(d):
    with g.file_lock("wish"):
        g.save_json(WISH_F, d)

def run_script(args, timeout=300):
    """跑 gy_autodl.py 子命令, 返回 (rc, output)"""
    r = subprocess.run([sys.executable, os.path.join(BASE, "gy_autodl.py")] + args,
                       capture_output=True, timeout=timeout, cwd=BASE)
    out = (r.stdout + b"\n" + r.stderr).decode("utf-8", "ignore")
    return r.returncode, out

_BG_CMD_LOCK = threading.Lock()
_RUNNING_BG_CMDS = set()
_JOB_LOG_LOCK = threading.Lock()

def async_run(args, tag):
    """后台线程跑脚本(搜索/添加可能耗时1-2分钟), 结果写 webjobs.log；对 run/poll 防并发堆叠"""
    cmd_sig = " ".join(args) if (args and args[0] in ("run", "poll")) else None
    if cmd_sig:
        with _BG_CMD_LOCK:
            if cmd_sig in _RUNNING_BG_CMDS:
                return False
            _RUNNING_BG_CMDS.add(cmd_sig)

    def worker():
        try:
            rc, out = run_script(args, timeout=600)
            line = f"{time.strftime('%m-%d %H:%M:%S')}\t{tag}\trc={rc}\t{out[-1500:]}"
        except Exception as e:
            line = f"{time.strftime('%m-%d %H:%M:%S')}\t{tag}\tERROR\t{e}"
        finally:
            if cmd_sig:
                with _BG_CMD_LOCK:
                    _RUNNING_BG_CMDS.discard(cmd_sig)
        try:
            job_log = os.path.join(DATA, "logs", "webjobs.log")
            with _JOB_LOG_LOCK:
                os.makedirs(os.path.dirname(job_log), exist_ok=True)
                g.rotate_log_if_needed(job_log)
                with open(job_log, "a", encoding="utf-8") as f:
                    f.write(line + "\n" + ("-" * 60) + "\n")
        except Exception:
            pass

    threading.Thread(target=worker, daemon=True).start()
    return True

_LAST_LOGIN_CHECK = 0
_LAST_LOGIN_RESULT = False
_LOGIN_CHECK_LOCK = threading.Lock()

def check_login_cached():
    global _LAST_LOGIN_CHECK, _LAST_LOGIN_RESULT
    now = time.time()
    with _LOGIN_CHECK_LOCK:
        if now - _LAST_LOGIN_CHECK < 5:
            return _LAST_LOGIN_RESULT
    res = g.gy_is_logged_in()
    with _LOGIN_CHECK_LOCK:
        _LAST_LOGIN_CHECK = time.time()
        _LAST_LOGIN_RESULT = res
    return res

_SANITIZE_LOCK = threading.Lock()
_LAST_AUTO_RETRY = 0

def sanitize_waiting():
    """若云盘已登录，线程/进程安全地将历史残留的'未登录/登录态已失效'状态净化为重试态，并节流触发后台提交"""
    global _LAST_AUTO_RETRY
    st_peek = g.state()
    wt_peek = st_peek.get("waiting", {})
    if not wt_peek:
        return st_peek
    has_auth_err = False
    for v in wt_peek.values():
        if isinstance(v, str) and any(w in v for w in ("未登录", "登录态已失效")):
            has_auth_err = True; break
        elif isinstance(v, dict) and any(isinstance( m, str) and any(w in m for w in ("未登录", "登录态已失效")) for m in v.values()):
            has_auth_err = True; break
    if not has_auth_err or not check_login_cached():
        return st_peek

    with _SANITIZE_LOCK:
        def _clean(st):
            wt = st.get("waiting", {})
            changed = False
            for k, v in list(wt.items()):
                if isinstance(v, str):
                    if any(w in v for w in ("未登录", "登录态已失效")):
                        wt[k] = "登录已恢复，等待后台提交..."
                        changed = True
                elif isinstance(v, dict):
                    for ep, msg in list(v.items()):
                        if isinstance(msg, str) and any(w in msg for w in ("未登录", "登录态已失效")):
                            v[ep] = "登录已恢复，等待后台提交..."
                            changed = True
            return st, changed

        st_updated, did_change = g.mutate_state(_clean)
        now = time.time()
        if did_change and (now - _LAST_AUTO_RETRY > 20):
            _LAST_AUTO_RETRY = now
            async_run(["run", "--force"], "auto retry waiting after login restored")
        return st_updated

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def _json(self, code, obj):
        b = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass

    def _body(self):
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            n = 0
        if n <= 0:
            return {}
        if n > 2 * 1024 * 1024:
            raise ValueError("请求体过大")
        raw = self.rfile.read(n)
        if not raw:
            return {}
        data = json.loads(raw.decode("utf-8", "replace"))
        if not isinstance(data, dict):
            raise ValueError("JSON 根节点须为对象")
        return data

    # ---------- API ----------
    def do_GET(self):
        try:
            parsed_url = urllib.parse.urlparse(self.path)
            route = parsed_url.path
            if route == "/" or route.startswith("/index"):
                return self._file("index.html", "text/html; charset=utf-8")
            if route == "/api/wishes":
                st = sanitize_waiting()
                wl = wishes()
                # 补充每条心愿的进行中任务信息与等待状态 (支持中英双语电影别名精确关联)
                for k, w in wl.items():
                    w["tasks"] = [{"label": t["label"], "stage": t["stage"]}
                                  for t in st["tasks"].values()
                                  if (t.get("kind") == "tv" and g.show_key(t.get("show") or "") == k)
                                  or (t.get("kind") == "movie" and (
                                      g._match_movie_wish(t, k, w)
                                      or k in g.show_key(t.get("label") or "")
                                      or g.show_key(t.get("label") or "") in k
                                  ))]
                    if k in st.get("waiting", {}):
                        w["waiting_note"] = st["waiting"][k]
                return self._json(200, wl)
            if route == "/api/shows":
                return self._json(200, g.shows())
            if route == "/api/config":
                st = g.state()
                due, why = g.search_due(st)
                d = {k: g.CFG.get(k) for k in CONFIG_KEYS}
                d["_search_due"] = due
                d["_search_note"] = why
                d["_last_search"] = st.get("last_search")
                return self._json(200, d)
            if route == "/api/waiting":
                st = sanitize_waiting()
                return self._json(200, st.get("waiting", {}))
            if route == "/api/tasks":
                st = g.state()
                tasks = []
                trs = g.gy_transfers() if any(t.get("stage") == "nas" for t in st.get("tasks", {}).values()) else {}
                for k, t in st["tasks"].items():
                    e = {"key": k, "label": t.get("label"), "stage": t.get("stage"),
                         "kind": t.get("kind"), "added": t.get("added"), "done_at": t.get("done_at"),
                         "hash": t.get("hash"), "idx": t.get("idx"), "error": t.get("error")}
                    if t.get("stage") == "nas":
                        nas_list = []
                        for x in t.get("nas", []):
                            tr = trs.get(str(x.get("nasTaskId")), {})
                            pct = 100 if x.get("pre_done") else tr.get("percent")
                            sp = tr.get("speed") or tr.get("downloadSpeed") or tr.get("rate")
                            sp_str = ""
                            if sp:
                                try:
                                    sp_val = float(sp)
                                    if sp_val > 1024 * 1024:
                                        sp_str = f"{round(sp_val / (1024 * 1024), 1)} MB/s"
                                    elif sp_val > 1024:
                                        sp_str = f"{round(sp_val / 1024, 1)} KB/s"
                                    elif sp_val > 0:
                                        sp_str = f"{int(sp_val)} B/s"
                                except Exception:
                                    sp_str = str(sp)
                            nas_list.append({
                                "file": os.path.basename(x.get("file") or ""),
                                "percent": pct,
                                "speed": sp_str
                            })
                        e["nas"] = nas_list
                    tasks.append(e)
                tasks.sort(key=lambda x: -(x.get("added") or 0))
                return self._json(200, tasks)
            if route == "/api/events":
                try:
                    with open(g.EV, encoding="utf-8", errors="replace") as f:
                        return self._json(200, f.readlines()[-40:])
                except Exception:
                    return self._json(200, [])
            if route == "/api/logs":
                # /api/logs?src=events|run|cron|web&lines=200
                qs = urllib.parse.parse_qs(parsed_url.query)
                src = (qs.get("src", ["events"])[0] or "events").lower()
                try:
                    lines = max(10, min(2000, int(qs.get("lines", ["200"])[0])))
                except ValueError:
                    lines = 200
                files = {
                    "events": g.EV,
                    "run": g.LOG,
                    "cron": os.path.join(g.DATA, "logs", "cron.log"),
                    "web": os.path.join(g.DATA, "logs", "webjobs.log"),
                }
                path = files.get(src)
                if not path:
                    return self._json(400, {"error": f"unknown src: {src}"})
                try:
                    with open(path, encoding="utf-8", errors="replace") as f:
                        tail = f.readlines()[-lines:]
                    return self._json(200, {"src": src, "lines": len(tail),
                                            "file": path, "tail": [l.rstrip("\n") for l in tail]})
                except FileNotFoundError:
                    return self._json(200, {"src": src, "lines": 0, "file": path, "tail": []})
                except Exception as ex:
                    return self._json(200, {"src": src, "lines": 0, "file": path,
                                            "tail": [], "error": str(ex)})
            if route == "/api/search/status":
                return self._json(200, get_search_task_status())
            if route == "/api/health":
                return self._json(200, check_service_health())
            if route == "/api/status":
                st = g.state()
                health = check_service_health()
                active_cnt = sum(1 for t in st.get("tasks", {}).values() if t.get("stage") in ("cloud", "nas"))
                return self._json(200, {
                    "ok": True,
                    "health": health,
                    "active_tasks": active_cnt,
                    "waiting_count": len(st.get("waiting", {})),
                    "shows_count": len(g.shows()),
                })
            if route == "/api/fs/dirs":
                qs = urllib.parse.parse_qs(parsed_url.query)
                req_path = (qs.get("path", [""])[0] or "").strip()
                return self._json(200, list_directories(req_path))
            if route == "/api/search":
                qs = urllib.parse.parse_qs(parsed_url.query)
                q = (qs.get("q", [""])[0] or "").strip()
                if not q:
                    return self._json(400, {"error": "empty query"})
                t = start_search_task(q)
                return self._json(200, t)
            return self._json(404, {"error": "not found"})
        except Exception as e:
            traceback.print_exc()
            return self._json(500, {"error": str(e)})

    def do_POST(self):
        try:
            route = urllib.parse.urlparse(self.path).path
            try:
                body = self._body()
            except (ValueError, json.JSONDecodeError) as be:
                return self._json(400, {"error": f"无效请求数据: {be}"})
            if route == "/api/wish":          # 登记心愿
                name = (body.get("name") or "").strip()
                kind = body.get("kind") or "auto"
                if not name: return self._json(400, {"error": "名称不能为空"})
                key = g.show_key(name)
                def _add_wish(wl):
                    if key in wl:
                        return False, False
                    wl[key] = {"name": name, "kind": kind, "added": time.time(),
                               "note": body.get("note") or ""}
                    return True, True
                added = g.mutate_wishes(_add_wish)
                if not added:
                    return self._json(400, {"error": "已在清单中"})
                return self._json(200, {"ok": True, "key": key})
            elif route == "/api/wish/delete":
                target_k = body.get("key")
                g.mutate_wishes(lambda wl: (True, wl.pop(target_k, None) is not None))
                return self._json(200, {"ok": True})
            elif route == "/api/addshow":     # 登记追剧
                sh_name = (body.get("name") or "").strip()
                if not sh_name:
                    return self._json(400, {"error": "剧名不能为空"})
                args = ["addshow", sh_name]
                if body.get("last"): args += ["--last", str(body["last"]).strip()]
                rc, out = run_script(args)
                if rc != 0:
                    return self._json(400, {"error": out.strip() or "登记追剧失败", "rc": rc})
                return self._json(200, {"rc": rc, "out": out.strip()})
            elif route == "/api/add":         # 立即下载(单集/电影)
                name = (body.get("name") or "").strip()
                if not name:
                    return self._json(400, {"error": "下载名称不能为空"})
                magnet = body.get("magnet") or ""
                infohash = (body.get("infohash") or "").upper()
                exact_title = body.get("exact_title") or ""

                # 1. 内存级防重锁：30 秒内相同的 hash / 精确标题 / 搜索词禁止重复触发后台子进程
                dedup_key = (infohash or exact_title or name).strip().lower()
                now = time.time()
                with _IN_FLIGHT_LOCK:
                    # 清理超期 key
                    for k in list(_IN_FLIGHT_ADDS.keys()):
                        if now - _IN_FLIGHT_ADDS[k] > 60:
                            _IN_FLIGHT_ADDS.pop(k, None)
                    if dedup_key and dedup_key in _IN_FLIGHT_ADDS and (now - _IN_FLIGHT_ADDS[dedup_key] < 30):
                        return self._json(200, {"ok": True, "msg": "该资源已在提交推进中，请勿重复点击", "repeated": True})
                    if dedup_key:
                        _IN_FLIGHT_ADDS[dedup_key] = now

                # 2. 状态库进行中任务校验：若已有相同 hash 或标题处于 cloud / nas 阶段，直接拦截
                try:
                    st = g.state()
                    active_tasks = [t for t in st.get("tasks", {}).values() if t.get("stage") in ("cloud", "nas")]
                    for t in active_tasks:
                        t_hash = (t.get("hash") or "").upper()
                        t_lbl = (t.get("label") or "").lower()
                        if (infohash and t_hash == infohash) or (exact_title and exact_title.lower() in t_lbl):
                            return self._json(200, {"ok": True, "msg": "该资源已在进行中队列中", "repeated": True})
                except Exception:
                    pass

                cmd = ["add", name]
                if body.get("allow1080"):
                    cmd.append("--allow1080")
                if exact_title:
                    cmd.extend(["--exact-title", exact_title])
                if magnet:
                    cmd.extend(["--magnet", magnet])
                if infohash:
                    cmd.extend(["--infohash", infohash])
                async_run(cmd, f"add {name}")
                return self._json(200, {"ok": True, "msg": "已提交后台下载"})
            elif route == "/api/search":
                q = (body.get("q") or "").strip()
                if not q: return self._json(400, {"error": "empty"})
                t = start_search_task(q)
                return self._json(200, t)
            elif route == "/api/config":      # 保存下载节奏设置(用已读的 body)
                updates = {}
                for k, v in body.items():
                    if k not in CONFIG_KEYS: continue
                    if k in ("batch_size", "max_submit_per_run"):
                        v = max(1, min(20, int(v)))
                    elif k in ("batch_interval_hours", "search_interval_hours"):
                        v = max(0.0, min(720.0, float(v)))
                    elif k in ("backfill_enabled", "auto_download_new", "hdr_prefer"):
                        v = bool(v)
                    elif k in ("size_min_gb", "size_max_gb"):
                        v = max(0.0, min(2000.0, float(v)))
                    elif k in ("quality_fallback", "prefer_format", "allow_format",
                               "prefer_codec", "prefer_source"):
                        # 前端传逗号分隔字符串或数组
                        if isinstance(v, str):
                            v = [x.strip().lower() for x in v.split(",") if x.strip()]
                        else:
                            v = [str(x).strip().lower() for x in (v or []) if str(x).strip()]
                        if k == "quality_fallback":
                            v = [x for x in v if x in ("2160p", "1080p", "other")]
                    elif k in ("media_root", "cloud_root"):
                        v = str(v).strip()
                        if k == "media_root" and v and not v.startswith("/") and not (len(v) > 1 and v[1] == ":"):
                            v = "/" + v
                        if not v: continue
                    elif k == "sub_prefer_lang":
                        v = str(v).strip().lower()
                        if v not in ("bilingual", "chs", "cht"): v = "bilingual"
                    elif k == "sub_prefer_format":
                        v = str(v).strip().lower()
                        if v not in ("ass", "srt"): v = "ass"
                    elif k == "sub_sources":
                        if isinstance(v, str):
                            v = [x.strip().lower() for x in v.split(",") if x.strip()]
                        else:
                            v = [str(x).strip().lower() for x in (v or []) if str(x).strip()]
                        v = [x for x in v if x in ("embedded", "shooter", "zimuku", "subhd")]
                    elif k == "zmk_enabled":
                        v = bool(v)
                    elif k in ("zmk_url", "zmk_cookie", "subhd_email", "subhd_password",
                               "jackett_url", "jackett_apikey", "jackett_config"):
                        v = str(v or "").strip()
                    updates[k] = v
                g.save_cfg(updates)
                global _HEALTH_CACHE
                with _HEALTH_LOCK:
                    _HEALTH_CACHE = {"time": 0, "data": None}
                return self._json(200, {"ok": True, "cfg": {k: g.CFG.get(k) for k in CONFIG_KEYS}})
            elif route == "/api/fs/mkdir":
                parent = (body.get("parent") or "").strip()
                name = (body.get("name") or "").strip()
                res = create_directory(parent, name)
                return self._json(200 if res.get("ok") else 400, res)
            elif route == "/api/task/delete":
                key = (body.get("key") or "").strip()
                if not key: return self._json(400, {"error": "缺少 key"})
                ok, msg = g.delete_task(key)
                return self._json(200 if ok else 400, {"ok": ok, "msg": msg})
            elif route == "/api/rmshow":
                sh_name = (body.get("name") or "").strip()
                if not sh_name: return self._json(400, {"error": "缺少剧名"})
                rc, out = run_script(["rmshow", sh_name])
                return self._json(200, {"rc": rc, "out": out.strip()})
            elif route == "/api/waiting/delete":
                name = (body.get("name") or "").strip()
                if not name:
                    return self._json(400, {"error": "name required"})
                def _del_wt(st):
                    wt = st.get("waiting", {})
                    removed = False
                    if name in wt:
                        wt.pop(name, None)
                        removed = True
                    else:
                        for k in list(wt.keys()):
                            if g.show_key(k) == g.show_key(name):
                                wt.pop(k, None)
                                removed = True
                    return removed
                if g.mutate_state(_del_wt):
                    g.log(f"已从排队中移除: {name}")
                    return self._json(200, {"ok": True, "msg": f"已从排队列表中移除 {name}"})
                return self._json(404, {"error": f"排队项 {name} 不存在"})
            elif route == "/api/waiting/retry":
                name = (body.get("name") or "").strip()
                def _mark_retry(st):
                    wt = st.get("waiting", {})
                    target_key = name if name in wt else next((k for k in wt if g.show_key(k) == g.show_key(name)), None)
                    if target_key:
                        val = wt[target_key]
                        if isinstance(val, dict):
                            for ep in val: val[ep] = "重新提交中..."
                        else:
                            wt[target_key] = "重新提交中..."
                g.mutate_state(_mark_retry)
                async_run(["run", "--force"], f"manual retry waiting: {name or 'all'}")
                return self._json(200, {"ok": True, "msg": f"已触发重新提交 {name or '全部'}".strip()})
            elif route == "/api/run":         # 手动触发主循环
                async_run(["run", "--force"], "manual run")
                return self._json(200, {"ok": True, "msg": "已触发 run (强制搜索)"})
            elif route == "/api/poll":
                async_run(["poll"], "manual poll")
                return self._json(200, {"ok": True, "msg": "已触发 poll"})
            else:
                return self._json(404, {"error": "not found"})
        except Exception as e:
            traceback.print_exc()
            return self._json(500, {"error": str(e)})

    def _file(self, name, ctype):
        safe_name = os.path.basename(name)
        p = os.path.join(WEB_DIR, safe_name)
        with open(p, "rb") as f:
            b = f.read()
        try:
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass

class DaemonThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

if __name__ == "__main__":
    s = socket.socket()
    try:  # 已有实例在跑则退出(cron 保活幂等)
        s.settimeout(2)
        s.connect(("127.0.0.1", PORT)); sys.exit(0)
    except Exception:
        pass
    finally:
        s.close()
    os.makedirs(os.path.join(DATA, "logs"), exist_ok=True)

    # 启动后台推进轮询线程: 存在活跃任务时每 30 秒执行一次 gy_autodl poll; 登录态恢复时自动重试失败项
    def _bg_poll_worker():
        idle_counter = 0
        while True:
            try:
                time.sleep(30)
                st = g.state()
                has_active = any(t.get("stage") in ("cloud", "nas") for t in st.get("tasks", {}).values())
                has_recoverable = g.has_recoverable_waiting(st)
                idle_counter += 1

                # 若存在等待重试的排队项且云盘已登录，触发全量强制推进
                if has_recoverable and check_login_cached():
                    idle_counter = 0
                    sanitize_waiting()
                    run_script(["run", "--force"], timeout=180)
                # 存在活跃任务每 30 秒执行；完全空闲时每 5 分钟 (10 次循环) 执行一次用于常规生命周期维护
                elif has_active or idle_counter >= 10:
                    idle_counter = 0
                    run_script(["poll"], timeout=120)
            except Exception:
                pass
    t_poll = threading.Thread(target=_bg_poll_worker, daemon=True)
    t_poll.start()

    srv = DaemonThreadingHTTPServer(("0.0.0.0", PORT), H)
    print(f"gy_autodl web on :{PORT}", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
