#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
RTSP Viewer: FFmpeg → HLS + hls.js (EARLY STABLE VERSION)
✅ Простая и надёжная архитектура
✅ Без экспериментальных оптимизаций
✅ Python 3.8+ совместимость
"""
import asyncio
import json
import logging
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path
from flask import Flask, render_template_string, request, jsonify, redirect, url_for, abort, send_from_directory, Response

try:
    import psutil
    HAS_PSUTIL = True
except ImportError:
    HAS_PSUTIL = False

CONFIG_FILE = "config.json"
DB_PATH = "rtsp_viewer.db"
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 5000

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s", handlers=[logging.StreamHandler(sys.stdout)])
logger = logging.getLogger(__name__)

# ================= Flask App =================
app = Flask(__name__)

# ================= Global State =================
class State:
    def __init__(self):
        self._lock = threading.RLock()
        self._log_lock = threading.Lock()
        self.cfg = {}
        self.cameras = {}
        self.sets = {}
        self.current_set = ""
        self.gpu_fallback = {}
        self.stream_stats = {}
        self.ffmpeg_logs = {}
        self.codec_cache = {}
        self.async_loop = None
        self.async_thread = None
        self.async_tasks = {}
        self.probe_executor = None

state = State()

# ================= Database =================
class DBManager:
    def __init__(self, path=DB_PATH):
        self._path = path
        self._init()

    def _conn(self):
        c = sqlite3.connect(self._path, check_same_thread=False)
        c.row_factory = sqlite3.Row
        return c

    def _init(self):
        with self._conn() as c:
            c.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)")
            if c.execute("SELECT COUNT(*) FROM settings").fetchone()[0] == 0:
                logger.info("📦 Migration...")
                for f, k in [("config.json","config"), ("cameras.json","cameras"), ("sets.json","sets")]:
                    if Path(f).exists():
                        try:
                            d = json.loads(Path(f).read_text(encoding="utf-8"))
                            c.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (k, json.dumps(d, ensure_ascii=False)))
                        except Exception as e:
                            logger.error(f"Error migrating {f}: {e}")
                logger.info("✅ Migration done.")

    def get(self, key, default=None):
        with self._conn() as c:
            r = c.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            return json.loads(r[0]) if r else default

    def save(self, key, data):
        with self._conn() as c:
            c.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (key, json.dumps(data, ensure_ascii=False)))

db = DBManager()

# ================= Default Config =================
def default_cfg():
    return {
        "server": {"host": "0.0.0.0", "port": 5000},
        "paths": {"cameras_db": DB_PATH, "sets_db": DB_PATH, "hls_cache": "hls_cache"},
        "ffmpeg": {
            "h264": "auto", "mode": "auto",
            "logging": {"level": "warning", "stats_period": 1, "hide_banner": True, "generate_report": False},
            "global": {
                "transport": "tcp", "buffer_mode": "nobuffer", "error_detection": "ignore_err", "threads": 0,
                "probe_timeout": 1.5, "probe_analyze_duration": 500000, "probe_size": 1000000,
                "hls_time": 2, "hls_list_size": 4, "hls_flags": "delete_segments+temp_file+program_date_time"
            },
            "copy": {"note": "Прямой поток"},
            "transcode": {
                "gpu_encoder": "auto", "video_bitrate": "2500k", "video_maxrate": "4000k", "video_bufsize": "8000k",
                "gop_size": 30, "keyint_min": 30, "audio_bitrate": "48k", "pix_fmt": "yuv420p",
                "preset": "ultrafast", "tune": "zerolatency"
            }
        },
        "app": {
            "backoff_max": 30, "stable_runtime_threshold": 60, "gpu_fallback_threshold": 5.0, "cleanup_min_file_size": 512
        },
        "cleanup": {"enabled": True, "interval_seconds": 300, "max_age_hours": 24},
        "performance": {
            "probe_workers": 32, "max_concurrent_streams": 0, "hls_buffer_length": 1.0,
            "sse_interval": 0.8, "enable_hls_worker": True, "log_to_stdout": False
        }
    }

# ================= Core Logic =================
def sanitize_camera(raw):
    if not isinstance(raw, dict): return None
    cid, mu = raw.get("id"), raw.get("main_url")
    if not cid or not isinstance(cid, (str, int)) or not mu or not isinstance(mu, str): return None
    raw_en = raw.get("enabled", True)
    en = raw_en is True or (isinstance(raw_en, str) and raw_en.lower() not in {"false", "0", "no"})
    return {
        "id": str(cid).strip(), "name": str(raw.get("name", f"Camera {cid}")),
        "main_url": str(mu).strip(), "sub_url": str(raw.get("sub_url", mu)).strip(),
        "enabled": bool(en), "comment": str(raw.get("comment", ""))
    }

def reload_state():
    try:
        raw_cfg = db.get("config")
        state.cfg = raw_cfg if raw_cfg else default_cfg()

        # Merge with defaults
        cfg = default_cfg()
        if raw_cfg:
            def merge(base, override):
                for k, v in override.items():
                    if k in base and isinstance(base[k], dict) and isinstance(v, dict):
                        merge(base[k], v)
                    else:
                        base[k] = v
            merge(cfg, raw_cfg)
        state.cfg = cfg

        cams = db.get("cameras", []) or []
        with state._lock:
            state.cameras.clear()
            for c in cams:
                cam = sanitize_camera(c)
                if cam: state.cameras[cam["id"]] = cam

        sets_raw = db.get("sets", {}) or {}
        sets_data = sets_raw.get("sets", {}) if isinstance(sets_raw, dict) else {}
        with state._lock:
            state.sets = sets_data
            ds = sets_raw.get("default_set", "") if isinstance(sets_raw, dict) else ""
            if not ds or ds not in state.sets:
                ds = cfg.get("app", {}).get("default_set", "") or next(iter(state.sets), "")
            state.current_set = ds
    except Exception as e:
        logger.error(f"❌ Reload error: {e}")

def get_cfg():
    with state._lock: return dict(state.cfg)
def get_cameras():
    with state._lock: return list(state.cameras.values())
def get_sets():
    with state._lock: return dict(state.sets)

# ================= Async Backend =================
def start_async():
    perf = state.cfg.get("performance", {})
    state.probe_executor = ThreadPoolExecutor(max_workers=perf.get("probe_workers", 32))
    state.async_loop = asyncio.new_event_loop()
    def run(): asyncio.set_event_loop(state.async_loop); state.async_loop.run_forever()
    state.async_thread = threading.Thread(target=run, daemon=True, name="AsyncLoop")
    state.async_thread.start()

def sync(): asyncio.run_coroutine_threadsafe(_sync(), state.async_loop)

async def _sync():
    current = set(state.async_tasks.keys())
    with state._lock:
        needed, to_start = set(), []
        for cid, cam in state.cameras.items():
            if not cam.get("enabled", True): continue
            main_rid = f"{cid}_main"; sub_rid = f"{cid}_sub"
            needed.add(main_rid); to_start.append((cam["main_url"], main_rid, cid))
            if cam.get("sub_url") and cam.get("sub_url") != cam.get("main_url"):
                needed.add(sub_rid); to_start.append((cam["sub_url"], sub_rid, cid))
        for r in current - needed:
            if r in state.async_tasks:
                state.async_tasks[r].cancel()
                del state.async_tasks[r]
            if r in state.stream_stats: del state.stream_stats[r]
        for u, r, cid in to_start:
            if r not in state.async_tasks or state.async_tasks[r].done():
                state.async_tasks[r] = asyncio.create_task(_worker(u, r, cid))

@lru_cache(maxsize=128)
def _parse_url(url):
    import re
    if m := re.search(r"@(.*?):(\d+)/", url) or re.search(r"@(.*?)(?::(\d+))?$", url):
        return m.group(1), int(m.group(2) or 554)
    return None

async def _check(url, t=1.0):
    if not (p := _parse_url(url)): return False
    try:
        r, w = await asyncio.wait_for(asyncio.open_connection(p[0], p[1]), timeout=t)
        w.close(); await w.wait_closed(); return True
    except:
        return False

def _get_ffmpeg():
    if getattr(sys, "frozen", False):
        p = Path(getattr(sys, "_MEIPASS", ".")) / ("ffmpeg.exe" if os.name == "nt" else "ffmpeg")
        return str(p) if p.exists() else None
    return shutil.which("ffmpeg") or "ffmpeg"

def _get_ffprobe():
    return shutil.which("ffprobe") or _get_ffmpeg()

async def _probe(url):
    fp = _get_ffprobe()
    g = state.cfg.get("ffmpeg", {}).get("global", {})
    if not fp: return "u", "u", "u"
    cmd = [fp, "-v", "error", "-show_entries", "stream=codec_name,profile,pix_fmt", "-of", "json", "-select_streams", "v:0",
           "-analyzeduration", str(g.get("probe_analyze_duration", 500000)), "-probesize", str(g.get("probe_size", 1000000)),
           "-timeout", str(g.get("probe_timeout", 1.5)), url]
    try:
        loop = asyncio.get_running_loop()
        res = await loop.run_in_executor(state.probe_executor, lambda: subprocess.run(cmd, capture_output=True, text=True, timeout=g.get("probe_timeout", 1.5)))
        if res.returncode == 0 and res.stdout:
            s = json.loads(res.stdout).get("streams", [])
            if s: return s[0].get("codec_name","u"), s[0].get("profile","u"), s[0].get("pix_fmt","u")
    except: pass
    return "u", "u", "u"

def _mode(codec, pf, pix):
    return "copy" if codec == "h264" and "yuv420p" in pix else "transcode"

def _detect_gpu():
    try:
        out = subprocess.check_output([_get_ffmpeg(), "-hide_banner", "-encoders"], stderr=subprocess.STDOUT, text=True, timeout=3).lower()
        if "h264_nvenc" in out: return "h264_nvenc", ["-preset","p1","-tune","ll"]
        if "h264_qsv" in out: return "h264_qsv", ["-preset","fast"]
        if "h264_amf" in out: return "h264_amf", ["-usage","ultralowlatency"]
    except: pass
    return "libx264", ["-preset","ultrafast","-tune","zerolatency"]

def _cmd(url, rid, mode):
    c = state.cfg.get("ffmpeg", {}); g = c.get("global", {})
    cmd = [_get_ffmpeg()]
    if c.get("logging", {}).get("hide_banner", True): cmd.append("-hide_banner")
    cmd += ["-loglevel", c.get("logging", {}).get("level", "warning"), "-stats_period", str(c.get("logging", {}).get("stats_period", 1)),
            "-rtsp_transport", g.get("transport", "tcp"), "-fflags", f"{g.get('buffer_mode', 'nobuffer')}+discardcorrupt",
            "-flags", "low_delay", "-err_detect", g.get("error_detection", "ignore_err"), "-threads", str(g.get("threads", 0)), "-i", url]
    if mode == "copy": cmd += ["-c:v", "copy", "-c:a", "copy"]
    else:
        t = c.get("transcode", {}); enc = t.get("gpu_encoder", "auto")
        if enc == "auto": enc, _ = _detect_gpu()
        opts = {"h264_nvenc":["-preset","p1","-tune","ll"],"h264_qsv":["-preset","fast"],"h264_amf":["-usage","ultralowlatency"]}.get(enc, ["-preset",t.get("preset","ultrafast"),"-tune",t.get("tune","zerolatency")])
        cmd += ["-c:v", enc, *opts, "-b:v", t.get("video_bitrate","2500k"), "-maxrate", t.get("video_maxrate","4000k"),
                "-bufsize", t.get("video_bufsize","8000k"), "-g", str(t.get("gop_size",30)), "-keyint_min", str(t.get("keyint_min",30)),
                "-sc_threshold", "0", "-pix_fmt", t.get("pix_fmt","yuv420p"), "-c:a", "aac", "-b:a", t.get("audio_bitrate","48k")]
    d = Path(state.cfg.get("paths", {}).get("hls_cache", "hls_cache")) / "camera" / rid
    cmd += ["-f", "hls", "-hls_time", str(g.get("hls_time", 2)), "-hls_list_size", str(g.get("hls_list_size", 4)),
            "-hls_flags", g.get("hls_flags", "delete_segments+temp_file+program_date_time"),
            "-hls_segment_filename", str(d/"seg_%03d.ts"), str(d/"index.m3u8")]
    return cmd

STATS_PATTERN = re.compile(r"frame=\s*(\d+)\s*fps=\s*([\d.]+)\s*q=\s*([\d.-]+)\s*size=\s*([\d.]+[a-zA-Z]+)\s*time=(\S+)\s*bitrate=([\d.]+[a-zA-Z/]+)")

async def _worker(url, rid, cid):
    try:
        cfg = state.cfg; hd = Path(cfg.get("paths", {}).get("hls_cache", "hls_cache")) / "camera" / rid
        hd.mkdir(parents=True, exist_ok=True)

        with state._lock: state.stream_stats[rid] = {"state": "load", "msg": "Сканирование...", "metrics": {"fps": "--", "bitrate": "--", "time": "00:00:00"}}

        h264_mode = cfg.get("ffmpeg", {}).get("h264", "auto")
        if h264_mode == "true":
            ci = ("h264", "main", "yuv420p")
        elif h264_mode == "non":
            ci = ("u", "u", "u")
        elif rid in state.codec_cache:
            ci = state.codec_cache[rid]
        else:
            ci = await _probe(url) or ("u","u","u")
            state.codec_cache[rid] = ci

        mode = _mode(*ci) if cfg.get("ffmpeg", {}).get("mode", "auto") == "auto" else cfg.get("ffmpeg", {}).get("mode", "auto")
        backoff, max_bo, gpu_att = 1, cfg.get("app", {}).get("backoff_max", 30), False

        while True:
            with state._lock:
                if not state.cameras.get(cid, {}).get("enabled", True): break
                state.stream_stats[rid] = {"state": "load", "msg": "Подключение...", "metrics": state.stream_stats.get(rid, {}).get("metrics", {})}

            cmd = _cmd(url, rid, mode); t0 = time.time()
            try:
                p = await asyncio.create_subprocess_exec(*cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                async def log():
                    buf = b""
                    async for ch in p.stderr:
                        buf += ch
                        while (s := (b"\r" if b"\r" in buf else b"\n")) in buf:
                            line, buf = buf.split(s, 1)
                            if ls := line.decode("utf-8", "ignore").strip():
                                with state._log_lock:
                                    if rid not in state.ffmpeg_logs: state.ffmpeg_logs[rid] = deque(maxlen=500)
                                    state.ffmpeg_logs[rid].append(f"[{time.strftime('%H:%M:%S')}] {ls}")
                                    if len(state.ffmpeg_logs[rid]) > 500: state.ffmpeg_logs[rid].popleft()
                                if m := STATS_PATTERN.search(ls):
                                    with state._lock:
                                        if rid in state.stream_stats:
                                            state.stream_stats[rid]["metrics"] = {"fps": m.group(2), "bitrate": m.group(6), "time": m.group(5)}
                lt = asyncio.create_task(log()); rc = await p.wait(); lt.cancel(); ok = rc == 0
            except OSError: ok = False; rc = -1
            dt = time.time() - t0
            if not ok:
                backoff = max(backoff * 2, 10) if dt < 2.0 else min(backoff + 5, max_bo)
                with state._lock: state.stream_stats[rid] = {"state": "err", "msg": f"Ошибка {rc}", "metrics": {}}
                await asyncio.sleep(backoff); continue
            backoff = 1
            with state._lock: state.stream_stats[rid] = {"state": "ok", "msg": "Поток активен", "metrics": state.stream_stats.get(rid, {}).get("metrics", {})}

            if mode == "transcode" and dt < cfg.get("app", {}).get("gpu_fallback_threshold", 5.0) and not state.gpu_fallback.get(rid) and not gpu_att:
                state.gpu_fallback[rid] = True; gpu_att = True; backoff = 1; await asyncio.sleep(1)
    except asyncio.CancelledError: pass
    except Exception as e:
        logger.error(f"❌ Worker error {rid}: {e}")
        with state._lock: state.stream_stats[rid] = {"state": "err", "msg": str(e), "metrics": {}}
        await asyncio.sleep(10)
    finally:
        with state._lock:
            if rid in state.stream_stats: del state.stream_stats[rid]
            if rid in state.async_tasks: del state.async_tasks[rid]

def _cleanup():
    while True:
        try:
            c = state.cfg; p = Path(c.get("paths", {}).get("hls_cache", "hls_cache"))
            if c.get("cleanup", {}).get("enabled", True) and p.is_dir():
                now, ma = time.time(), c.get("cleanup", {}).get("max_age_hours", 24) * 3600
                for d1 in p.iterdir():
                    if d1.is_dir():
                        for d2 in d1.iterdir():
                            if d2.is_dir():
                                for f in d2.iterdir():
                                    if f.suffix == ".ts" and (now - f.stat().st_mtime) > ma: f.unlink()
                                if not any(d2.iterdir()): d2.rmdir()
        except Exception as e:
            logger.warning(f"⚠️ Cleanup error: {e}")
        time.sleep(c.get("cleanup", {}).get("interval_seconds", 300) if c.get("cleanup", {}).get("enabled", True) else 60)

# ================= Routes =================
@app.route("/")
def idx():
    try:
        sel = request.args.get("set")
        if not sel or sel not in state.sets: sel = next(iter(state.sets), "")
        if not sel:
            return render_template_string(HTML_MAIN, sets={}, cur="", cams=[], max_columns=2, rows=0, miss=[], hc=0, perf={}, ar="16:9")

        sc = state.sets.get(sel, {})
        cols = max(1, int(sc.get("max_columns", 2)))
        rows = int(sc.get("max_rows", 0))
        seen = set()
        uids = [x for x in sc.get("camera_ids", []) if x not in seen and not seen.add(x)]
        cams, miss = [], []
        for c in uids:
            cam = state.cameras.get(c)
            if cam:
                cams.append({"id": cam["id"], "name": cam["name"], "_m": f"{c}_main", "_s": f"{c}_sub", "en": cam["enabled"], "comment": cam.get("comment", "")})
            else:
                miss.append(c)
        hc = 0
        if rows > 0 and (lim := cols * rows) < len(cams):
            hc = len(cams) - lim; cams = cams[:lim]
        return render_template_string(HTML_MAIN, sets=state.sets, cur=sel, cams=cams, max_columns=cols, rows=rows, miss=miss, hc=hc, perf=state.cfg.get("performance", {}), ar=sc.get("aspect_ratio", "16:9"))
    except Exception as e:
        return f"Error: {e}", 500

@app.route("/api/data")
def data():
    return jsonify({"config": state.cfg, "cameras": list(state.cameras.values()), "sets": state.sets})

@app.route("/api/save", methods=["POST"])
def save():
    req = request.get_json()
    if not req: return jsonify({"success": False, "msg": "Empty"}), 400
    k, d = req.get("file"), req.get("data")
    if d is None: return jsonify({"success": False, "msg": "No data"}), 400
    try:
        if k == "config":
            state.cfg = d
            db.save("config", d)
        elif k == "cameras":
            with state._lock:
                state.cameras.clear()
                for c in d:
                    cam = sanitize_camera(c)
                    if cam: state.cameras[cam["id"]] = cam
            db.save("cameras", list(state.cameras.values()))
            sync()
        elif k == "sets":
            if "sets" not in d: return jsonify({"success": False, "msg": "Invalid"}), 400
            for k2, v in d["sets"].items():
                if isinstance(v, dict): v.setdefault("aspect_ratio", "16:9"); v.setdefault("max_rows", 0); v.setdefault("max_columns", 2)
            with state._lock: state.sets = d["sets"]
            db.save("sets", d)
        else:
            return jsonify({"success": False, "msg": "Unknown type"}), 400
        return jsonify({"success": True, "msg": "✅ Saved"})
    except Exception as e:
        return jsonify({"success": False, "msg": str(e)}), 500

@app.route("/api/camera_comment", methods=["POST"])
def comment():
    req = request.get_json()
    cid, txt = req.get("camera_id"), req.get("comment", "")
    if not cid: return jsonify({"success": False, "msg": "No ID"}), 400
    with state._lock:
        cam = state.cameras.get(cid)
        if not cam: return jsonify({"success": False, "msg": "Not found"}), 404
        cam["comment"] = txt
        db.save("cameras", list(state.cameras.values()))
    return jsonify({"success": True, "msg": "✅ Comment saved"})

@app.route("/api/toggle_camera", methods=["POST"])
def toggle():
    req = request.get_json()
    cid, en = req.get("camera_id"), req.get("enabled")
    if not cid or en is None: return jsonify({"success": False}), 400
    with state._lock:
        cam = state.cameras.get(cid)
        if not cam: return jsonify({"success": False, "msg": "Not found"}), 404
        cam["enabled"] = bool(en)
        db.save("cameras", list(state.cameras.values()))
    sync()
    return jsonify({"success": True, "enabled": en})

@app.route("/api/stream_status")
def status():
    def gen():
        yield "retry: 2000\n"
        yield " {}\n\n"
        while True:
            try:
                with state._lock:
                    snap = dict(state.stream_stats)
                yield f" {json.dumps(snap)}\n\n"
            except Exception as e:
                logger.warning(f"SSE stream error: {e}")
                yield " {}\n\n"
            time.sleep(state.cfg.get("performance", {}).get("sse_interval", 0.8))
    return Response(gen(), mimetype="text/event-stream")

@app.route("/api/ffmpeg_logs")
def logs():
    with state._log_lock:
        return jsonify({k: list(v) for k, v in state.ffmpeg_logs.items()})

@app.route("/hls/camera/<rid>/<path:fn>")
def hls(rid, fn):
    s = Path(fn).name
    f = Path(state.cfg.get("paths", {}).get("hls_cache", "hls_cache")) / "camera" / rid / s
    if not f.is_file() or f.stat().st_size < state.cfg.get("app", {}).get("cleanup_min_file_size", 512):
        abort(404)
    return send_from_directory(str(f.parent), s, mimetype="video/mp2t" if s.endswith(".ts") else "application/vnd.apple.mpegurl")

@app.route("/api/dashboard")
def dash():
    if not HAS_PSUTIL:
        return jsonify({"system": {"cpu":0,"ram":0,"disk":0}, "stats":{}, "cameras":[]})
    c, r, d = psutil.cpu_percent(), psutil.virtual_memory().percent, psutil.disk_usage("/").percent
    cams, t, on, off, err = [], 0, 0, 0, 0
    with state._lock:
        for cid, cam in state.cameras.items():
            t += 1
            if not cam.get("enabled", True):
                cams.append({"id":cid,"name":cam["name"],"status":"disabled","fps":0,"bitrate":"0k"}); off+=1; continue
            st = state.stream_stats.get(cid+"_main", {})
            s_state = st.get("state", "unknown")
            if s_state == "ok": on += 1
            elif s_state == "err": err += 1
            else: off += 1
            met = st.get("metrics", {})
            cams.append({"id":cid,"name":cam["name"],"status":s_state,"fps":met.get("fps","--"),"bitrate":met.get("bitrate","--")})
    return jsonify({"system":{"cpu":c,"ram":r,"disk":d},"stats":{"total":t,"online":on,"offline":off,"error":err},"cameras":cams})

@app.route("/settings")
def settings():
    return render_template_string(HTML_SETTINGS)

# ================= HTML Templates =================
HTML_MAIN = """<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>📹 RTSP Viewer</title>
<script src="https://cdn.jsdelivr.net/npm/hls.js@1.5.13"></script>
<style>
:root { --bg: #0b0d10; --text: #e0e3e8; --ok: #22c55e; --err: #ef4444; --load: #f59e0b; --link: #3b82f6; --disabled: #6b7280; }
* { box-sizing: border-box; margin: 0; padding: 0; }
html, body { height: 100%; overflow: hidden; background: var(--bg); color: var(--text); font-family: system-ui, sans-serif; }
.app { display: flex; flex-direction: column; height: 100vh; }
header { position: fixed; top: 0; left: 0; right: 0; z-index: 100; padding: 8px 12px; background: rgba(10,12,16,0.2); backdrop-filter: blur(16px); border-bottom: 1px solid rgba(255,255,255,0.08); display: grid; grid-template-columns: 1fr auto 1fr; align-items: center; transition: transform 0.3s ease, opacity 0.3s ease; transform: translateY(0); }
header.hidden { transform: translateY(-100%); opacity: 0; pointer-events: none; }
header * { opacity: 1 !important; text-shadow: 0 1px 3px rgba(0,0,0,0.85); }
.header-left { justify-self: start; display: flex; align-items: center; gap: 8px; }
.header-center { justify-self: center; font-size: 0.85rem; color: #cbd5e1; font-family: monospace; font-weight: 500; }
.header-right { justify-self: end; display: flex; align-items: center; gap: 8px; }
h1 { font-size: 0.95rem; font-weight: 500; pointer-events: none; }
select { background: #15171c; color: var(--text); border: 1px solid #333; padding: 4px 8px; border-radius: 6px; font-size: 0.75rem; }
.header-menu { position: relative; }
.menu-btn { background: transparent; border: 1px solid rgba(255,255,255,0.2); color: #cbd5e1; font-size: 1.15rem; cursor: pointer; padding: 4px 8px; border-radius: 6px; transition: 0.2s; margin-left: 8px; }
.menu-btn:hover { background: rgba(255,255,255,0.1); color: #fff; border-color: rgba(255,255,255,0.4); }
.menu-dropdown { position: absolute; top: calc(100% + 8px); right: 0; background: #1e293b; border: 1px solid #334155; border-radius: 8px; box-shadow: 0 4px 16px rgba(0,0,0,0.6); padding: 4px; min-width: 140px; display: none; z-index: 1000; }
.menu-dropdown.show { display: block; }
.menu-item { display: block; padding: 8px 12px; color: #e2e8f0; text-decoration: none; font-size: 0.85rem; border-radius: 6px; transition: 0.2s; cursor: pointer; }
.menu-item:hover { background: rgba(255,255,255,0.1); }
.grid-wrapper { flex: 1; display: flex; place-items: center; overflow: hidden; padding: 10px; }
.grid { display: grid; gap: 4px; margin: auto; }
.card { background: #000; border-radius: 6px; overflow: hidden; position: relative; width: 100%; height: 100%; display: flex; align-items: center; justify-content: center; }
.hdr { position: absolute; top: 0; left: 0; right: 0; padding: 6px 10px; display: flex; align-items: center; gap: 8px; justify-content: flex-start; background: linear-gradient(to bottom, rgba(0,0,0,0.8) 0%, rgba(0,0,0,0.4) 70%, transparent 100%); backdrop-filter: blur(4px); z-index: 2; }
.cam-name { font-size: 0.75rem; font-weight: 500; color: #f8fafc; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; letter-spacing: 0.2px; }
.dot { width: 7px; height: 7px; border-radius: 50%; background: var(--load); transition: background 0.3s; flex-shrink: 0; margin-top: -1px; }
.dot.ok { background: var(--ok); } .dot.err { background: var(--err); } .dot.disabled { background: var(--disabled); }
video { width: 100%; height: 100%; object-fit: contain; display: block; }
.wrap { position: relative; width: 100%; height: 100%; display: flex; align-items: center; justify-content: center; }
.ov { position: absolute; top: 50%; left: 50%; transform: translate(-50%, -50%); color: #9ca3af; font-size: 0.75rem; background: rgba(0,0,0,0.65); padding: 6px 12px; border-radius: 4px; z-index: 3; pointer-events: none; white-space: nowrap; text-align: center; box-shadow: 0 2px 8px rgba(0,0,0,0.4); }
.alert { width: 100%; padding: 6px 10px; border-radius: 6px; font-size: 0.75rem; background: rgba(245,158,11,0.15); color: #f59e0b; border: 1px solid rgba(245,158,11,0.25); margin: 10px auto; max-width: 90%; text-align: center; }
#ctx-panel { display: none; position: fixed; background: #111418; border: 1px solid #334155; border-radius: 8px; padding: 10px; z-index: 1000; box-shadow: 0 4px 16px rgba(0,0,0,0.7); min-width: 220px; backdrop-filter: blur(8px); }
.ctx-toggle { width: 100%; padding: 6px; border: 1px solid #475569; background: #1e293b; color: #e0e3e8; border-radius: 4px; cursor: pointer; font-size: 0.85rem; margin-bottom: 6px; transition: 0.2s; }
.ctx-toggle:hover { background: #334155; border-color: #64748b; }
.ctx-toggle.on { background: #059669; border-color: #10b981; color: #fff; } .ctx-toggle.off { background: #dc2626; border-color: #ef4444; color: #fff; }
.ctx-metrics { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 6px; font-size: 0.7rem; color: #cbd5e1; font-family: 'JetBrains Mono', monospace; text-align: center; margin-bottom: 6px; }
.ctx-item { display: flex; flex-direction: column; gap: 2px; background: #0b0d10; padding: 4px; border-radius: 4px; } .ctx-label { color: #64748b; font-size: 0.6rem; }
.ctx-urls { border-top: 1px solid #334155; padding-top: 6px; font-size: 0.65rem; font-family: 'JetBrains Mono', monospace; color: #94a3b8; line-height: 1.5; }
.ctx-url { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: #cbd5e1; cursor: pointer; } .ctx-url:hover { color: #60a5fa; text-decoration: underline; }
#toast-container { position: fixed; top: 70px; right: 20px; z-index: 9999; display: flex; flex-direction: column; gap: 8px; pointer-events: none; }
.toast { padding: 10px 16px; border-radius: 6px; color: #fff; font-size: 0.85rem; box-shadow: 0 4px 12px rgba(0,0,0,0.4); animation: slideIn 0.3s ease; pointer-events: auto; max-width: 320px; }
.toast-ok { background: #059669; } .toast-err { background: #dc2626; } .toast-info { background: #2563eb; }
@keyframes slideIn { from { transform: translateX(100%); opacity: 0; } to { transform: translateX(0); opacity: 1; } }
</style>
</head>
<body><div class="app">
  <header id="mainHeader">
    <div class="header-left"><h1>📹 Мониторинг</h1></div>
    <div class="header-center"><span id="header-time"></span></div>
    <div class="header-right">
      <form id="setForm" onchange="document.getElementById('setForm').submit()"><select name="set" id="setSelect">{% for sid, sdata in sets.items() %}<option value="{{ sid }}" {% if sid == cur %}selected{% endif %}>{{ sdata.name }}</option>{% endfor %}</select></form>
      <div class="header-menu">
        <button class="menu-btn" id="menuBtn">⚙️</button>
        <div class="menu-dropdown" id="menuDropdown"><a href="/settings" class="menu-item">⚙️ Настройки</a><a href="#" class="menu-item" id="helpBtnMenu">❓ Справка</a></div>
      </div>
    </div>
  </header>

  <div class="grid-wrapper"><div class="grid" id="grid">
    {% if not sets %}<div class="alert">📭 Наборы не созданы.</div>
    {% elif hc > 0 %}<div class="alert" style="background:rgba(239,68,68,0.15);color:#ef4444;border-color:rgba(239,68,68,0.3)">⚠️ Скрыто камер: <b>{{ hc }}</b></div>
    {% endif %}{% if miss %}<div class="alert">⚠️ Нет в базе: <b>{{ miss | join(', ') }}</b></div>{% endif %}
  </div></div>

  <div id="ctx-panel">
    <button id="ctx-toggle" class="ctx-toggle">🔴 Отключить</button>
    <div class="ctx-metrics"><div class="ctx-item"><span class="ctx-label">🎥 FPS</span><span id="ctx-fps">--</span></div><div class="ctx-item"><span class="ctx-label">📶 Bitrate</span><span id="ctx-br">--</span></div><div class="ctx-item"><span class="ctx-label">⏱️ Time</span><span id="ctx-time">--</span></div></div>
    <div class="ctx-urls"><span title="Клик для копирования">🔗 Main:</span> <span id="ctx-url-main" class="ctx-url">--</span><span title="Клик для копирования">🔗 Sub:</span> <span id="ctx-url-sub" class="ctx-url">--</span></div>
    <div style="margin-top:10px; padding-top:8px; border-top:1px solid #334155;">
      <textarea id="ctx-comment" style="width:100%; background:#0f172a; border:1px solid #334155; color:#cbd5e1; border-radius:6px; padding:6px; font-size:0.75rem; resize:vertical; min-height:40px; font-family:system-ui;" placeholder="📝 Комментарий..."></textarea>
      <button id="ctx-save-comment" style="margin-top:4px; width:100%; background:#1e293b; border:1px solid #334155; color:#cbd5e1; padding:4px; border-radius:4px; cursor:pointer; font-size:0.7rem;">💾 Сохранить</button>
    </div>
  </div>

  <div id="toast-container"></div>
</div></body>
<script>
const cams = {{ cams|tojson }};
const grid = document.getElementById('grid'); const header = document.getElementById('mainHeader');
const ctxPanel = document.getElementById('ctx-panel'); const ctxToggle = document.getElementById('ctx-toggle');
const MAX_COLS = parseInt("{{ max_columns }}") || 2; const AR_STR = "{{ ar }}";
const perf = {{ perf|tojson }};
window.hlsInstances = {}; const camDOM = {};

const showToast = (msg, type='info') => {
    const c = document.getElementById('toast-container'); if(!c) return;
    const t = document.createElement('div'); t.className = `toast toast-${type}`; t.textContent = msg;
    c.appendChild(t); setTimeout(() => t.remove(), 4000);
};

const buildGrid = () => {
    grid.innerHTML = ''; if (!cams || cams.length === 0 || MAX_COLS < 1) return;
    const wrapper = document.querySelector('.grid-wrapper'); if(!wrapper) return;
    const wr = wrapper.getBoundingClientRect(); const ar = AR_STR.replace(':','/').split('/');
    const denom = parseFloat(ar[1]) || 9; const ratio = (parseFloat(ar[0]) || 16) / (denom === 0 ? 9 : denom);
    const gap = 4; const rows = Math.ceil(cams.length / MAX_COLS);
    const availW = wr.width - 20; const availH = wr.height - 20;
    if (availW <= 0 || availH <= 0) return;
    const maxH_W = (availW - (MAX_COLS - 1) * gap) / (MAX_COLS * ratio); const maxH_H = (availH - (rows - 1) * gap) / rows;
    let cellH = Math.max(10, Math.min(maxH_W, maxH_H)); cellH = Math.floor(cellH);
    const cellW = Math.floor(cellH * ratio);
    grid.style.width = `${MAX_COLS * cellW + (MAX_COLS - 1) * gap}px`; grid.style.height = `${rows * cellH + (rows - 1) * gap}px`;
    grid.style.gridTemplateColumns = `repeat(${MAX_COLS}, ${cellW}px)`; grid.style.gridTemplateRows = `repeat(${rows}, ${cellH}px)`;

    let html = '';
    cams.forEach(c => {
        if (!c) return;
        const subRoute = c._s || c.id;
        const mainRoute = c._m || c.id;
        html += `<div class="card" data-cam-id="${c.id}" data-enabled="${c.en}" data-comment="${c.comment || ''}" data-main-url="/hls/camera/${mainRoute}/index.m3u8" data-sub-url="/hls/camera/${subRoute}/index.m3u8" data-sub-route="${subRoute}" data-main-route="${mainRoute}">
            <div class="hdr"><span class="dot" id="d-${subRoute}"></span><span class="cam-name" title="${c.name}">${c.name}</span></div>
            <div class="wrap"><div class="ov" id="ov-${subRoute}">Ожидание сервера...</div><video id="v-${subRoute}" muted playsinline style="display:none;"></video></div>
        </div>`;
        camDOM[subRoute] = { id: subRoute, camId: c.id, hlsReady: false };
        camDOM[mainRoute] = { id: mainRoute, camId: c.id, hlsReady: false };
    });
    grid.innerHTML = html;

    cams.forEach(c => {
        const subRoute = c._s || c.id;
        const el = camDOM[subRoute];
        if (!el) return;
        el.dot = document.getElementById(`d-${subRoute}`);
        el.ov = document.getElementById(`ov-${subRoute}`);
        el.v = document.getElementById(`v-${subRoute}`);
        el.wrap = el.v?.parentElement;

        if (el.dot && el.ov && el.v && el.wrap && !c.en) {
            el.dot.className = 'dot disabled';
            el.ov.textContent = 'Отключена';
            el.ov.style.display = 'block';
        }
    });
};

new ResizeObserver(() => requestAnimationFrame(buildGrid)).observe(document.querySelector('.grid-wrapper'));
requestAnimationFrame(buildGrid);

let hTimeout;
document.addEventListener('mousemove', e => {
    if(e.clientY < 60) { header.classList.remove('hidden'); clearTimeout(hTimeout); }
    else if(e.clientY > 120 && !header.matches(':hover')) hTimeout = setTimeout(() => header.classList.add('hidden'), 2500);
});

const menuBtn = document.getElementById('menuBtn'); const menuDropdown = document.getElementById('menuDropdown');
menuBtn.addEventListener('click', e => { e.stopPropagation(); menuDropdown.classList.toggle('show'); });
document.addEventListener('click', e => { if (!menuDropdown.contains(e.target) && e.target !== menuBtn) menuDropdown.classList.remove('show'); });
document.getElementById('helpBtnMenu').addEventListener('click', e => { e.preventDefault(); menuDropdown.classList.remove('show'); showToast('💡 ПКМ по камере → Дашборд/Управление', 'info'); });

const initHls = (camId, url, wrap, video, dot, ov) => {
    if(window.hlsInstances[camId] || !wrap || !video || !dot || !ov) return;
    if(Hls && Hls.isSupported()) {
        const hls = new Hls({ lowLatencyMode: false, maxBufferLength: perf.hls_buffer_length || 1, maxMaxBufferLength: (perf.hls_buffer_length || 1) * 2, enableWorker: perf.enable_hls_worker !== false, startLevel: -1 });
        window.hlsInstances[camId] = hls; hls.loadSource(url); hls.attachMedia(video); video.style.display = 'block';
        hls.on(Hls.Events.MANIFEST_PARSED, () => { video.play().catch(()=>{}); ov.style.display = 'none'; dot.className = 'dot ok'; });
        hls.on(Hls.Events.ERROR, (e, data) => { if(data.fatal) { dot.className = 'dot err'; ov.textContent = 'Ошибка потока'; ov.style.display = 'block'; video.style.display = 'none'; } });
    } else if(video && video.canPlayType('application/vnd.apple.mpegurl')) {
        video.style.display = 'block'; video.src = url;
        video.addEventListener('playing', () => { ov.style.display = 'none'; dot.className = 'dot ok'; });
        video.addEventListener('error', () => { dot.className = 'dot err'; ov.textContent = 'Ошибка потока'; ov.style.display = 'block'; });
    }
};

ctxToggle.addEventListener('click', async () => {
    ctxPanel.style.display = 'none';
    const camId = ctxPanel.dataset.camId;
    const card = document.querySelector(`.card[data-cam-id="${camId}"]`);
    if(!card) return;
    const newState = !(card.dataset.enabled === 'true');
    const dot = card.querySelector('.dot');
    const ov = card.querySelector('.ov');
    if(!newState) {
        if(dot) dot.className = 'dot disabled';
        if(ov) { ov.textContent = 'Отключена'; ov.style.display = 'block'; }
        card.dataset.enabled = 'false';
    } else {
        if(dot) dot.className = 'dot load';
        if(ov) { ov.textContent = 'Ожидание сервера...'; ov.style.display = 'block'; }
        card.dataset.enabled = 'true';
    }
    try {
        const res = await fetch('/api/toggle_camera', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ camera_id: camId, enabled: newState }) });
        const r = await res.json();
        if(r.success) showToast(r.message, 'ok'); else showToast(`Ошибка: ${r.message}`, 'err');
    } catch(err) { showToast('Сетевая ошибка', 'err'); }
});

document.addEventListener('click', e => { if(!e.target.closest('#ctx-panel')) ctxPanel.style.display = 'none'; });
document.getElementById('ctx-url-main').addEventListener('click', e => { navigator.clipboard.writeText(e.target.textContent); showToast('📋 Main URL скопирован', 'info'); });
document.getElementById('ctx-url-sub').addEventListener('click', e => { navigator.clipboard.writeText(e.target.textContent); showToast('📋 Sub URL скопирован', 'info'); });
const updateTime = () => { const el=document.getElementById('header-time'); if(el) el.textContent=new Date().toLocaleTimeString(); };
updateTime(); setInterval(updateTime, 1000);

document.querySelectorAll('.card').forEach(card => {
    card.addEventListener('contextmenu', e => {
        e.preventDefault();
        const routeId = card.dataset.subRoute;
        const stats = window.hlsStreamStats?.[routeId] || {state:'load', metrics:{fps:'--', bitrate:'--', time:'--'}};
        ctxToggle.textContent = (card.dataset.enabled === 'true') ? '🔴 Отключить' : '🟢 Включить';
        ctxToggle.className = `ctx-toggle ${card.dataset.enabled === 'true' ? 'on' : 'off'}`;
        document.getElementById('ctx-fps').textContent = stats.metrics.fps;
        document.getElementById('ctx-br').textContent = stats.metrics.bitrate;
        document.getElementById('ctx-time').textContent = stats.metrics.time;
        document.getElementById('ctx-url-main').textContent = card.dataset.mainUrl;
        document.getElementById('ctx-url-sub').textContent = card.dataset.subUrl;
        document.getElementById('ctx-comment').value = card.dataset.comment || '';
        let x = e.clientX + 10, y = e.clientY + 10;
        if(x + 240 > window.innerWidth) x = window.innerWidth - 250;
        if(y + 220 > window.innerHeight) y = window.innerHeight - 230;
        ctxPanel.style.left = `${x}px`; ctxPanel.style.top = `${y}px`; ctxPanel.style.display = 'block';
        ctxPanel.dataset.camId = card.dataset.camId;
    });
});

document.getElementById('ctx-save-comment').addEventListener('click', async () => {
    const camId = ctxPanel.dataset.camId;
    const txt = document.getElementById('ctx-comment').value;
    const btn = document.getElementById('ctx-save-comment');
    btn.disabled = true; btn.textContent = '⏳...';
    try {
        const res = await fetch('/api/camera_comment', { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({camera_id: camId, comment: txt}) });
        const r = await res.json();
        showToast(r.msg, r.success?'ok':'err');
        if(r.success) document.querySelector(`.card[data-cam-id="${camId}"]`).dataset.comment = txt;
    } catch(err) { showToast('Сетевая ошибка', 'err'); }
    finally { btn.disabled = false; btn.textContent = '💾 Сохранить'; }
});

window.hlsStreamStats = {};
const evtSource = new EventSource('/api/stream_status');
window.addEventListener('beforeunload', () => evtSource.close());
evtSource.onerror = () => console.warn("⚠️ SSE lost, reconnecting...");
evtSource.onmessage = e => {
    try {
        const stats = JSON.parse(e.data);
        window.hlsStreamStats = stats;
        for (const [rid, info] of Object.entries(stats)) {
            const el = camDOM[rid];
            if (!el) continue;
            const card = document.querySelector(`.card[data-sub-route="${rid}"]`);
            if(!card) continue;

            const dot = card.querySelector('.dot');
            const ov = card.querySelector('.ov');
            const v = card.querySelector('video');

            if (info.state === 'ok' && !el.hlsReady) {
                el.hlsReady = true;
                initHls(el.camId, card.dataset.subUrl, card.querySelector('.wrap'), v, dot, ov);
            } else if (info.state === 'err') {
                if(dot) dot.className = 'dot err';
                if(ov) { ov.textContent = info.msg || 'Недоступна'; ov.style.display = 'block'; }
                if(v) v.style.display = 'none';
                el.hlsReady = false;
                if(window.hlsInstances[el.camId]) { window.hlsInstances[el.camId].destroy(); delete window.hlsInstances[el.camId]; }
            } else {
                if(dot) dot.className = 'dot load';
                if(ov) { ov.textContent = info.msg || 'Ожидание...'; ov.style.display = 'block'; }
            }
        }
    } catch(err) { console.error('SSE Parse Error', err); }
};
</script></html>"""

HTML_SETTINGS = """<!DOCTYPE html><html lang="ru"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>⚙️ Настройки</title><link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/codemirror/5.65.16/codemirror.min.css"><link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/codemirror/5.65.16/theme/dracula.min.css">
<style>
:root{--bg:#0b0d10;--card:#111418;--text:#e0e3e8;--ok:#22c55e;--err:#ef4444;--warn:#f59e0b;--link:#3b82f6}
*{box-sizing:border-box;margin:0;padding:0}body{background:var(--bg);color:var(--text);font-family:system-ui,sans-serif;min-height:100vh}
header{position:fixed;top:0;left:0;right:0;z-index:100;padding:6px 12px;background:rgba(11,13,16,0.95);backdrop-filter:blur(10px);border-bottom:1px solid rgba(255,255,255,0.08);display:flex;justify-content:space-between;align-items:center}
h1{font-size:0.95rem;font-weight:500;margin:0}a.back-link{color:#93c5fd;text-decoration:none;margin-left:12px;padding:6px;border-radius:6px}a.back-link:hover{background:rgba(59,130,246,0.1)}
.help-btn{background:#334155!important;border:1px solid #64748b!important;color:#fff!important;padding:6px 12px;border-radius:6px;cursor:pointer;font-weight:600;font-size:0.85rem;display:flex;align-items:center;gap:6px}.help-btn:hover{background:#475569!important}
.settings-wrap{padding:55px 16px 16px;max-width:1200px;margin:0 auto}.tabs{display:flex;gap:4px;margin-bottom:12px;border-bottom:1px solid #334155;flex-wrap:wrap}
.tab{padding:8px 12px;cursor:pointer;border-radius:8px 8px 0 0;color:#94a3b8;transition:0.2s}.tab:hover{color:#cbd5e1}.tab.active{background:#1e293b;color:var(--text);border:1px solid #334155;border-bottom:none;margin-bottom:-1px}
.cm-container{position:relative;width:100%;height:60vh;min-height:300px;border-radius:8px;border:1px solid #334155;overflow:hidden}.cm-container.hidden{display:none}.CodeMirror{height:100%!important;background:#0b0d10!important;border:none!important}
.cm-container .CodeMirror-gutters{background:#111418!important;border-right:1px solid #334155!important}.CodeMirror-cursor{border-left:2px solid #50fa7b!important}
.controls{display:flex;gap:8px;margin-top:12px;flex-wrap:wrap}button{background:#1e293b;border:1px solid #334155;color:#cbd5e1;padding:8px 16px;border-radius:6px;cursor:pointer}button:hover{background:#334155}
#helpModal{display:none;position:fixed;inset:0;z-index:2000;background:rgba(0,0,0,0.85);backdrop-filter:blur(8px);align-items:center;justify-content:center;padding:20px}
.modal{background:#1e293b;border:1px solid #475569;border-radius:12px;padding:24px;max-width:900px;width:95%;max-height:90vh;overflow-y:auto;box-shadow:0 20px 50px rgba(0,0,0,0.5);color:var(--text)}
.close{float:right;cursor:pointer;font-size:1.8rem;color:#94a3b8;line-height:1}.close:hover{color:#fff}
.config-docs { max-height: 70vh; overflow-y: auto; margin-top: 15px; padding-right: 8px; }.config-table { width: 100%; border-collapse: collapse; font-size: 0.75rem; margin-bottom: 15px; }
.config-table th, .config-table td { border: 1px solid #334155; padding: 6px 8px; text-align: left; vertical-align: top; }.config-table th { background: #1e293b; color: #cbd5e1; font-weight: 600; }
.config-table td { background: #0f172a; color: #e2e8f0; }.config-table code { background: #334155; padding: 2px 4px; border-radius: 3px; font-family: monospace; color: #f59e0b; }
.log-viewer{display:none;width:100%;height:60vh;min-height:300px;background:#0b0d10;border:1px solid #334155;border-radius:8px;overflow-y:auto;padding:12px;font-family:monospace;font-size:0.8rem}.log-viewer.active{display:block}
.log-line{padding:2px 0;border-bottom:1px solid rgba(51,65,85,0.2);font-size:0.85rem;line-height:1.3}
#dashboard-content{display:none}.dash-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px;margin-bottom:16px}.dash-card{background:#1e293b;border-radius:10px;padding:14px;border:1px solid #334155}
.dash-card h3{color:#94a3b8;font-size:0.75rem;margin-bottom:6px;text-transform:uppercase;letter-spacing:0.5px}.dash-card .val{font-size:1.4rem;font-weight:600}.dash-card .val.ok{color:var(--ok)}.dash-card .val.err{color:var(--err)}.dash-card .val.warn{color:var(--warn)}
.dash-card .bar{height:6px;background:#334155;border-radius:3px;margin-top:8px;overflow:hidden}.dash-card .fill{height:100%;background:#3b82f6;border-radius:3px;transition:width 0.6s}.dash-card .fill.ram{background:#f59e0b}.dash-card .fill.disk{background:#a855f7}
.toggle-details{background:transparent;border:1px dashed #475569;color:#cbd5e1;padding:8px 14px;border-radius:6px;cursor:pointer;margin-bottom:10px;width:100%;text-align:left;display:flex;align-items:center;gap:8px}.toggle-details:hover{background:rgba(51,65,85,0.3)}
.cam-list{display:block;background:#111418;border-radius:10px;border:1px solid #334155;overflow:hidden;max-height:400px;overflow-y:auto}.cam-list.hidden{display:none}
@keyframes slideDown{from{opacity:0;transform:translateY(-8px)}to{opacity:1;transform:translateY(0)}}.cam-row{display:flex;justify-content:space-between;align-items:center;padding:10px 14px;border-bottom:1px solid #1e293b}.cam-row:last-child{border-bottom:none}
.cam-info{display:flex;align-items:center;gap:10px}.dot{width:8px;height:8px;border-radius:50%}.dot.ok{background:var(--ok);box-shadow:0 0 6px rgba(34,197,94,0.4)}.dot.err{background:var(--err);box-shadow:0 0 6px rgba(239,68,68,0.4)}.dot.disabled{background:var(--warn)}
.badge{font-size:0.7rem;padding:2px 6px;border-radius:4px;background:#1e293b;color:#cbd5e1}.meta{font-size:0.75rem;color:#64748b;display:flex;gap:8px;align-items:center}
#toast-container{position:fixed;top:70px;right:20px;z-index:9999;display:flex;flex-direction:column;gap:8px;pointer-events:none}.toast{padding:10px 16px;border-radius:6px;color:#fff;font-size:0.85rem;box-shadow:0 4px 12px rgba(0,0,0,0.4);animation:slideIn 0.3s ease;pointer-events:auto;max-width:320px}
.toast-ok{background:#059669}.toast-err{background:#dc2626}.toast-info{background:#2563eb}@keyframes slideIn{from{transform:translateX(100%);opacity:0}to{transform:translateX(0);opacity:1}}
</style></head><body><header><h1>⚙️ Настройки</h1><div style="display:flex;align-items:center;gap:10px"><button id="helpBtn" class="help-btn">❓ Справка</button><a href="/" class="back-link">← Назад</a></div></header>
<div class="settings-wrap">
  <div class="tabs"><div class="tab active" data-tab="config">⚙️ Конфиг</div><div class="tab" data-tab="cameras">📹 Камеры</div><div class="tab" data-tab="sets">📦 Наборы</div><div class="tab" data-tab="logs">📜 Логи</div><div class="tab" data-tab="dashboard">📊 Дашборд</div></div>
  <div id="editor-config" class="cm-container"></div><div id="editor-cameras" class="cm-container hidden"></div><div id="editor-sets" class="cm-container hidden"></div>
  <div id="log-viewer" class="log-viewer"><div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;"><span style="color:#94a3b8;font-size:0.75rem;font-weight:600">📜 Логи FFmpeg</span><span id="log-status" style="font-size:0.7rem;color:#64748b">⌛ Ожидание...</span></div><div id="log-content"></div></div>
  <div id="dashboard-content"><div class="dash-grid"><div class="dash-card"><h3>📹 Всего камер</h3><div class="val" id="d-total">0</div></div><div class="dash-card"><h3>🟢 В сети</h3><div class="val ok" id="d-online">0</div></div><div class="dash-card"><h3>🔴 Ошибки</h3><div class="val err" id="d-err">0</div></div><div class="dash-card"><h3>🔌 Отключено</h3><div class="val warn" id="d-off">0</div></div><div class="dash-card"><h3>⚡ CPU</h3><div class="val" id="d-cpu">0%</div><div class="bar"><div class="fill" id="b-cpu" style="width:0%"></div></div></div><div class="dash-card"><h3>💾 RAM</h3><div class="val" id="d-ram">0%</div><div class="bar"><div class="fill ram" id="b-ram" style="width:0%"></div></div></div><div class="dash-card"><h3>💽 Диск</h3><div class="val" id="d-disk">0%</div><div class="bar"><div class="fill disk" id="b-disk" style="width:0%"></div></div></div></div><button class="toggle-details" onclick="toggleCamList()">📋 Скрыть список камер ▲</button><div id="cam-list-box" class="cam-list"></div></div>
  <div id="controls-area"><div class="controls"><button id="saveBtn" onclick="save()">💾 Сохранить</button><button onclick="fmt()">✨ Формат</button><button onclick="exp()">📥 Экспорт</button></div><div id="v-msg" style="margin-top:8px;font-size:0.8rem"></div></div></div>
  <div id="helpModal"><div class="modal"><span class="close" onclick="document.getElementById('helpModal').style.display='none'">&times;</span><h2 style="margin-top:0">📖 Справочник</h2><div class="config-docs"><h3>🖥️ server</h3><table class="config-table"><tr><th>Параметр</th><th>Тип</th><th>По умолч.</th><th>Описание</th></tr><tr><td><code>host</code></td><td><span>string</span></td><td><span>"0.0.0.0"</span></td><td>Адрес интерфейса</td></tr><tr><td><code>port</code></td><td><span>int</span></td><td><span>5000</span></td><td>Порт</td></tr></table><h3>🎥 ffmpeg</h3><table class="config-table"><tr><th>Параметр</th><th>Тип</th><th>По умолч.</th><th>Описание</th></tr><tr><td><code>h264</code></td><td><span>string</span></td><td><span>"auto"</span></td><td><code>true</code> - быстрый старт</td></tr><tr><td><code>mode</code></td><td><span>string</span></td><td><span>"auto"</span></td><td>auto, copy, transcode</td></tr></table><h3>🚀 performance</h3><table class="config-table"><tr><th>Параметр</th><th>Тип</th><th>По умолч.</th><th>Описание</th></tr><tr><td><code>probe_workers</code></td><td><span>int</span></td><td><span>32</span></td><td>Потоков для ffprobe</td></tr><tr><td><code>hls_buffer_length</code></td><td><span>float</span></td><td><span>1.0</span></td><td>Буфер HLS.js (сек)</td></tr></table></div></div></div><div id="toast-container"></div>
<script src="https://cdnjs.cloudflare.com/ajax/libs/codemirror/5.65.16/codemirror.min.js"></script><script src="https://cdnjs.cloudflare.com/ajax/libs/codemirror/5.65.16/mode/javascript/javascript.min.js"></script><script src="https://cdnjs.cloudflare.com/ajax/libs/codemirror/5.65.16/addon/edit/closebrackets.min.js"></script><script src="https://cdnjs.cloudflare.com/ajax/libs/codemirror/5.65.16/addon/edit/matchbrackets.min.js"></script>
<script>
const editors = {}; const editorEl = { config: document.getElementById('editor-config'), cameras: document.getElementById('editor-cameras'), sets: document.getElementById('editor-sets') };
try { Object.keys(editorEl).forEach(k => editors[k] = CodeMirror(editorEl[k], { mode: "application/json", theme: "dracula", lineNumbers: true, autoCloseBrackets: true, matchBrackets: true, indentUnit: 2, tabSize: 2 })); } catch (e) { alert("Ошибка CodeMirror: " + e.message); }
let currentTab = 'config'; let dashInterval = null;
const setActiveTab = (newTab) => {
    currentTab = newTab; document.querySelectorAll('.tab').forEach(t => t.classList.toggle('active', t.dataset.tab === newTab));
    document.querySelectorAll('.cm-container').forEach(c => c.classList.add('hidden')); document.getElementById('log-viewer').classList.remove('active');
    document.getElementById('dashboard-content').style.display = 'none'; document.getElementById('controls-area').style.display = 'flex';
    if (newTab === 'dashboard') { document.getElementById('dashboard-content').style.display = 'block'; document.getElementById('controls-area').style.display = 'none'; updateDashboard(); if (!dashInterval) dashInterval = setInterval(updateDashboard, 2000); }
    else if (newTab === 'logs') { document.getElementById('log-viewer').classList.add('active'); startLogs(); }
    else { const c = editorEl[newTab]; if (c) { c.classList.remove('hidden'); if (editors[newTab]) requestAnimationFrame(() => editors[newTab].refresh()); } }
    if (newTab !== 'dashboard' && dashInterval) { clearInterval(dashInterval); dashInterval = null; }
    if (newTab !== 'logs' && window.logInterval) clearInterval(window.logInterval);
};
document.querySelectorAll('.tab').forEach(t => t.addEventListener('click', () => setActiveTab(t.dataset.tab)));
const v = () => { try { JSON.parse(editors[currentTab].getValue()); document.getElementById('v-msg').innerHTML = '<span style="color:#22c55e">✅ JSON валиден</span>'; return true; } catch (e) { document.getElementById('v-msg').innerHTML = `<span style="color:#ef4444">❌ ${e.message}</span>`; return false; } };
Object.values(editors).forEach(ed => ed.on('change', v));
const showToast = (msg, type = 'info') => { const c = document.getElementById('toast-container'); if (!c) return; const t = document.createElement('div'); t.className = `toast toast-${type}`; t.textContent = msg; c.appendChild(t); setTimeout(() => t.remove(), 4000); };
const saveLocalDraft = (t) => { try { localStorage.setItem(`rtsp_draft_${t}`, editors[t].getValue()); } catch(e) {} };
const clearLocalDraft = (t) => { localStorage.removeItem(`rtsp_draft_${t}`); };
const checkDraft = (t) => { const draft = localStorage.getItem(`rtsp_draft_${t}`); if (draft && draft !== editors[t].getValue()) { if (confirm("Восстановить несохраненные изменения?")) { editors[t].setValue(draft); v(); return true; } else clearLocalDraft(t); } return false; };
const save = () => { if (!v()) return; const btn = document.getElementById('saveBtn'); btn.disabled = true; btn.textContent = '⏳ Сохранение...'; try { const data = JSON.parse(editors[currentTab].getValue()); fetch('/api/save', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ file: currentTab, data }) }).then(r => r.json()).then(r => { if (r.success) clearLocalDraft(currentTab); showToast(r.msg, r.success ? 'ok' : 'err'); btn.disabled = false; btn.textContent = '💾 Сохранить'; }).catch(() => { showToast('Ошибка сети', 'err'); btn.disabled = false; btn.textContent = '💾 Сохранить'; }); } catch(e) { btn.disabled = false; btn.textContent = '💾 Сохранить'; } };
const fmt = () => { try { editors[currentTab].setValue(JSON.stringify(JSON.parse(editors[currentTab].getValue()), null, 2)); } catch(e) {} };
const exp = () => { if (!v()) return; const b = new Blob([editors[currentTab].getValue()], { type: 'application/json' }); const a = document.createElement('a'); a.href = URL.createObjectURL(b); a.download = `${currentTab}.json`; a.click(); };
document.addEventListener('keydown', e => { if ((e.ctrlKey || e.metaKey) && e.key === 's') { e.preventDefault(); save(); } });
document.getElementById('helpBtn').addEventListener('click', e => { e.preventDefault(); document.getElementById('helpModal').style.display = 'flex'; });
const startLogs = () => { if (window.logInterval) clearInterval(window.logInterval); window.logInterval = setInterval(() => { fetch('/api/ffmpeg_logs').then(r => r.json()).then(d => { let h = ''; let total = 0; const keys = Object.keys(d).sort(); if (keys.length === 0) { document.getElementById('log-content').innerHTML = '<div style="padding:20px;text-align:center;color:#64748b">⏳ Ожидание логов FFmpeg...</div>'; document.getElementById('log-status').textContent = '⌛ Ожидание...'; return; } keys.forEach(k => { total += d[k].length; h += `<div style="background:#0f172a;padding:6px 10px;margin-top:6px;border-radius:4px;font-weight:600;color:#60a5fa;border-left:3px solid #3b82f6">🎥 Поток: ${k}</div>`; d[k].forEach(line => { h += `<div class="log-line">${line}</div>`; }); }); const el = document.getElementById('log-content'); el.innerHTML = h; el.scrollTop = el.scrollHeight; document.getElementById('log-status').textContent = `📡 ${keys.length} потоков | ${total} строк`; }).catch(e => console.error("Ошибка загрузки логов", e)); }, 2000); };
const updateDashboard = () => { fetch('/api/dashboard').then(r => r.json()).then(d => { document.getElementById('d-total').textContent = d.stats.total || 0; document.getElementById('d-online').textContent = d.stats.online || 0; document.getElementById('d-err').textContent = d.stats.error || 0; document.getElementById('d-off').textContent = d.stats.offline || 0; document.getElementById('d-cpu').textContent = `${d.system.cpu}%`; document.getElementById('b-cpu').style.width = `${d.system.cpu}%`; document.getElementById('d-ram').textContent = `${d.system.ram}%`; document.getElementById('b-ram').style.width = `${d.system.ram}%`; document.getElementById('d-disk').textContent = `${d.system.disk}%`; document.getElementById('b-disk').style.width = `${d.system.disk}%`; let h = ''; if (d.cameras && d.cameras.length > 0) { d.cameras.forEach(c => { const dot = c.status === 'ok' ? 'ok' : (c.status === 'err' ? 'err' : 'disabled'); const stText = c.status === 'ok' ? '🟢 В сети' : (c.status === 'err' ? '🔴 Ошибка' : '🔌 Откл.'); h += `<div class="cam-row"><div class="cam-info"><span class="dot ${dot}"></span> <b>${c.name}</b></div><div class="meta"><span class="badge">FPS: ${c.fps}</span><span class="badge">${c.bitrate}</span><span class="badge">${stText}</span></div></div>`; }); } else { h = '<div style="padding:20px;text-align:center;color:#64748b">📷 Камеры не добавлены или не запущены</div>'; } const listBox = document.getElementById('cam-list-box'); if(listBox) listBox.innerHTML = h; }).catch(e => console.error("Ошибка дашборда", e)); };
const toggleCamList = () => { const b = document.getElementById('cam-list-box'); const btn = document.querySelector('.toggle-details'); if (b.classList.contains('hidden')) { b.classList.remove('hidden'); btn.textContent = '📋 Скрыть список камер ▲'; } else { b.classList.add('hidden'); btn.textContent = '📋 Показать детализацию камер ▼'; } };
const loadConfigs = () => { const vMsg = document.getElementById('v-msg'); vMsg.innerHTML = '<span style="color:#3b82f6">⏳ Загрузка данных с сервера...</span>'; fetch('/api/data').then(r => { if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json(); }).then(d => { if (editors.config) editors.config.setValue(JSON.stringify(d.config || {}, null, 2)); if (editors.cameras) editors.cameras.setValue(JSON.stringify(d.cameras || [], null, 2)); if (editors.sets) editors.sets.setValue(JSON.stringify(d.sets || {}, null, 2)); requestAnimationFrame(() => { Object.values(editors).forEach(e => e && e.refresh()); checkDraft('config'); vMsg.innerHTML = '<span style="color:#22c55e">✅ Данные загружены</span>'; if (currentTab === 'dashboard') updateDashboard(); if (currentTab === 'logs') startLogs(); }); Object.keys(editors).forEach(t => editors[t].on('change', () => saveLocalDraft(t))); }).catch(e => { console.error("❌ Ошибка загрузки:", e); showToast(`Не удалось загрузить данные: ${e.message}`, 'err'); vMsg.innerHTML = `<span style="color:#ef4444">❌ Ошибка API: ${e.message}</span>`; }); };
const initApp = () => { setActiveTab('config'); loadConfigs(); };
if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', initApp); else initApp();
</script></body></html>"""

if __name__ == "__main__":
    cfg = state.cfg
    logger.info(f"🚀 Запуск: http://{cfg.get('server', {}).get('host', '0.0.0.0')}:{cfg.get('server', {}).get('port', 5000)}")
    reload_state(); Path(state.cfg.get("paths", {}).get("hls_cache", "hls_cache")).mkdir(exist_ok=True); start_async()
    threading.Thread(target=_cleanup, daemon=True).start(); sync()
    def _shutdown(signum, frame) -> None:
        logger.info("\n🛑 Остановка...")
        if state.async_loop and state.async_loop.is_running():
            for task in state.async_tasks.values(): task.cancel()
            state.async_loop.call_soon_threadsafe(state.async_loop.stop)
        sys.exit(0)
    signal.signal(signal.SIGINT, _shutdown); signal.signal(signal.SIGTERM, _shutdown)
    try: app.run(host=cfg.get("server", {}).get("host", "0.0.0.0"), port=cfg.get("server", {}).get("port", 5000), debug=False, use_reloader=False, threaded=True)
    except KeyboardInterrupt: _shutdown(signal.SIGINT, None)