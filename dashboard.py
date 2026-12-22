from __future__ import annotations

import hmac
import logging
import math
import os
import sqlite3
from datetime import datetime, timezone

from flask import Flask, Response, abort, g, jsonify, render_template, request

DB_PATH           = os.environ.get("DB_PATH", "bot_database.db")
ADMIN_PANEL_TOKEN = os.environ.get("ADMIN_PANEL_TOKEN", "")
PORT              = int(os.environ.get("WEBDASH_PORT", os.environ.get("PORT", "8080")))

app = Flask(__name__, template_folder="templates", static_folder="static")
logger = logging.getLogger("dashboard")


@app.after_request
def _security_headers(resp):
    resp.headers["Referrer-Policy"] = "no-referrer"
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["X-Content-Type-Options"] = "nosniff"
    return resp


def _page_arg() -> int:
    try:
        return max(1, int(request.args.get("page", 1)))
    except (TypeError, ValueError):
        return 1


def get_db() -> sqlite3.Connection:
    if "db" not in g:
        uri = f"file:{DB_PATH}?mode=ro"
        g.db = sqlite3.connect(uri, uri=True, timeout=5)
        g.db.row_factory = sqlite3.Row
    return g.db


@app.teardown_appcontext
def close_db(exc=None):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def q(sql: str, params: tuple = ()) -> list:
    try:
        return get_db().execute(sql, params).fetchall()
    except sqlite3.OperationalError as exc:
        logger.warning("dashboard query failed: %s | sql=%s", exc, " ".join(sql.split())[:120])
        return []


def q_one(sql: str, params: tuple = (), key: str = "c", default=0):
    rows = q(sql, params)
    if not rows:
        return default
    val = rows[0][key]
    return val if val is not None else default


def write(sql: str, params: tuple = ()) -> None:
    conn = sqlite3.connect(DB_PATH, timeout=5)
    try:
        conn.execute(sql, params)
        conn.commit()
    finally:
        conn.close()


def _admin_authed() -> bool:
    if not ADMIN_PANEL_TOKEN:
        return False
    supplied = request.args.get("token") or request.headers.get("X-Admin-Token") or ""
    return hmac.compare_digest(supplied.encode("utf-8"), ADMIN_PANEL_TOKEN.encode("utf-8"))


def require_admin(fn):
    def wrapper(*a, **kw):
        if not _admin_authed():
            abort(403)
        return fn(*a, **kw)
    wrapper.__name__ = fn.__name__
    return wrapper


@app.route("/")
def index():
    if _admin_authed():
        return render_template("admin.html", token=request.args.get("token", ""))
    return render_template("admin_login.html"), 403


@app.route("/admin")
def admin_page():
    if not _admin_authed():
        return render_template("admin_login.html"), 403
    return render_template("admin.html", token=request.args.get("token", ""))


@app.route("/api/admin/overview")
@require_admin
def api_overview():
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    today_row = q(
        "SELECT SUM(requests_count) s, SUM(configs_received) g FROM daily_usage WHERE date=?",
        (today,),
    )
    today_reqs = today_row[0]["s"] if today_row and today_row[0]["s"] is not None else 0
    today_cfgs = today_row[0]["g"] if today_row and today_row[0]["g"] is not None else 0

    return jsonify({
        "sources_total":   q_one("SELECT COUNT(*) c FROM sources"),
        "sources_enabled": q_one("SELECT COUNT(*) c FROM sources WHERE enabled=1"),
        "sources_failing": q_one("SELECT COUNT(*) c FROM sources WHERE fail_count > 0"),
        "users_total":     q_one("SELECT COUNT(*) c FROM prefs"),
        "vip_total":       q_one("SELECT COUNT(*) c FROM prefs WHERE is_vip=1"),
        "banned_total":    q_one("SELECT COUNT(*) c FROM banned_users"),
        "blacklisted_ips": q_one("SELECT COUNT(*) c FROM ip_blacklist"),
        "feedback_total":  q_one("SELECT COUNT(*) c FROM user_feedback"),
        "rules_total":     q_one("SELECT COUNT(*) c FROM rules"),
        "rules_enabled":   q_one("SELECT COUNT(*) c FROM rules WHERE enabled=1"),
        "github_sources_found": q_one("SELECT COUNT(*) c FROM github_sources"),
        "today_requests":  today_reqs,
        "today_configs":   today_cfgs,
    })


@app.route("/api/admin/sources")
@require_admin
def api_sources():
    page     = _page_arg()
    per_page = 25
    total    = q_one("SELECT COUNT(*) c FROM sources")
    rows = q(
        """SELECT id, url, enabled, fail_count, last_fail_time, datacenter, found_via
           FROM sources ORDER BY id DESC LIMIT ? OFFSET ?""",
        (per_page, (page - 1) * per_page),
    )
    return jsonify({
        "total": total, "page": page, "pages": max(1, math.ceil(total / per_page)),
        "items": [dict(r) for r in rows],
    })


@app.route("/api/admin/sources/<int:source_id>/toggle", methods=["POST"])
@require_admin
def api_toggle_source(source_id: int):
    conn = sqlite3.connect(DB_PATH, timeout=5)
    try:
        cur = conn.execute("UPDATE sources SET enabled = 1 - enabled WHERE id=?", (source_id,))
        conn.commit()
        if cur.rowcount == 0:
            return jsonify({"ok": False, "error": "not found"}), 404
        row = conn.execute("SELECT enabled FROM sources WHERE id=?", (source_id,)).fetchone()
    finally:
        conn.close()
    return jsonify({"ok": True, "enabled": bool(row[0]) if row else False})


@app.route("/api/admin/users")
@require_admin
def api_users():
    page     = _page_arg()
    per_page = 25
    search   = (request.args.get("search") or "").strip()
    if search:
        like  = f"%{search}%"
        total = q_one(
            "SELECT COUNT(*) c FROM prefs WHERE username LIKE ? OR first_name LIKE ? OR CAST(user_id AS TEXT) LIKE ?",
            (like, like, like),
        )
        rows = q(
            """SELECT user_id, username, first_name, is_vip, total_downloads, last_seen, language, user_state
               FROM prefs WHERE username LIKE ? OR first_name LIKE ? OR CAST(user_id AS TEXT) LIKE ?
               ORDER BY last_seen DESC LIMIT ? OFFSET ?""",
            (like, like, like, per_page, (page - 1) * per_page),
        )
    else:
        total = q_one("SELECT COUNT(*) c FROM prefs")
        rows = q(
            """SELECT user_id, username, first_name, is_vip, total_downloads, last_seen, language, user_state
               FROM prefs ORDER BY last_seen DESC LIMIT ? OFFSET ?""",
            (per_page, (page - 1) * per_page),
        )
    return jsonify({
        "total": total, "page": page, "pages": max(1, math.ceil(total / per_page)),
        "items": [dict(r) for r in rows],
    })


@app.route("/api/admin/banned")
@require_admin
def api_banned():
    rows = q("SELECT user_id, banned_at, reason FROM banned_users ORDER BY banned_at DESC LIMIT 200")
    return jsonify({"items": [dict(r) for r in rows]})


@app.route("/api/admin/blacklist")
@require_admin
def api_blacklist():
    rows = q("SELECT ip, reason, added_at FROM ip_blacklist ORDER BY added_at DESC LIMIT 200")
    return jsonify({"items": [dict(r) for r in rows]})


@app.route("/api/admin/feedback")
@require_admin
def api_feedback():
    search = (request.args.get("q") or "").strip()
    if search:
        like = f"%{search}%"
        rows = q(
            """SELECT id, user_id, config_hash, reason, timestamp
               FROM user_feedback
               WHERE CAST(user_id AS TEXT) LIKE ? OR config_hash LIKE ? OR reason LIKE ?
               ORDER BY timestamp DESC LIMIT 100""",
            (like, like, like))
    else:
        rows = q(
            """SELECT id, user_id, config_hash, reason, timestamp
               FROM user_feedback ORDER BY timestamp DESC LIMIT 100""")
    return jsonify({"items": [dict(r) for r in rows]})


@app.route("/api/admin/rules")
@require_admin
def api_rules():
    rows = q(
        """SELECT id, name, condition, action, enabled, last_triggered, created_at
           FROM rules ORDER BY id DESC""")
    return jsonify({"items": [dict(r) for r in rows]})


@app.route("/api/admin/github_sources")
@require_admin
def api_github_sources():
    rows = q(
        """SELECT id, url, repo, stars, found_at, notified
           FROM github_sources ORDER BY found_at DESC LIMIT 100""")
    return jsonify({"items": [dict(r) for r in rows]})


@app.route("/api/admin/logs")
@require_admin
def api_logs():
    search = (request.args.get("q") or "").strip()
    if search:
        like = f"%{search}%"
        rows = q(
            """SELECT timestamp, level, source, message FROM system_logs
               WHERE level LIKE ? OR source LIKE ? OR message LIKE ?
               ORDER BY timestamp DESC LIMIT 150""",
            (like, like, like))
    else:
        rows = q(
            "SELECT timestamp, level, source, message FROM system_logs ORDER BY timestamp DESC LIMIT 150")
    return jsonify({"items": [dict(r) for r in rows]})


@app.route("/api/admin/export_configs")
@require_admin
def api_export_configs():
    return jsonify({
        "ok": False,
        "note": ("کش کانفیگ‌های خام فقط در حافظه‌ی پروسه‌ی بات نگه داشته می‌شود، "
                  "نه در دیتابیس — از دستور /export یا دکمه‌ی «Export کانفیگ» "
                  "در پنل ادمین خودِ بات استفاده کنید."),
    }), 501


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
