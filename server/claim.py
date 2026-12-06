"""Activation-code API with SQLite storage at data/codes.db."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address
import json
import logging
from pathlib import Path
import re
import secrets
import sqlite3


DATABASE = Path("data/codes.db")
ORDER_LENGTH = 19
ORDER_FORMAT = re.compile(r"^[A-Z][0-9]{18}$")
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
CODE_FORMAT = re.compile(f"[{CODE_ALPHABET}]{{8}}")
RECEIPT_FORMAT = re.compile(r"[0-9a-f]{32}")
CLAIM_LIMIT = 10
CHINA_TIME = timezone(timedelta(hours=8))
USED_ERROR = "该激活码已使用，请输入新的激活码。"


def connect():
    return sqlite3.connect(DATABASE, timeout=5)


def init_db():
    DATABASE.parent.mkdir(parents=True, exist_ok=True)
    with closing(connect()) as db, db:
        db.execute("PRAGMA journal_mode = WAL")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS codes (
                order_no TEXT PRIMARY KEY NOT NULL,
                code TEXT UNIQUE NOT NULL,
                consumed_at TEXT,
                consume_receipt TEXT
            );
            CREATE TABLE IF NOT EXISTS claim_log (
                id INTEGER PRIMARY KEY,
                ip TEXT NOT NULL,
                day TEXT NOT NULL,
                attempted_at TEXT NOT NULL,
                outcome TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS claim_log_ip_day_outcome
                ON claim_log(ip, day, outcome);
        """)


def issue_code(db, order_no):
    while True:
        code = "".join(secrets.choice(CODE_ALPHABET) for _ in range(8))
        inserted = db.execute(
            "INSERT INTO codes(order_no, code) VALUES (?, ?) ON CONFLICT(code) DO NOTHING",
            (order_no, code),
        ).rowcount
        if inserted:
            return code


def claim(ip, order_no):
    now = datetime.now(CHINA_TIME)
    day = now.date().isoformat()
    with closing(connect()) as db, db:
        # Check the order and quota in the same write transaction as issuance.
        db.execute("BEGIN IMMEDIATE")
        if not isinstance(order_no, str) or len(order_no) != ORDER_LENGTH:
            status, payload, outcome = 400, {"error": "交易订单号必须正好是 19 个字符。"}, "invalid_length"
        elif not ORDER_FORMAT.fullmatch(order_no):
            status, payload, outcome = 400, {"error": "交易订单号须以 1 个大写英文字母开头，后接 18 位数字。"}, "invalid_format"
        elif db.execute("SELECT 1 FROM codes WHERE order_no = ?", (order_no,)).fetchone():
            status, payload, outcome = 400, {"error": "该订单已领取过激活码"}, "duplicate"
        elif db.execute(
            "SELECT 1 FROM claim_log WHERE ip = ? AND day = ? AND outcome = 'issued' LIMIT 1 OFFSET ?",
            (ip, day, CLAIM_LIMIT - 1),
        ).fetchone():
            status, payload, outcome = 429, {"error": "该网络今天的领码数量已达上限，请明天再试。"}, "rate_limited"
        else:
            status, payload, outcome = 200, {"code": issue_code(db, order_no)}, "issued"
        db.execute(
            "INSERT INTO claim_log(ip, day, attempted_at, outcome) VALUES (?, ?, ?, ?)",
            (ip, day, now.isoformat(timespec="seconds"), outcome),
        )
    return status, payload


def verify(code):
    with closing(connect()) as db:
        row = db.execute("SELECT consumed_at FROM codes WHERE code = ?", (code,)).fetchone()
    return 200, {"valid": row is not None and row[0] is None, "used": row is not None and row[0] is not None}


def consume(code, receipt):
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with closing(connect()) as db, db:
        updated = db.execute(
            "UPDATE codes SET consumed_at = ?, consume_receipt = ? WHERE code = ? AND consumed_at IS NULL",
            (now, receipt, code),
        ).rowcount
        if updated:
            return 200, {"ok": True}
        row = db.execute("SELECT consume_receipt FROM codes WHERE code = ?", (code,)).fetchone()
        if row is None:
            return 404, {"ok": False, "error": "激活码无效。"}
        # A retry from the same test can recover a lost response after commit.
        if receipt and row[0] == receipt:
            return 200, {"ok": True}
        return 409, {"ok": False, "used": True, "error": USED_ERROR}


class ClaimHandler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def client_ip(self):
        peer = ip_address(self.client_address[0])
        # nginx overwrites X-Real-IP, and the API binds to loopback only.
        if peer.is_loopback:
            try:
                return str(ip_address(self.headers.get("X-Real-IP", "")))
            except ValueError:
                pass
        return str(peer)

    def read_json(self):
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if 0 < size <= 1024:
                body = json.loads(self.rfile.read(size).decode("utf-8"))
                if isinstance(body, dict):
                    return body
        except (ValueError, RecursionError, TimeoutError):
            pass
        return {}

    def send_json(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path not in {"/api/claim", "/api/verify", "/api/consume"}:
            self.send_json(404, {"error": "接口不存在。"})
            return
        body = self.read_json()
        try:
            if self.path == "/api/claim":
                status, payload = claim(self.client_ip(), body.get("order_no"))
            else:
                code = body.get("code")
                if not isinstance(code, str) or not CODE_FORMAT.fullmatch(code):
                    code = None
                if self.path == "/api/verify":
                    status, payload = verify(code)
                else:
                    receipt = self.headers.get("Idempotency-Key", "")
                    status, payload = consume(code, receipt if RECEIPT_FORMAT.fullmatch(receipt) else None)
        except sqlite3.Error:
            logging.exception("Activation API database operation failed")
            status, payload = 503, {"error": "服务暂时不可用，请稍后重试。"}
        try:
            self.send_json(status, payload)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, format, *args):
        # The database records claim outcomes without including activation codes.
        pass


if __name__ == "__main__":
    init_db()
    with ThreadingHTTPServer(("127.0.0.1", 18081), ClaimHandler) as server:
        logging.warning("Claim API listening on 127.0.0.1:18081")
        server.serve_forever()
