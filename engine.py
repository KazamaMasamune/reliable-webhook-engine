"""Reliable webhook delivery - core logic.

Idea in plain English:
1. Someone gives us an event: "POST this JSON to that URL."
2. We SAVE it in SQLite first. If we crash, the event is not lost.
3. A worker tries to deliver it. Success -> delivered.
4. Failure -> wait, then retry. Wait longer each time (exponential backoff).
5. After MAX_ATTEMPTS failures -> dead letter. A human can inspect it.
6. Same idempotency key twice -> same event, never delivered twice.
"""
import hashlib
import hmac
import json
import sqlite3
import time
import urllib.request
import uuid

MAX_ATTEMPTS = 5


def backoff_seconds(attempt, base=1.0, cap=60.0):
    """attempt 1 -> 1s, 2 -> 2s, 3 -> 4s, 4 -> 8s ... capped."""
    return min(base * (2 ** (attempt - 1)), cap)


def sign_payload(secret, payload_text):
    """HMAC-SHA256 signature so the receiver can verify we sent it."""
    return hmac.new(secret.encode(), payload_text.encode(), hashlib.sha256).hexdigest()


def default_sender(url, payload_text, headers):
    """Real HTTP POST using only the standard library. Returns status code."""
    request = urllib.request.Request(
        url, data=payload_text.encode(), headers=headers, method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return error.code


class WebhookEngine:
    def __init__(self, db_path="webhooks.db", secret="dev-secret", sender=None):
        self.secret = secret
        self.sender = sender or default_sender  # injectable: tests pass a fake
        self.db = sqlite3.connect(db_path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute(
            """CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                payload TEXT NOT NULL,
                idempotency_key TEXT UNIQUE,
                status TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at REAL NOT NULL,
                last_error TEXT,
                created_at REAL NOT NULL
            )"""
        )
        self.db.commit()

    def submit(self, url, payload, idempotency_key=None, now=None):
        """Save an event. Same idempotency key -> return the existing event."""
        now = time.time() if now is None else now
        if idempotency_key:
            row = self.db.execute(
                "SELECT * FROM events WHERE idempotency_key = ?", (idempotency_key,)
            ).fetchone()
            if row:
                return dict(row), False  # False = not newly created
        event = {
            "id": str(uuid.uuid4()),
            "url": url,
            "payload": json.dumps(payload),
            "idempotency_key": idempotency_key,
            "status": "pending",
            "attempts": 0,
            "next_attempt_at": now,
            "last_error": None,
            "created_at": now,
        }
        self.db.execute(
            "INSERT INTO events VALUES (:id,:url,:payload,:idempotency_key,"
            ":status,:attempts,:next_attempt_at,:last_error,:created_at)",
            event,
        )
        self.db.commit()
        return event, True

    def get(self, event_id):
        row = self.db.execute("SELECT * FROM events WHERE id = ?", (event_id,)).fetchone()
        return dict(row) if row else None

    def list_events(self, status=None):
        if status:
            rows = self.db.execute(
                "SELECT * FROM events WHERE status = ? ORDER BY created_at", (status,)
            ).fetchall()
        else:
            rows = self.db.execute("SELECT * FROM events ORDER BY created_at").fetchall()
        return [dict(r) for r in rows]

    def process_due(self, now=None):
        """Deliver every pending event whose retry time has arrived."""
        now = time.time() if now is None else now
        due = self.db.execute(
            "SELECT * FROM events WHERE status='pending' AND next_attempt_at <= ?", (now,)
        ).fetchall()
        return [self._deliver(dict(row), now) for row in due]

    def _deliver(self, event, now):
        attempts = event["attempts"] + 1
        headers = {
            "Content-Type": "application/json",
            "X-Webhook-Id": event["id"],
            "X-Webhook-Signature": sign_payload(self.secret, event["payload"]),
        }
        try:
            status_code = self.sender(event["url"], event["payload"], headers)
            error = None if 200 <= status_code < 300 else f"HTTP {status_code}"
        except Exception as exc:  # network down, DNS, timeout...
            error = str(exc)

        if error is None:
            status, next_at = "delivered", now
        elif attempts >= MAX_ATTEMPTS:
            status, next_at = "dead", now  # dead letter: stop, keep for inspection
        else:
            status, next_at = "pending", now + backoff_seconds(attempts)

        self.db.execute(
            "UPDATE events SET status=?, attempts=?, next_attempt_at=?, last_error=? WHERE id=?",
            (status, attempts, next_at, error, event["id"]),
        )
        self.db.commit()
        return self.get(event["id"])
