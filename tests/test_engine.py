import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from engine import MAX_ATTEMPTS, WebhookEngine, backoff_seconds, sign_payload


def make(sender):
    return WebhookEngine(db_path=":memory:", secret="s", sender=sender)


def test_backoff_doubles_and_caps():
    assert [backoff_seconds(i) for i in (1, 2, 3, 4)] == [1, 2, 4, 8]
    assert backoff_seconds(20) == 60


def test_signature_is_stable_and_secret_dependent():
    assert sign_payload("a", "{}") == sign_payload("a", "{}")
    assert sign_payload("a", "{}") != sign_payload("b", "{}")


def test_successful_delivery():
    seen = []
    engine = make(lambda url, payload, headers: seen.append(headers) or 200)
    event, created = engine.submit("http://x/hook", {"a": 1}, now=0)
    assert created
    [result] = engine.process_due(now=0)
    assert result["status"] == "delivered" and result["attempts"] == 1
    assert seen[0]["X-Webhook-Signature"]  # signed


def test_idempotency_key_never_duplicates():
    engine = make(lambda *a: 200)
    first, _ = engine.submit("http://x", {"a": 1}, idempotency_key="k1", now=0)
    second, created = engine.submit("http://x", {"a": 1}, idempotency_key="k1", now=0)
    assert first["id"] == second["id"] and created is False
    assert len(engine.list_events()) == 1


def test_failure_retries_with_backoff_then_dead_letters():
    engine = make(lambda *a: 500)
    event, _ = engine.submit("http://x", {}, now=0)
    now = 0
    for attempt in range(1, MAX_ATTEMPTS + 1):
        [result] = engine.process_due(now=now)
        assert result["attempts"] == attempt
        if attempt < MAX_ATTEMPTS:
            assert result["status"] == "pending"
            assert engine.process_due(now=now) == []  # not due yet
            now = result["next_attempt_at"]
    assert result["status"] == "dead" and result["last_error"] == "HTTP 500"


def test_network_exception_is_a_failure_not_a_crash():
    def boom(*a):
        raise ConnectionError("down")

    engine = make(boom)
    engine.submit("http://x", {}, now=0)
    [result] = engine.process_due(now=0)
    assert result["status"] == "pending" and "down" in result["last_error"]


def test_api_submit_and_status(tmp_path, monkeypatch):
    monkeypatch.setenv("WEBHOOK_DB", str(tmp_path / "t.db"))
    import importlib

    import main

    importlib.reload(main)
    from fastapi.testclient import TestClient

    client = TestClient(main.app)
    r = client.post("/events", json={"url": "http://x", "payload": {"a": 1},
                                     "idempotency_key": "k"})
    assert r.status_code == 202
    event_id = r.json()["id"]
    assert client.get(f"/events/{event_id}").json()["status"] == "pending"
    assert client.get("/events/nope").status_code == 404
