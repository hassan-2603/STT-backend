from pathlib import Path
import pytest
from fastapi.testclient import TestClient

from app.core.config import get_settings
from app.database.session import dispose_db
from app.main import create_app


@pytest.fixture()
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "test_scanner.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    get_settings.cache_clear()
    app = create_app()
    with TestClient(app) as test_client:
        yield test_client
    import asyncio
    asyncio.run(dispose_db())
    get_settings.cache_clear()


def test_health_endpoint(client: TestClient) -> None:
    res = client.get("/api/v1/health")
    assert res.status_code == 200
    body = res.json()
    assert body["status"] == "ok"
    assert body["trading_mode"] == "PAPER"
    assert body["broker_connected"] is False


def test_scanner_config_persists(client: TestClient) -> None:
    initial = client.get("/api/v1/scanner/config")
    assert initial.status_code == 200
    assert initial.json() == {
        "targets": [390.0, 190.0, 90.0],
        "buffer": 5.0,
        "hold_seconds": 60,
        "active_expiry_index": 0,
    }

    updated = client.put(
        "/api/v1/scanner/config",
        json={"targets": [400, 200, 100], "buffer": 8, "hold_seconds": 45, "active_expiry_index": 1},
    )
    assert updated.status_code == 200
    assert updated.json() == {
        "targets": [400.0, 200.0, 100.0],
        "buffer": 8.0,
        "hold_seconds": 45,
        "active_expiry_index": 1,
    }

    fetched = client.get("/api/v1/scanner/config")
    assert fetched.status_code == 200
    assert fetched.json()["targets"] == [400.0, 200.0, 100.0]


def test_market_snapshot_never_fabricates_prices(client: TestClient) -> None:
    res = client.get("/api/v1/market/snapshot")
    assert res.status_code == 200
    data = res.json()
    assert data["broker"]["connected"] is False
    assert data["trading"]["mode"] == "PAPER"
    assert len(data["tickers"]) == 3
    for ticker in data["tickers"]:
        assert ticker["spot"] is None
        assert ticker["sparkline"] == []
    assert len(data["scanner_cells"]) == 18
    assert all(cell["status"] == "EMPTY" and cell["ltp"] is None for cell in data["scanner_cells"])


def test_websocket_ping_pong(client: TestClient) -> None:
    with client.websocket_connect("/ws/stream") as ws:
        hello = ws.receive_json()
        assert hello["type"] == "connected"
        ws.send_json({"type": "ping"})
        pong = ws.receive_json()
        assert pong["type"] == "pong"
