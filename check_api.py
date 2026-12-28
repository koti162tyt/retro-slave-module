"""Офлайн-проверка retro-slave-module.

Без сети и токенов: upstream Token Harbor подменяется заглушкой
http.client.HTTPSConnection, а модуль поднимается на 127.0.0.1.
Код выхода 0 — все проверки прошли.
"""

from __future__ import annotations

import contextlib
import http.client
import io
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

MODULE = Path(__file__).resolve().parent
if str(MODULE) not in sys.path:
    sys.path.insert(0, str(MODULE))

import relay  # noqa: E402

fails: list[tuple[str, str]] = []
passed = 0


def check(name: str, condition: bool, detail: str = "") -> None:
    global passed
    if condition:
        passed += 1
        print(f"OK   {name}", flush=True)
    else:
        fails.append((name, detail))
        print(f"FAIL {name}: {detail}", flush=True)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def reset_stats() -> None:
    with relay._stats_lock:
        relay._stats["requests"] = 0
        relay._stats["errors"] = 0


def hget(headers: dict, name: str):
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return None


def http_request(port: int, method: str, path: str, data: bytes | None = None,
                 headers: dict | None = None, timeout: float = 10.0):
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        data=data,
        method=method,
        headers=headers or {},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, dict(response.headers), response.read()
    except urllib.error.HTTPError as error:
        return error.code, dict(error.headers), error.read()


class FakeResponse:
    def __init__(self, status: int = 200, headers: list | None = None,
                 parts: list[bytes] | None = None) -> None:
        self.status = status
        self._headers = list(headers or [])
        self._parts = list(parts or [])
        self.closed = False

    def getheaders(self) -> list:
        return list(self._headers)

    def read1(self, n: int = -1) -> bytes:
        if not self._parts:
            return b""
        return self._parts.pop(0)

    def close(self) -> None:
        self.closed = True


@contextlib.contextmanager
def fake_upstream(response_factory):
    """Подменяет HTTPSConnection: запросы в Token Harbor никуда не уходят."""
    calls: list[dict] = []
    original = http.client.HTTPSConnection

    class FakeConnection:
        def __init__(self, host, timeout=None, context=None) -> None:
            self.host = host
            self._response = None

        def request(self, method, target, body=None, headers=None) -> None:
            calls.append({
                "method": method,
                "target": target,
                "body": body,
                "headers": dict(headers or {}),
                "host": self.host,
            })
            self._response = response_factory()
            if isinstance(self._response, BaseException):
                raise self._response

        def getresponse(self):
            return self._response

        def close(self) -> None:
            pass

    http.client.HTTPSConnection = FakeConnection
    try:
        yield calls
    finally:
        http.client.HTTPSConnection = original


def raw_exchange(port: int, request_bytes: bytes, timeout: float = 10.0) -> bytes:
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.sendall(request_bytes)
        chunks: list[bytes] = []
        while True:
            data = sock.recv(4096)
            if not data:
                break
            chunks.append(data)
    return b"".join(chunks)


def test_read_chunked() -> None:
    check(
        "_read_chunked: обычные чанки",
        relay._read_chunked(io.BytesIO(b"4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n")) == b"Wikipedia",
    )
    check(
        "_read_chunked: расширение чанка",
        relay._read_chunked(io.BytesIO(b"4;ext=1\r\nWiki\r\n0\r\n\r\n")) == b"Wiki",
    )
    check(
        "_read_chunked: trailer после нулевого чанка",
        relay._read_chunked(io.BytesIO(b"3\r\nabc\r\n0\r\nX-Trailer: 1\r\n\r\n")) == b"abc",
    )

    bad_cases = [
        ("некорректный размер чанка", b"zz\r\nabc\r\n0\r\n\r\n"),
        ("неожиданный конец тела", b"4\r\nWiki\r\n"),
        ("неполный чанк", b"5\r\nabc"),
        ("нет CRLF после чанка", b"3\r\nabcXX0\r\n\r\n"),
    ]
    for name, raw in bad_cases:
        raised = False
        try:
            relay._read_chunked(io.BytesIO(raw))
        except ValueError:
            raised = True
        check(f"_read_chunked: {name}", raised, "ожидали ValueError")

    original_limit = relay.MAX_BODY_BYTES
    relay.MAX_BODY_BYTES = 4
    raised = False
    try:
        relay._read_chunked(io.BytesIO(b"5\r\nabcde\r\n0\r\n\r\n"))
    except ValueError:
        raised = True
    finally:
        relay.MAX_BODY_BYTES = original_limit
    check("_read_chunked: превышение MAX_BODY_BYTES", raised, "ожидали ValueError")


def test_snapshot() -> None:
    reset_stats()
    snapshot = relay._snapshot()
    check(
        "_snapshot: поля и значения",
        snapshot["service"] == "Token Harbor Relay"
        and snapshot["upstream"] == "https://tokenharbor.ai"
        and snapshot["requests"] == 0
        and snapshot["errors"] == 0
        and isinstance(snapshot["uptime_seconds"], int),
        repr(snapshot),
    )


def test_http_routes() -> None:
    reset_stats()
    server = relay.RelayServer(("127.0.0.1", 0), relay.RelayHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        status, _, body = http_request(port, "GET", "/health")
        check(
            "/health: 200 и JSON",
            status == 200 and json.loads(body) == {"status": "ok"},
            f"{status} {body!r}",
        )

        status, _, body = http_request(port, "GET", "/stats")
        stats = json.loads(body)
        check(
            "/stats: 200 и поля",
            status == 200
            and set(stats) == {"service", "uptime_seconds", "requests", "errors", "upstream"},
            f"{status} {stats!r}",
        )
        check(
            "/stats: health и stats не считаются запросами",
            stats["requests"] == 0 and stats["errors"] == 0,
            repr(stats),
        )

        with fake_upstream(lambda: FakeResponse(
            201,
            [("Content-Type", "application/json"), ("X-Upstream", "yes"),
             ("Content-Length", "5"), ("Connection", "keep-alive")],
            [b"he", b"llo"],
        )) as calls:
            status, headers, body = http_request(
                port, "POST", "/v1/chat/completions?stream=1",
                data=b'{"model":"x"}',
                headers={
                    "Authorization": "Bearer test-key",
                    "Content-Type": "application/json",
                    "Accept-Encoding": "gzip",
                    "X-Custom": "v",
                },
            )
            check("прокси: статус upstream", status == 201, f"{status} {body!r}")
            check("прокси: тело отдаётся потоком", body == b"hello", repr(body))
            check(
                "прокси: заголовки upstream и фильтрация",
                hget(headers, "X-Upstream") == "yes"
                and hget(headers, "Content-Type") == "application/json"
                and hget(headers, "Content-Length") is None,
                repr(headers),
            )
            sent = calls[-1]
            check(
                "прокси: метод, путь и query",
                sent["method"] == "POST"
                and sent["target"] == "/v1/chat/completions?stream=1",
                repr(sent),
            )
            check("прокси: тело передано", sent["body"] == b'{"model":"x"}', repr(sent["body"]))
            check(
                "прокси: Authorization сохранён",
                hget(sent["headers"], "Authorization") == "Bearer test-key",
                repr(sent["headers"]),
            )
            check(
                "прокси: hop-by-hop заголовки убраны, Accept-Encoding identity",
                hget(sent["headers"], "Host") is None
                and hget(sent["headers"], "Content-Length") is None
                and hget(sent["headers"], "Accept-Encoding") == "identity"
                and hget(sent["headers"], "X-Custom") == "v",
                repr(sent["headers"]),
            )

        with fake_upstream(lambda: OSError("boom")):
            status, _, body = http_request(
                port, "POST", "/v1/chat/completions", data=b"{}",
            )
            payload = json.loads(body)
            check(
                "прокси: ошибка upstream даёт 502",
                status == 502 and payload.get("error") == "Token Harbor unreachable",
                f"{status} {body!r}",
            )

        with fake_upstream(lambda: FakeResponse(
            200,
            [("Content-Type", "text/plain"), ("X-Upstream", "head")],
            [b"should-not-be-sent"],
        )) as calls:
            raw = raw_exchange(
                port,
                b"HEAD /v1/models HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\n"
                b"Connection: close\r\n\r\n",
            )
            head, _, rest = raw.partition(b"\r\n\r\n")
            check("HEAD: 200", b" 200 " in head, head[:200])
            check("HEAD: тело не отправлено", rest == b"", repr(rest[:100]))
            check("HEAD: заголовок upstream", b"X-Upstream: head" in head, head[:300])
            check(
                "HEAD: upstream получил HEAD",
                calls[-1]["method"] == "HEAD" and calls[-1]["target"] == "/v1/models",
                repr(calls[-1]),
            )

        with fake_upstream(lambda: FakeResponse(
            200,
            [("Content-Type", "application/json")],
            [b'{"ok":true}'],
        )) as calls:
            chunked_body = b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"
            raw = raw_exchange(
                port,
                b"POST /v1/chat/completions HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\n"
                b"Transfer-Encoding: chunked\r\n"
                b"Content-Type: application/json\r\n"
                b"Authorization: Bearer chunk-key\r\n"
                b"Connection: close\r\n\r\n" + chunked_body,
            )
            check("chunked: ответ 200", raw.startswith(b"HTTP/1.1 200"), raw[:200])
            sent = calls[-1]
            check(
                "chunked: тело собрано и передано",
                sent["body"] == b"hello world",
                repr(sent["body"]),
            )
            check(
                "chunked: Authorization сохранён",
                hget(sent["headers"], "Authorization") == "Bearer chunk-key",
                repr(sent["headers"]),
            )

        with fake_upstream(lambda: FakeResponse(200, [], [b""])):
            raw = raw_exchange(
                port,
                b"POST /v1/chat/completions HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\n"
                b"Transfer-Encoding: chunked\r\n"
                b"Connection: close\r\n\r\n"
                b"zz\r\nabc\r\n0\r\n\r\n",
            )
            check("chunked: плохое тело даёт 400", raw.startswith(b"HTTP/1.1 400"), raw[:200])
            check("chunked: 400 содержит JSON-ошибку", b"bad request body" in raw, raw[-300:])

        status, _, body = http_request(port, "GET", "/stats")
        stats = json.loads(body)
        check(
            "/stats: считает запросы и ошибки",
            stats["requests"] == 5 and stats["errors"] == 2,
            repr(stats),
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_link_call_scenario() -> None:
    """Сценарий «gh-tg-ai → шина панели → relay → Token Harbor» без сети.

    Панель при вызове соседа передаёт X-Panel-Token и X-Panel-Module,
    а клиентский ключ — в Authorization. Relay обязан донести до upstream
    метод, путь /v1/chat/completions, тело и Authorization, но не отдавать
    наружу заголовки панели и служебный panel_token.
    """
    reset_stats()
    server = relay.RelayServer(("127.0.0.1", 0), relay.RelayHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    request_body = json.dumps({
        "model": "test-model",
        "messages": [
            {"role": "system", "content": "Коротко о событии"},
            {"role": "user", "content": "Issue #1: проверка"},
        ],
        "temperature": 0.3,
        "max_tokens": 400,
        "stream": False,
    }, ensure_ascii=False).encode("utf-8")
    upstream_body = json.dumps({
        "id": "chatcmpl-test",
        "object": "chat.completion",
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "КРАТКО: тест\nСОВЕТ: ok"},
                "finish_reason": "stop",
            }
        ],
    }, ensure_ascii=False).encode("utf-8")

    try:
        # Как панель: /link/call/retro-slave-module/v1/chat/completions
        # → на локальный порт модуля приходит /v1/chat/completions.
        with fake_upstream(lambda: FakeResponse(
            200,
            [("Content-Type", "application/json"),
             ("Content-Length", str(len(upstream_body)))],
            [upstream_body[:10], upstream_body[10:]],
        )) as calls:
            status, headers, body = http_request(
                port, "POST", "/v1/chat/completions?panel_token=secret",
                data=request_body,
                headers={
                    "Authorization": "Bearer token-harbor-key",
                    "Content-Type": "application/json",
                    "X-Panel-Token": "panel-internal-secret",
                    "X-Panel-Module": "gh-tg-ai-module",
                },
            )
            sent = calls[-1]
            check(
                "шина → relay: /v1/chat/completions доходит до upstream",
                status == 200
                and sent["method"] == "POST"
                and sent["target"] == "/v1/chat/completions",
                f"{status} {sent!r}",
            )
            check(
                "шина → relay: тело запроса сохранено байт в байт",
                sent["body"] == request_body,
                f"было {request_body[:80]!r}, ушло {sent['body']!r}",
            )
            check(
                "шина → relay: Authorization клиента доходит до upstream",
                hget(sent["headers"], "Authorization") == "Bearer token-harbor-key",
                repr(sent["headers"]),
            )
            check(
                "шина → relay: заголовки панели не утекают в upstream",
                hget(sent["headers"], "X-Panel-Token") is None
                and hget(sent["headers"], "X-Panel-Module") is None,
                repr(sent["headers"]),
            )
            check(
                "шина → relay: panel_token убран из query upstream",
                sent["target"] == "/v1/chat/completions"
                and hget(sent["headers"], "Content-Type") == "application/json",
                f"target={sent['target']!r} headers={sent['headers']!r}",
            )
            check(
                "шина → relay: ответ upstream доставлен целиком",
                body == upstream_body
                and json.loads(body)["choices"][0]["message"]["content"].startswith("КРАТКО"),
                f"{status} {body[:200]!r}",
            )
            check(
                "шина → relay: Content-Type ответа сохранён",
                hget(headers, "Content-Type") == "application/json",
                repr(headers),
            )

        # Клиентский заголовок не должен подменяться заголовком панели.
        with fake_upstream(lambda: FakeResponse(200, [], [b""])) as calls:
            http_request(
                port, "POST", "/v1/chat/completions", data=b"{}",
                headers={
                    "Authorization": "Bearer correct-key",
                    "X-Panel-Token": "panel-internal-secret",
                },
            )
            check(
                "шина → relay: Authorization не перетирается X-Panel-Token",
                hget(calls[-1]["headers"], "Authorization") == "Bearer correct-key",
                repr(calls[-1]["headers"]),
            )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def wait_health(port: int, proc: subprocess.Popen, timeout: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return False
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as response:
                if response.status == 200:
                    return True
        except Exception:
            time.sleep(0.1)
    return False


def run_env_case(name: str, env_extra: dict, port: int) -> None:
    env = {
        key: value for key, value in os.environ.items()
        if key not in ("PANEL_MODULE_PORT", "PANEL_MODULE_HOST", "PORT")
    }
    env.update(env_extra)
    env["PYTHONUNBUFFERED"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"

    proc = subprocess.Popen(
        [sys.executable, "-u", str(MODULE / "relay.py")],
        cwd=str(MODULE),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    try:
        ok = wait_health(port, proc)
        if ok and os.name != "nt":
            proc.send_signal(signal.SIGTERM)
        elif ok:
            proc.terminate()
        output, _ = proc.communicate(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        output, _ = proc.communicate()
        ok = False
    except Exception as error:
        proc.kill()
        output, _ = proc.communicate()
        check(name, False, f"{type(error).__name__}: {error}")
        return

    check(name, ok, f"вывод: {output[-800:]}")
    if ok and os.name != "nt":
        check(f"{name}: штатный выход 0 по SIGTERM", proc.returncode == 0, f"код {proc.returncode}")


def test_env() -> None:
    port_panel = free_port()
    port_other = free_port()
    run_env_case(
        "env: PANEL_MODULE_PORT и PANEL_MODULE_HOST",
        {
            "PANEL_MODULE_PORT": str(port_panel),
            "PANEL_MODULE_HOST": "127.0.0.1",
            "PORT": str(port_other),
        },
        port_panel,
    )

    port_fallback = free_port()
    run_env_case(
        "env: PORT вместо PANEL_MODULE_PORT, хост по умолчанию 127.0.0.1",
        {"PORT": str(port_fallback)},
        port_fallback,
    )


def main() -> int:
    print("=== retro-slave-module: офлайн-проверка ===", flush=True)
    test_read_chunked()
    test_snapshot()
    test_http_routes()
    test_link_call_scenario()
    test_env()

    print("ИТОГ:", "все проверки прошли" if not fails else f"ПРОВАЛОВ: {len(fails)}", flush=True)
    for name, detail in fails:
        print(f"  {name}: {detail}", flush=True)
    print(f"пройдено проверок: {passed}", flush=True)
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
