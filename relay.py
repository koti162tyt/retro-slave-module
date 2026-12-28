"""OpenAI-совместимый ретранслятор Token Harbor.

Модуль слушает локальный порт, который выдаёт панель, и пересылает запросы
в https://tokenharbor.ai. Ключ API берётся из заголовка Authorization
клиента. Своей веб-панели и админки здесь нет.

Используется только стандартная библиотека Python, поэтому установка
зависимостей и доступ к PyPI не нужны.
"""

from __future__ import annotations

import http.client
import json
import os
import signal
import ssl
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

SERVICE_NAME = "Token Harbor Relay"
UPSTREAM_HOST = "tokenharbor.ai"
UPSTREAM_BASE = f"https://{UPSTREAM_HOST}"
STARTED_AT = time.time()

# Эти заголовки относятся к соединению, а не к самому запросу.
HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
}

# Заголовки панели Collibri: ими модули общаются с шиной и панелью.
# В Token Harbor они уходить не должны — это внутренние данные панели.
PANEL_HEADER_PREFIX = "x-panel-"

# Query-параметр панели с внутренним токеном: в upstream не пересылаем.
PANEL_QUERY_PARAMS = {"panel_token"}


def _forward_headers(items) -> dict[str, str]:
    """Заголовки запроса, которые можно отправлять в Token Harbor."""
    headers: dict[str, str] = {}
    for name, value in items:
        lower = name.lower()
        if lower in HOP_BY_HOP:
            continue
        if lower == "accept-encoding":
            continue
        if lower.startswith(PANEL_HEADER_PREFIX):
            continue
        headers[name] = value
    # Просим несжатый ответ, чтобы поток можно было отдавать как есть.
    headers["Accept-Encoding"] = "identity"
    return headers


def _forward_target(raw_path: str) -> str:
    """Путь с query для upstream без служебных параметров панели."""
    target = raw_path if raw_path.startswith("/") else f"/{raw_path}"
    parts = urlsplit(target)
    if not parts.query:
        return target
    query = [
        (name, value)
        for name, value in parse_qsl(parts.query, keep_blank_values=True)
        if name not in PANEL_QUERY_PARAMS
    ]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


_stats_lock = threading.Lock()
_stats = {
    "requests": 0,
    "errors": 0,
}


def log(message: str) -> None:
    print(f"[{SERVICE_NAME}] {message}", flush=True)


def _count(field: str) -> None:
    with _stats_lock:
        _stats[field] += 1


# Верхний предел тела запроса. Защита от чтения бесконечного потока;
# обычные chat-completion запросы намного меньше.
MAX_BODY_BYTES = 32 * 1024 * 1024


def _read_chunked(reader) -> bytes:
    """Читает тело запроса с Transfer-Encoding: chunked.

    BaseHTTPRequestHandler не декодирует его сам. Формат: размер чанка в
    hex, затем данные и CRLF; нулевой чанк завершает тело.
    """
    chunks: list[bytes] = []
    total = 0
    while True:
        line = reader.readline(65536)
        if not line:
            raise ValueError("неожиданный конец chunked-тела")
        size_text = line.split(b";", 1)[0].strip()
        try:
            size = int(size_text, 16)
        except ValueError:
            raise ValueError("некорректный размер чанка") from None
        if size == 0:
            # После нулевого чанка идут trailer-заголовки до пустой строки.
            while True:
                trailer = reader.readline(65536)
                if trailer in (b"\r\n", b"\n", b""):
                    break
            break
        total += size
        if size < 0 or total > MAX_BODY_BYTES:
            raise ValueError("тело запроса превышает допустимый размер")
        chunk = reader.read(size)
        if len(chunk) != size:
            raise ValueError("неполный чанк тела запроса")
        if reader.read(2) not in (b"\r\n", b"\n"):
            raise ValueError("после данных чанка нет CRLF")
        chunks.append(chunk)
    return b"".join(chunks)


def _snapshot() -> dict:
    with _stats_lock:
        requests = _stats["requests"]
        errors = _stats["errors"]
    return {
        "service": SERVICE_NAME,
        "uptime_seconds": int(time.time() - STARTED_AT),
        "requests": requests,
        "errors": errors,
        "upstream": UPSTREAM_BASE,
    }


class RelayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "TokenHarborRelay/1.0"

    # Панель сама пишет логи запросов.
    def log_message(self, *args) -> None:
        pass

    def _send_bytes(
        self,
        status: int,
        body: bytes,
        content_type: str = "application/octet-stream",
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for name, value in (extra_headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        # На HEAD тело не отправляем, но Content-Length остаётся корректным.
        if body and self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._send_bytes(status, body, "application/json; charset=utf-8")

    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        if path == "/health":
            self._send_json(200, {"status": "ok"})
            return
        if path == "/stats":
            self._send_json(200, _snapshot())
            return
        self._relay()

    def do_POST(self) -> None:
        self._relay()

    def do_PUT(self) -> None:
        self._relay()

    def do_DELETE(self) -> None:
        self._relay()

    def do_PATCH(self) -> None:
        self._relay()

    def do_OPTIONS(self) -> None:
        self._relay()

    def do_HEAD(self) -> None:
        self._relay()

    def _relay(self) -> None:
        _count("requests")

        length_raw = (self.headers.get("Content-Length") or "0").strip()
        try:
            length = int(length_raw)
        except ValueError:
            length = 0
        transfer_encoding = (self.headers.get("Transfer-Encoding") or "").lower()
        try:
            if "chunked" in transfer_encoding:
                body = _read_chunked(self.rfile)
            else:
                body = self.rfile.read(length) if length > 0 else None
        except ValueError as error:
            _count("errors")
            log(f"некорректное тело запроса: {error}")
            self.close_connection = True
            self._send_json(400, {"error": "bad request body", "detail": str(error)})
            return

        headers = _forward_headers(self.headers.items())
        target = _forward_target(self.path)

        connection = http.client.HTTPSConnection(
            UPSTREAM_HOST,
            timeout=300,
            context=ssl.create_default_context(),
        )

        try:
            connection.request(self.command, target, body=body, headers=headers)
            upstream = connection.getresponse()
        except Exception as error:
            _count("errors")
            log(f"ошибка обращения к {UPSTREAM_BASE}: {type(error).__name__}: {error}")
            self._send_json(
                502,
                {
                    "error": "Token Harbor unreachable",
                    "detail": f"{type(error).__name__}: {error}",
                },
            )
            connection.close()
            return

        response_headers = {
            name: value
            for name, value in upstream.getheaders()
            if name.lower() not in HOP_BY_HOP
            and name.lower() not in {"content-encoding", "content-length"}
        }

        try:
            # У upstream могут быть chunked или потоковый ответ. Проще всего
            # обозначить конец тела закрытием соединения: так не нужно
            # пересобирать chunked и не требуется заранее знать длину.
            self.close_connection = True
            self.send_response(upstream.status)
            for name, value in response_headers.items():
                self.send_header(name, value)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.end_headers()

            if self.command != "HEAD":
                while True:
                    # read1 отдаёт уже полученные байты, не дожидаясь 8 КБ.
                    # Это важно для SSE и других потоковых ответов.
                    chunk = upstream.read1(8192)
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            # Клиент закрыл соединение — это не ошибка ретранслятора.
            pass
        except (OSError, http.client.HTTPException) as error:
            # Обрыв или таймаут upstream-потока после отправки заголовков:
            # отправить новый HTTP-ответ уже нельзя, только закрыть связь.
            log(f"обрыв потока ответа: {type(error).__name__}: {error}")
        finally:
            upstream.close()
            connection.close()


class RelayServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def main() -> int:
    port_raw = (os.getenv("PANEL_MODULE_PORT") or os.getenv("PORT") or "8080").strip()
    try:
        port = int(port_raw)
    except ValueError:
        port = 8080
    host = (os.getenv("PANEL_MODULE_HOST") or "127.0.0.1").strip()

    try:
        server = RelayServer((host, port), RelayHandler)
    except OSError as error:
        log(f"не удалось занять {host}:{port}: {error}")
        return 1

    stop = threading.Event()

    def _shutdown(signum, frame) -> None:
        log(f"получен сигнал {signum} — останавливаюсь")
        stop.set()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    thread = threading.Thread(target=server.serve_forever, daemon=True, name="relay")
    thread.start()

    log(f"слушает http://{host}:{port}")
    log(f"upstream: {UPSTREAM_BASE}")

    try:
        while not stop.wait(0.5):
            pass
    except KeyboardInterrupt:
        log("прервано с клавиатуры — останавливаюсь")

    server.shutdown()
    server.server_close()
    thread.join(timeout=5)
    log("остановлен штатно")
    return 0


if __name__ == "__main__":
    sys.exit(main())