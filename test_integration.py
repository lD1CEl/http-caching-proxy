#!/usr/bin/env python3
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request


def get_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for_port(host, port, proc, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"Proxy exited prematurely with code {proc.returncode}")
        try:
            with socket.create_connection((host, port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"Proxy did not listen on {host}:{port} within {timeout}s")


def main():
    proxy_bin = sys.argv[1] if len(sys.argv) > 1 else "./proxy"
    proxy_port = get_free_port()

    hits = {
        "/ok": 0,
        "/stream": 0,
        "/slow_abort": 0,
        "/notfound": 0,
        "/trunc": 0,
    }
    lock = threading.Lock()
    stream_done_event = threading.Event()

    def handle_upstream(conn):
        try:
            req = conn.recv(4096).decode(errors="ignore")
            first_line = req.splitlines()[0] if req else ""
            parts = first_line.split()
            path = parts[1] if len(parts) >= 2 else "/"

            with lock:
                if path in hits:
                    hits[path] += 1

            if path == "/ok":
                body = b"Hello Stage 5 OK!"
                conn.sendall(
                    f"HTTP/1.0 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode()
                    + body
                )
            elif path == "/stream":
                chunk = b"X" * 64
                total_body = len(chunk) * 4
                conn.sendall(
                    f"HTTP/1.0 200 OK\r\nContent-Length: {total_body}\r\n\r\n".encode()
                )
                for _ in range(4):
                    time.sleep(0.2)
                    conn.sendall(chunk)
                stream_done_event.set()
            elif path == "/slow_abort":
                conn.sendall(b"HTTP/1.0 200 OK\r\nContent-Length: 16\r\n\r\n")
                for i in range(4):
                    time.sleep(0.15)
                    conn.sendall(f"SEG{i}".encode())
            elif path == "/notfound":
                body = b"Not Found Body"
                conn.sendall(
                    f"HTTP/1.0 404 Not Found\r\nContent-Length: {len(body)}\r\n\r\n".encode()
                    + body
                )
            elif path == "/trunc":
                conn.sendall(
                    b"HTTP/1.0 200 OK\r\nContent-Length: 100\r\n\r\nPARTIAL_15BYTES"
                )
        finally:
            conn.close()

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(32)
    up_port = srv.getsockname()[1]

    def accept_loop():
        while True:
            try:
                c, _ = srv.accept()
                threading.Thread(target=handle_upstream, args=(c,), daemon=True).start()
            except OSError:
                break

    threading.Thread(target=accept_loop, daemon=True).start()

    proxy_proc = subprocess.Popen(
        [proxy_bin, str(proxy_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )

    try:
        wait_for_port("127.0.0.1", proxy_port, proxy_proc)
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": f"http://127.0.0.1:{proxy_port}"})
        )

        # 1. 200 OK caching
        for _ in range(2):
            with opener.open(f"http://127.0.0.1:{up_port}/ok", timeout=5) as r:
                assert r.status == 200
                assert r.read() == b"Hello Stage 5 OK!"
        assert hits["/ok"] == 1, f"Expected 1 hit for /ok, got {hits['/ok']}"
        print("[1/8] 200 OK caching: PASS")

        # 2. Real-time concurrent streaming (clients receive data before upstream finishes)
        stream_done_event.clear()
        client_results = [None, None, None]
        saw_before_finish = [False, False, False]

        def stream_client(idx):
            s = socket.create_connection(("127.0.0.1", proxy_port), timeout=5)
            s.sendall(
                f"GET http://127.0.0.1:{up_port}/stream HTTP/1.0\r\nHost: 127.0.0.1:{up_port}\r\n\r\n".encode()
            )
            chunks = []
            while True:
                data = s.recv(4096)
                if not data:
                    break
                if not stream_done_event.is_set() and b"X" in data:
                    saw_before_finish[idx] = True
                chunks.append(data)
            s.close()
            raw = b"".join(chunks)
            _, _, body = raw.partition(b"\r\n\r\n")
            client_results[idx] = body

        threads = [threading.Thread(target=stream_client, args=(i,)) for i in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        expected_stream = b"X" * 256
        for i, body in enumerate(client_results):
            assert body == expected_stream, f"Stream client {i} got {len(body)} bytes"
        assert any(saw_before_finish), "Expected streaming before upstream EOF"
        assert hits["/stream"] == 1, f"Expected 1 hit for /stream, got {hits['/stream']}"
        print("[2/8] Real-time concurrent streaming: PASS")

        # 3. Client disconnect mid-stream does NOT abort downloader
        s1 = socket.create_connection(("127.0.0.1", proxy_port), timeout=5)
        s1.sendall(
            f"GET http://127.0.0.1:{up_port}/slow_abort HTTP/1.0\r\nHost: 127.0.0.1:{up_port}\r\n\r\n".encode()
        )
        first = s1.recv(128)
        assert len(first) > 0
        s1.close()

        time.sleep(0.8)
        with opener.open(f"http://127.0.0.1:{up_port}/slow_abort", timeout=5) as r:
            assert r.read() == b"SEG0SEG1SEG2SEG3"
        assert hits["/slow_abort"] == 1, f"Expected 1 hit for /slow_abort, got {hits['/slow_abort']}"
        print("[3/8] Mid-stream client disconnect resilience: PASS")

        # 4. 404 Not Found is delivered cleanly but NOT cached
        for _ in range(2):
            try:
                opener.open(f"http://127.0.0.1:{up_port}/notfound", timeout=5)
                assert False, "Expected HTTP 404"
            except urllib.error.HTTPError as e:
                assert e.code == 404
                assert e.read() == b"Not Found Body"
        assert hits["/notfound"] == 2, f"Expected 2 hits for /notfound, got {hits['/notfound']}"
        print("[4/8] Non-200 (404) not cached: PASS")

        # 5. Truncated 200 OK (Content-Length mismatch) NOT cached
        for _ in range(2):
            s = socket.create_connection(("127.0.0.1", proxy_port), timeout=5)
            s.sendall(
                f"GET http://127.0.0.1:{up_port}/trunc HTTP/1.0\r\nHost: 127.0.0.1:{up_port}\r\n\r\n".encode()
            )
            buf = b""
            while True:
                chunk = s.recv(4096)
                if not chunk:
                    break
                buf += chunk
            s.close()
            assert b"PARTIAL_15BYTES" in buf
        assert hits["/trunc"] == 2, f"Expected 2 hits for /trunc, got {hits['/trunc']}"
        print("[5/8] Truncated Content-Length not cached: PASS")

        # 6. Unsupported method -> 501 Not Implemented
        s = socket.create_connection(("127.0.0.1", proxy_port), timeout=5)
        s.sendall(
            f"POST http://127.0.0.1:{up_port}/ok HTTP/1.0\r\nHost: 127.0.0.1:{up_port}\r\n\r\n".encode()
        )
        resp = s.recv(1024)
        s.close()
        assert resp.startswith(b"HTTP/1.0 501"), f"Unexpected 501 response: {resp!r}"
        print("[6/8] Unsupported method (501): PASS")

        # 7. Malformed request -> 400 Bad Request
        s = socket.create_connection(("127.0.0.1", proxy_port), timeout=5)
        s.sendall(b"BADREQUEST\r\n\r\n")
        resp = s.recv(1024)
        s.close()
        assert resp.startswith(b"HTTP/1.0 400"), f"Unexpected 400 response: {resp!r}"
        print("[7/8] Malformed request (400): PASS")

        # 8. Graceful shutdown via SIGINT
        proxy_proc.send_signal(signal.SIGINT)
        out, _ = proxy_proc.communicate(timeout=5)
        assert proxy_proc.returncode == 0, f"Expected exit code 0, got {proxy_proc.returncode}\n{out}"
        assert "Сервер корректно остановлен" in out, out
        print("[8/8] Graceful SIGINT shutdown: PASS")

        print(f"All 8 integration tests PASSED for {proxy_bin}!")
    finally:
        if proxy_proc.poll() is None:
            proxy_proc.kill()
            proxy_proc.wait()
        srv.close()


if __name__ == "__main__":
    main()
