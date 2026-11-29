"""API simulada para la clase. Correr en una terminal aparte:  python mock_api.py

Endpoints:
  GET /posts/<id>   id 1..100 -> 200 JSON | cualquier otro id -> 404 JSON
  GET /flaky/<id>   falla 2 de cada 3 llamadas con 503 (para practicar reintentos)
Cada respuesta tarda LATENCY segundos (simula red): 50 requests secuenciales = 15 s.
"""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LATENCY = 0.3
_calls = {}
_lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def _send(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        time.sleep(LATENCY)
        parts = self.path.strip("/").split("/")
        if len(parts) == 2 and parts[1].isdigit():
            kind, n = parts[0], int(parts[1])
            if kind == "posts":
                if 1 <= n <= 100:
                    return self._send(200, {"id": n, "userId": (n - 1) // 10 + 1,
                                            "title": f"Post número {n}",
                                            "body": f"Contenido del post {n} — añadido con tildes: ñandú"})
                return self._send(404, {"error": "not found"})
            if kind == "flaky":
                with _lock:
                    _calls[n] = _calls.get(n, 0) + 1
                    attempt = _calls[n]
                if attempt % 3 != 0:
                    return self._send(503, {"error": "service unavailable", "attempt": attempt})
                return self._send(200, {"id": n, "userId": 1, "title": f"Flaky {n}",
                                        "body": f"Contenido flaky {n}", "attempt": attempt})
        self._send(404, {"error": "unknown route"})

    def log_message(self, *args):  # silenciar el log del servidor
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 256   # backlog amplio: soporta 50+ conexiones simultáneas


if __name__ == "__main__":
    srv = Server(("127.0.0.1", 8000), Handler)
    print("Mock API en http://127.0.0.1:8000  (Ctrl+C para salir)")
    srv.serve_forever()
