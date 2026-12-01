"""A local HTTP server for the download-retry tests (127.0.0.1 only).

Paths:
  /flaky/<n>/<code>/<key>/<file>  answers <code> to the first <n> requests for
                                  <key>, then 200 with PAYLOAD
  /always/<code>/<key>/<file>     always answers <code>
  /ok/<key>/<file>                always answers 200 with PAYLOAD
  /count/<key>                    the number of requests seen for <key>

Code 618 is answered as "618 jwt:expired", like GitHub's release-asset host.
Writes the port it listens on to the file named by its only argument.
"""

import http.server
import sys
import threading

PAYLOAD = b"gizmosql download retry test payload\n"

_counts: dict[str, int] = {}
_lock = threading.Lock()


class Handler(http.server.BaseHTTPRequestHandler):
    def _count(self, key: str) -> int:
        with _lock:
            _counts[key] = _counts.get(key, 0) + 1
            return _counts[key]

    def _answer(self, code: int, body: bytes) -> None:
        reason = "jwt:expired" if code == 618 else None
        self.send_response(code=code, message=reason)
        self.send_header(keyword="Content-Type", value="application/octet-stream")
        self.send_header(keyword="Content-Length", value=str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 (http.server naming)
        parts = self.path.strip("/").split("/")
        if parts[0] == "count" and len(parts) == 2:
            with _lock:
                count = _counts.get(parts[1], 0)
            self._answer(code=200, body=str(count).encode())
        elif parts[0] == "flaky" and len(parts) == 5:
            failures, code, key = int(parts[1]), int(parts[2]), parts[3]
            if self._count(key=key) <= failures:
                self._answer(code=code, body=b"transient failure\n")
            else:
                self._answer(code=200, body=PAYLOAD)
        elif parts[0] == "always" and len(parts) >= 4:
            self._count(key=parts[2])
            self._answer(code=int(parts[1]), body=b"permanent failure\n")
        elif parts[0] == "ok" and len(parts) == 3:
            self._count(key=parts[1])
            self._answer(code=200, body=PAYLOAD)
        else:
            self._answer(code=404, body=b"not found\n")

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        sys.stderr.write("flaky_server: " + (format % args) + "\n")


def main() -> None:
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    with open(sys.argv[1], "w") as port_file:
        port_file.write(str(server.server_address[1]))
    server.serve_forever()


if __name__ == "__main__":
    main()
