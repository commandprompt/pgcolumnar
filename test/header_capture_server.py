#!/usr/bin/env python3
"""A capture endpoint for the request bytes the object-store module sends (#2410).

It is not an S3 store. It accepts any number of connections, keeps the raw bytes of
each request head (everything up to the first blank line, or what arrived before the
peer stopped sending), appends them to --log, and answers every request with
403 AccessDenied and Connection: close. The suites read the log to count the request
heads that carry a path, and to look for bytes a request must never carry.

Each request head in the log is followed by the line REQUEST-END. A connection
that sends nothing is not logged, so a client refused after it connected but before
it wrote a byte adds nothing.

Usage: header_capture_server.py --port P --log FILE    (prints READY once bound)
"""
import argparse
import socket
import socketserver
import threading

LOCK = threading.Lock()
BODY = (b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>AccessDenied</Code>'
        b"<Message>capture endpoint</Message></Error>")


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        conn = self.request
        conn.settimeout(3)
        data = b""
        try:
            while b"\r\n\r\n" not in data and len(data) < 65536:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                data += chunk
        except (socket.timeout, OSError):
            pass
        if not data:
            return
        head = data.split(b"\r\n\r\n", 1)[0]
        with LOCK, open(ARGS.log, "ab") as f:
            f.write(head + b"\nREQUEST-END\n")
        try:
            conn.sendall(b"HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\n"
                         b"Content-Length: %d\r\nConnection: close\r\n\r\n%s" % (len(BODY), BODY))
        except OSError:
            pass


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--log", required=True)
    ARGS = ap.parse_args()
    open(ARGS.log, "ab").close()
    srv = Server(("127.0.0.1", ARGS.port), Handler)
    print("READY", flush=True)
    srv.serve_forever()
