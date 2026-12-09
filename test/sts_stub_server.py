#!/usr/bin/env python3
"""A local STS stub for #2123 Part 2: AssumeRoleWithWebIdentity over HTTPS.

Answers POST / with an application/x-www-form-urlencoded body. Every request is
logged as one JSON line to --log: the method, the path, and every form field,
the WebIdentityToken included, so a suite can check what was sent. The stub's
own log is the place the token is meant to reach; a suite greps the SERVER's
log to prove it never reaches that one.

A normal reply carries --akid, --secret and --token as the credentials, with an
Expiration --expires-in seconds from now (negative for one already past). The
switches below each break the reply one way, for the refusal arms:

  --error CODE:MESSAGE   reply 403 with an STS <ErrorResponse> naming them
  --oversize N           reply 200 with a body of N bytes of padding first
  --oversize-after N     with --oversize: answer the first N calls normally, and
                         pad only the calls after them (#2427 review B1)
  --missing ELEMENT      leave one element (AccessKeyId, SecretAccessKey,
                         SessionToken or Expiration) out of <Credentials>
  --entity               declare an entity in a DOCTYPE and write the access
                         key id as a reference to it, so a reader that expands
                         entities finds a key and one that does not finds none
  --status500            reply 500 with a plain body
  --stall SECONDS        wait this long before answering, for the cancel arm
  --stall-after N        with --stall: answer the first N calls at once, and
                         stall only the calls after them
  --body-file PATH       reply with this file's bytes, re-read on every request,
                         so one stub serves a hand-written reply per arm (#2420)
  --status-file PATH     with --body-file: the reply's status, from this file
                         when it exists, else 200. A 204 or 304 has no body.
  --creds-file FILE      (#2123 Part 3) issue a NEW credential on every call:
                         the access key id, secret and token get the call's
                         number appended. Each is appended to FILE as
                         "akid<TAB>secret<TAB>token<TAB>stop" for the S3 fixture's
                         --sigv4-creds-file, stop being now + --stop-after
  --stop-after SECONDS   when the S3 fixture stops accepting a credential, counted
                         from the moment it is issued. A suite sets it to the
                         credential's real lifetime (--expires-in), or shorter to
                         pin when a client must already have renewed
  --later-expires-in SECONDS
                         credentials after the first expire this long after they
                         are issued, and the S3 fixture accepts them for all of
                         that time, so one renewal is all a read needs
  --fail-after N         answer calls after the Nth with --error's reply, or with
                         a 403 AccessDenied when --error is not given

It prints READY once listening. Written fresh for pgColumnar.
"""
import argparse
import time
import datetime
import http.server
import json
import ssl
import sys
import threading
import urllib.parse


def credentials_xml(args, akid, secret, token, expires_in):
    exp = (datetime.datetime.now(datetime.timezone.utc)
           + datetime.timedelta(seconds=expires_in)).strftime("%Y-%m-%dT%H:%M:%SZ")
    parts = {
        "AccessKeyId": "&ak;" if args.entity else akid,
        "SecretAccessKey": secret,
        "SessionToken": token,
        "Expiration": exp,
    }
    inner = "".join(f"<{k}>{v}</{k}>" for k, v in parts.items() if k != args.missing)
    doctype = ""
    if args.entity:
        doctype = f'<!DOCTYPE r [<!ENTITY ak "{args.akid}">]>'
    return (f'<?xml version="1.0" encoding="UTF-8"?>{doctype}'
            '<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
            '<AssumeRoleWithWebIdentityResult>'
            f'<Credentials>{inner}</Credentials>'
            '<SubjectFromWebIdentityToken>system:serviceaccount:db:pg</SubjectFromWebIdentityToken>'
            '</AssumeRoleWithWebIdentityResult>'
            '<ResponseMetadata><RequestId>pgc-stub</RequestId></ResponseMetadata>'
            '</AssumeRoleWithWebIdentityResponse>')


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *a):
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n).decode("utf-8", "replace")
        form = {k: v[0] for k, v in urllib.parse.parse_qs(body, keep_blank_values=True).items()}
        rec = {"method": "POST", "path": self.path,
               "content_type": self.headers.get("Content-Type", ""), **form}
        with open(self.server.args.log, "a") as f:
            f.write(json.dumps(rec) + "\n")
        a = self.server.args
        with self.server.lock:
            self.server.calls += 1
            n = self.server.calls
        if a.stall and n > a.stall_after:
            time.sleep(a.stall)
        failing = a.error or (a.fail_after and n > a.fail_after)
        if a.fail_after and n <= a.fail_after:
            failing = False
        if a.body_file:
            with open(a.body_file, "rb") as f:
                out = f.read()
            status = 200
            try:
                with open(a.status_file) as f:
                    status = int(f.read().strip() or 200)
            except (OSError, TypeError, ValueError):
                pass
            if status in (204, 304):
                self.send_response(status)
                self.end_headers()
                return
        elif a.status500:
            out, status = b"internal error", 500
        elif failing:
            code, _, msg = (a.error or "AccessDenied:the stub refuses this call").partition(":")
            out = ('<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
                   f'<Error><Type>Sender</Type><Code>{code}</Code><Message>{msg}</Message></Error>'
                   '<RequestId>pgc-stub</RequestId></ErrorResponse>').encode()
            status = 403
        else:
            akid, secret, token = a.akid, a.secret, a.token
            expires_in, stop_after = a.expires_in, a.stop_after
            if a.later_expires_in is not None and n > 1:
                expires_in = stop_after = a.later_expires_in
            if a.creds_file:
                akid, secret, token = f"{a.akid}{n}", f"{a.secret}-{n}", f"{a.token}-{n}"
                with self.server.lock, open(a.creds_file, "a") as f:
                    f.write(f"{akid}\t{secret}\t{token}\t{time.time() + stop_after:.3f}\n")
            out = credentials_xml(a, akid, secret, token, expires_in).encode()
            if a.oversize and n > a.oversize_after:
                out = b"<!--" + b"x" * a.oversize + b"-->" + out
            status = 200
        self.send_response(status)
        self.send_header("Content-Type", "text/xml")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    def do_GET(self):
        self.send_response(405)
        self.send_header("Content-Length", "0")
        self.end_headers()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--log", required=True)
    ap.add_argument("--tls-cert", required=True)
    ap.add_argument("--tls-key", required=True)
    ap.add_argument("--akid", default="ASIASTSSTUBKEY")
    ap.add_argument("--secret", default="sts-stub-secret")
    ap.add_argument("--token", default="sts-stub-session-token")
    ap.add_argument("--expires-in", type=int, default=3600)
    ap.add_argument("--error")
    ap.add_argument("--oversize", type=int, default=0)
    ap.add_argument("--oversize-after", type=int, default=0)
    ap.add_argument("--missing", choices=["AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration"])
    ap.add_argument("--entity", action="store_true")
    ap.add_argument("--status500", action="store_true")
    ap.add_argument("--stall", type=float, default=0)
    ap.add_argument("--stall-after", type=int, default=0)
    ap.add_argument("--creds-file")
    ap.add_argument("--stop-after", type=float, default=3600)
    ap.add_argument("--fail-after", type=int, default=0)
    ap.add_argument("--later-expires-in", type=int)
    ap.add_argument("--body-file")
    ap.add_argument("--status-file")
    args = ap.parse_args()
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    srv.args = args
    srv.calls = 0
    srv.lock = threading.Lock()
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(args.tls_cert, args.tls_key)
    srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    print("READY", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    sys.exit(main())
