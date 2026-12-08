#!/usr/bin/env python3
# Hermetic Apache Iceberg REST Catalog fixture, for test/iceberg_rest.sh
# (#388 phase 7). It answers the read-only subset the pgColumnar REST client
# speaks -- GET /v1/config, loadTable, and listing -- and it VERIFIES the
# Authorization: Bearer header, so a green read proves the C client and an
# independent server agree on the request the same way the SigV4 fixture proves
# the signer. No third-party catalog, no container: the suite runs in CI.
#
# It never logs the token value (only whether an Authorization header was
# present), so the suite can assert both "the token was sent" (the server would
# 401 otherwise) and "the token never appears in any log".
#
# Endpoints:
#   GET /v1/config[?warehouse=...]                 -> {"defaults":{},"overrides":{...}}
#   GET /v1/namespaces[?parent=...]                -> {"namespaces":[["db"],...]}
#   GET /v1/namespaces/{ns}/tables                 -> {"identifiers":[...]}
#   GET /v1/namespaces/{ns}/tables/{table}         -> loadTable {metadata-location,...}
# with an optional {prefix} after /v1/ when --prefix is given, exactly as a real
# catalog splices the config-returned prefix. A prefix may hold a '/', such as
# catalogs/main; it is matched on the raw path, so a client that sends it as one
# encoded segment (catalogs%2Fmain) gets a 404 (#1793).
#
# Namespaces (#1793). --namespace may be multi-level, dot-separated (db.x); the
# catalog serves it, every ancestor of it, and each --extra-namespace. The list
# without ?parent= returns only the top level, as the REST spec says; ?parent=
# returns the direct children of that namespace. The levels of a namespace are
# joined with the separator the catalog advertises in /v1/config:
#   --namespace-separator %2E   advertise "%2E" (as Apache Iceberg 1.12 does),
#                               and answer 400 to any path that holds %1F, as
#                               its Jetty does ("Suspicious Path Character").
# Other catalog behaviours:
#   --prefix-in-defaults        put the prefix in config "defaults", not "overrides"
#   --warehouse W               answer 400 to /v1/config unless ?warehouse=W
#   --page-size N               return list results N at a time with a
#                               next-page-token, even when no pageToken was sent
#   --extra-table T             list T in the table's namespace as well
#   --namespace-levels J        serve the namespace whose levels are the JSON
#                               array J, in place of --namespace. A level may
#                               hold a dot: '["db.x"]' is one level (#1865).
#   --top-level-all             list every namespace, at every level, when no
#                               ?parent= is given (not what the spec says)
#   --ignore-parent             answer ?parent= as if it were absent
#   --honour-empty-parent       read an empty ?parent= as the namespace [""],
#                               as the Apache Iceberg REST catalog does (#1922).
#                               Without it, an empty ?parent= means no parent.
#   --parent-status N           answer HTTP N to any ?parent= request
#   --config-json J             answer /v1/config with the JSON text J
#   --bad-page-token same|cycle return every list item on the first page, then
#                               page tokens that never end: "same" repeats one
#                               token, "cycle" goes A, B, A, B, ...
#   --padded-pages N:BYTES      return every list item on the first of N pages,
#                               each page padded with an unread BYTES-long
#                               string, and a fresh page token until the Nth
#
# Special table names drive the failure arms:
#   forbidden  loadTable answers 403 with an ErrorModel message (#1820).
#   failing    loadTable answers 500 with an ErrorModel message (#1820).
#   deepjson   loadTable answers 500 with a body nested too deep to parse (#1820).
#   hugejson   loadTable answers 200 with 1,000,100 empty arrays (#2434).
#   badjson    loadTable answers 500 with a body that starts with "{" and is cut
#              off, so it is not JSON; the client reports the status (#1820).
#   toobig   loadTable answers 200 with a huge Content-Length and no body, so a
#            client honoring a response cap refuses before reading it.
#   closedelim  loadTable answers 200 with Connection: close and neither
#            Content-Length nor chunked framing, so the body ends when the server
#            closes the connection (RFC 9112 section 6.3, rule 8). The Apache
#            Iceberg REST catalog frames any reply over about 32 KB this way when
#            the client sends Connection: close (#1787). The body is padded past
#            the client's 64 KB receive buffer so it arrives in several reads.
#   closebig loadTable answers the same close-delimited way with a body larger
#            than the client's 64 MB REST response cap, so a client that reads to
#            end of stream must still refuse once the body passes the cap.
#
# Written fresh for pgColumnar. Reuses no upstream test harness.

import argparse
import json
import sys
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ARGS = None
SERVED = ()     # the levels of the namespace that holds the table


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *a):     # silence stderr chatter
        pass

    # ---- helpers ----------------------------------------------------------
    def _logline(self, verb, path):
        # AUTH=yes/no ONLY -- never the token value.
        has_auth = "yes" if self.headers.get("Authorization") else "no"
        with open(ARGS.log, "a") as fh:
            fh.write("%s %s AUTH=%s\n" % (verb, path, has_auth))

    def _send_json(self, status, obj):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _auth_ok(self):
        # When --token is set, every resource requires exactly "Bearer <token>".
        if not ARGS.token:
            return True
        got = self.headers.get("Authorization", "")
        return got == ("Bearer " + ARGS.token)

    def _unauthorized(self):
        self._send_json(401, {"error": {"message": "not authorized",
                                        "type": "NotAuthorizedException",
                                        "code": 401}})

    def _not_found(self, msg, kind="NoSuchTableException"):
        # The spec's ErrorModel. The type tells a missing namespace from a
        # missing table, and the message reaches the client's errdetail (#1820).
        self._send_json(404, {"error": {"message": msg,
                                        "type": kind,
                                        "code": 404}})

    def _sep(self):
        # the advertised separator, decoded: "%2E" -> ".", default "%1F" -> 0x1F
        return urllib.parse.unquote(ARGS.namespace_separator or "%1F")

    def _all_namespaces(self):
        out = set()
        for levels in [SERVED] + [tuple(ns.split(".")) for ns in ARGS.extra_namespace or []]:
            for i in range(1, len(levels) + 1):
                out.add(levels[:i])
        return out

    def _page(self, key, items, query):
        # A list result, cut into pages when --page-size is set. The token is the
        # offset of the next page. Without --page-size, everything in one reply.
        start = 0
        tok = query.get("pageToken", [""])[0]
        if ARGS.padded_pages:
            n, size = (int(x) for x in ARGS.padded_pages.split(":"))
            i = int(tok[1:]) if tok.startswith("p") else 0
            nxt = f"p{i + 1}" if i + 1 < n else None
            self._send_json(200, {key: [] if i else items, "next-page-token": nxt,
                                  "x-padding": "a" * size})
            return
        if ARGS.bad_page_token:
            if ARGS.bad_page_token == "same":
                nxt = "T"
            else:
                nxt = "B" if tok == "A" else "A"
            self._send_json(200, {key: [] if tok else items, "next-page-token": nxt})
            return
        if tok:
            try:
                start = int(tok)
            except ValueError:
                self._send_json(400, {"error": {"message": "bad pageToken",
                                                "type": "BadRequestException",
                                                "code": 400}})
                return
        size = ARGS.page_size if ARGS.page_size > 0 else len(items) + 1
        page = items[start:start + size]
        nxt = str(start + size) if start + size < len(items) else None
        self._send_json(200, {key: page, "next-page-token": nxt})

    def _strip_prefix(self, rest):
        # rest is the path after "/v1/". Consume the optional {prefix} segment.
        if ARGS.prefix:
            want = ARGS.prefix.strip("/") + "/"
            if not rest.startswith(want):
                return None
            rest = rest[len(want):]
        return rest

    # ---- routing ----------------------------------------------------------
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        # log the full request target (path + any query) so a test can assert a
        # query parameter such as ?warehouse=; routing still uses the bare path.
        self._logline("GET", self.path)

        if not path.startswith("/v1/"):
            self._not_found("no such path")
            return
        if not self._auth_ok():
            self._unauthorized()
            return

        # /v1/config is not under the prefix (the client calls it to LEARN the
        # prefix), so handle it before stripping.
        if path == "/v1/config":
            if ARGS.bad_config:
                # a hostile/broken catalog: config is not a JSON object. The
                # client must refuse this, not walk it as key/value pairs.
                self._send_json(200, [])
                return
            if ARGS.warehouse:
                got = urllib.parse.parse_qs(parsed.query).get("warehouse", [""])[0]
                if got != ARGS.warehouse:
                    self._send_json(400, {"error": {
                        "message": "warehouse %r is required" % ARGS.warehouse,
                        "type": "BadRequestException", "code": 400}})
                    return
            if ARGS.config_json:
                self._send_json(200, json.loads(ARGS.config_json))
                return
            overrides = {}
            defaults = {}
            if ARGS.prefix:
                (defaults if ARGS.prefix_in_defaults else overrides)["prefix"] = \
                    ARGS.prefix.strip("/")
            if ARGS.namespace_separator:
                overrides["namespace-separator"] = ARGS.namespace_separator
            self._send_json(200, {"defaults": defaults, "overrides": overrides})
            return

        # An advertised separator other than %1F: refuse a %1F path the way the
        # Apache Iceberg 1.12 REST catalog's Jetty does.
        if (ARGS.namespace_separator and ARGS.namespace_separator.upper() != "%1F"
                and "%1F" in path.upper()):
            self._send_json(400, {"error": {"message": "Suspicious Path Character",
                                            "type": "BadRequestException",
                                            "code": 400}})
            return

        rest = self._strip_prefix(path[len("/v1/"):])
        if rest is None:
            self._not_found("bad prefix")
            return

        query = urllib.parse.parse_qs(parsed.query)
        if rest == "namespaces":
            known = self._all_namespaces()
            parent = query.get("parent", [""])[0]
            if parent and ARGS.parent_status:
                self._send_json(ARGS.parent_status, {"error": {
                    "message": "parent is not supported", "type": "BadRequestException",
                    "code": ARGS.parent_status}})
                return
            if ARGS.ignore_parent:
                parent = ""
            asked_empty = (ARGS.honour_empty_parent and not ARGS.ignore_parent and not parent and
                           "parent" in
                           urllib.parse.parse_qs(parsed.query, keep_blank_values=True))
            if parent or asked_empty:
                ptuple = tuple(parent.split(self._sep()))
                if ptuple not in known:
                    self._not_found("no such namespace %s" % parent)
                    return
                kids = [n for n in known
                        if len(n) == len(ptuple) + 1 and n[:len(ptuple)] == ptuple]
            elif ARGS.top_level_all:
                kids = list(known)
            else:
                kids = [n for n in known if len(n) == 1]
            self._page("namespaces", [list(n) for n in sorted(kids)], query)
            return

        parts = rest.split("/")
        # namespaces/{ns}/tables  and  namespaces/{ns}/tables/{table}
        if len(parts) >= 3 and parts[0] == "namespaces" and parts[2] == "tables":
            # split the levels on the advertised separator, then decode each.
            # The levels are compared as a tuple, so ("db.x",) and ("db", "x")
            # differ (#1865); ns is only their dot-joined name for messages.
            levels = tuple(urllib.parse.unquote(parts[1]).split(self._sep()))
            ns = ".".join(levels)
            if len(parts) == 3:
                # Only the namespace this catalog serves has tables. Echoing any
                # namespace back let a client that ignored its namespace argument
                # list "events" anyway.
                if levels != SERVED:
                    self._not_found("no such namespace %s" % ns,
                                    "NoSuchNamespaceException")
                    return
                self._page("identifiers",
                           [{"namespace": list(levels), "name": t}
                            for t in [ARGS.table] + (ARGS.extra_table or [])], query)
                return
            table = urllib.parse.unquote(parts[3])
            self._load_table(ns, table, levels)
            return

        self._not_found("no such resource")

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        self._logline("POST", path)     # never logs the body, so no secret leaks
        if path != "/v1/oauth/tokens" or not ARGS.oauth_client_id:
            self._not_found("no such path")
            return
        n = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(n).decode() if n > 0 else ""
        form = urllib.parse.parse_qs(body)

        def one(k):
            v = form.get(k, [""])
            return v[0] if v else ""
        # client-credentials grant: the id and secret must match exactly. A wrong
        # secret is 401, which the client maps to 28000 with no secret in the log.
        if (one("grant_type") == "client_credentials"
                and one("client_id") == ARGS.oauth_client_id
                and one("client_secret") == ARGS.oauth_client_secret):
            self._send_json(200, {"access_token": ARGS.token,
                                  "token_type": "bearer", "expires_in": 3600})
        else:
            self._unauthorized()

    def _send_close_delimited(self, chunks):
        # no Content-Length, no Transfer-Encoding: the close ends the body.
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        try:
            for chunk in chunks:
                self.wfile.write(chunk)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass                        # the client stopped reading at its cap

    def _load_table(self, ns, table, levels):
        # Error replies with the spec's ErrorModel (#1820): the client must put
        # the catalog's message in its error detail for every status it maps.
        if table == "forbidden":
            self._send_json(403, {"error": {
                "message": "no read access to %s.forbidden" % ns,
                "type": "ForbiddenException", "code": 403}})
            return
        if table == "failing":
            self._send_json(500, {"error": {
                "message": "catalog backend unavailable",
                "type": "ServiceFailureException", "code": 500}})
            return
        if table == "deepjson":
            # a 500 whose body nests arrays a million deep and never closes. The
            # client's JSON parser runs out of stack before it sees the end, and
            # that error must reach the client, not be dropped as "not JSON".
            body = b'{"error": {"message": "deep", "nest": ' + b"[" * 1000000
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if table == "badjson":
            # a 500 whose body opens like an ErrorModel and stops mid-string. It
            # passes the client's "starts with {" pre-check, so only the parse
            # rejects it, and that parse error must be dropped, not raised.
            body = b'{"error": {"message": "half'
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if table == "closedelim":
            pad = [{"snapshot-id": i, "summary": {"operation": "append"}}
                   for i in range(4000)]
            body = json.dumps({
                "metadata-location": ARGS.metadata_location,
                "metadata": {"format-version": 2, "location": ARGS.table_location,
                             "snapshots": pad},
                "config": {},
            }).encode()
            self._send_close_delimited([body])
            return
        if table == "closebig":
            # 65 MB of a JSON string, sent in 1 MB writes, never completed.
            head = b'{"metadata-location": "' + ARGS.metadata_location.encode() + \
                b'", "metadata": {"pad": "'
            self._send_close_delimited([head] + [b"x" * (1 << 20)] * 65)
            return
        if table == "hugejson":
            # a loadTable reply of about 3 MB holding 1,000,100 empty arrays:
            # parsed whole it would take a few hundred MB, and a reply at the
            # 64 MiB cap 5 GB, so the client refuses it before building it (#2434)
            body = b'{"metadata-location": "' + ARGS.metadata_location.encode() + \
                b'", "metadata": {"pgc-pad": [' + b",".join([b"[]"] * 1000100) + b']}, "config": {}}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if table == "toobig":
            # advertise a body far larger than any sane response cap, send none:
            # a client honoring the cap must refuse on the advertised length.
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", "100000000")
            self.end_headers()
            return
        # levels arrive split on the advertised separator by do_GET
        if levels != SERVED:
            self._not_found("no such namespace %s" % ns,
                            "NoSuchNamespaceException")
            return
        if table != ARGS.table:
            self._not_found("no such table %s.%s" % (ns, table))
            return
        config = {}
        # vended storage credentials: the client must sign its S3 reads with
        # these, not with any ambient environment credential.
        if ARGS.vend_key:
            config["s3.access-key-id"] = ARGS.vend_key
            config["s3.secret-access-key"] = ARGS.vend_secret
            config["s3.region"] = ARGS.vend_region
            if ARGS.vend_endpoint:
                config["s3.endpoint"] = ARGS.vend_endpoint
            elif ARGS.vend_empty_endpoint:
                config["s3.endpoint"] = ""
            if ARGS.vend_token:
                config["s3.session-token"] = ARGS.vend_token
            # the region under the Java client's key instead (#2410)
            if ARGS.vend_client_region:
                del config["s3.region"]
                config["client.region"] = ARGS.vend_client_region
        resp = {
            "metadata-location": ARGS.metadata_location,
            "metadata": {"format-version": 2, "location": ARGS.table_location},
            "config": config,
        }
        # storage-credentials array form (newer spec), longest-prefix selected by
        # the client. When --storage-cred-prefix is given, offer TWO entries: a
        # deliberately wrong catch-all and the correct, more specific one, so a
        # green read proves longest-prefix selection, and the flat config is wrong
        # as well, so it proves the array was read at all.
        if ARGS.storage_cred_prefix and ARGS.vend_key:
            # The flat config is wrong too: a reader that ignored the array and
            # used the flat config would otherwise read with the right creds.
            resp["config"] = dict(config, **{"s3.access-key-id": "WRONGFLATKEY",
                                             "s3.secret-access-key": "wrong-flat-secret"})
            resp["storage-credentials"] = [
                {"prefix": "s3://", "config": {
                    "s3.access-key-id": "WRONGKEY",
                    "s3.secret-access-key": "wrong-secret",
                    "s3.region": ARGS.vend_region,
                    "s3.endpoint": ARGS.vend_endpoint}},
                {"prefix": ARGS.storage_cred_prefix, "config": config},
            ]
        # --storage-cred PREFIX=good|bad|akidonly|secretonly, repeatable (#1820):
        # an explicit storage-credentials array. "good" is the vended key, "bad"
        # a key the SigV4 fixture refuses with 403, "akidonly" a key id with no
        # secret and "secretonly" a secret with no key id. Neither of the last
        # two vends a usable credential, so the client must ignore them. The flat config follows --flat-config:
        # "none" (the default here) vends nothing flat, "good" the vended key.
        # A reader that matched one entry against the metadata-location only, or
        # fell back to ambient for a path no entry covers, reads where it must not.
        if ARGS.storage_cred:
            bad = dict(config, **{"s3.access-key-id": "BADSCOPEDKEY",
                                  "s3.secret-access-key": "bad-scoped-secret"})
            entries = []
            for spec in ARGS.storage_cred:
                prefix, _, kind = spec.rpartition("=")
                if kind == "akidonly":
                    ecfg = {k: v for k, v in config.items()
                            if k != "s3.secret-access-key"}
                elif kind == "secretonly":
                    ecfg = {k: v for k, v in config.items()
                            if k != "s3.access-key-id"}
                else:
                    ecfg = config if kind == "good" else bad
                entries.append({"prefix": prefix, "config": ecfg})
            resp["storage-credentials"] = entries
            resp["config"] = config if ARGS.flat_config == "good" else {}
        self._send_json(200, resp)


def main():
    global ARGS, SERVED
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--log", required=True)
    ap.add_argument("--token", default="")
    ap.add_argument("--prefix", default="")
    ap.add_argument("--namespace", default="db")
    ap.add_argument("--namespace-levels", default="")
    ap.add_argument("--table", default="events")
    ap.add_argument("--metadata-location", required=True)
    ap.add_argument("--table-location", default="")
    ap.add_argument("--bad-config", action="store_true")
    ap.add_argument("--vend-key", default="")
    ap.add_argument("--vend-secret", default="")
    ap.add_argument("--vend-token", default="")
    ap.add_argument("--vend-region", default="")
    ap.add_argument("--vend-endpoint", default="")
    ap.add_argument("--vend-empty-endpoint", action="store_true",
                    help='vend "s3.endpoint": "" (#2407), when --vend-endpoint is empty')
    ap.add_argument("--vend-client-region", default="")
    ap.add_argument("--storage-cred-prefix", default="")
    ap.add_argument("--storage-cred", action="append", default=[])
    ap.add_argument("--flat-config", choices=["none", "good"], default="none")
    ap.add_argument("--oauth-client-id", default="")
    ap.add_argument("--oauth-client-secret", default="")
    ap.add_argument("--namespace-separator", default="")
    ap.add_argument("--extra-namespace", action="append")
    ap.add_argument("--extra-table", action="append")
    ap.add_argument("--prefix-in-defaults", action="store_true")
    ap.add_argument("--warehouse", default="")
    ap.add_argument("--page-size", type=int, default=0)
    ap.add_argument("--top-level-all", action="store_true")
    ap.add_argument("--ignore-parent", action="store_true")
    ap.add_argument("--honour-empty-parent", action="store_true")
    ap.add_argument("--parent-status", type=int, default=0)
    ap.add_argument("--config-json", default="")
    ap.add_argument("--bad-page-token", choices=["same", "cycle"], default="")
    ap.add_argument("--padded-pages", default="")
    ARGS = ap.parse_args()
    SERVED = (tuple(json.loads(ARGS.namespace_levels)) if ARGS.namespace_levels
              else tuple(ARGS.namespace.split(".")))
    open(ARGS.log, "w").close()
    httpd = ThreadingHTTPServer(("127.0.0.1", ARGS.port), Handler)
    print("READY", flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    main()
