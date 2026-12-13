#!/usr/bin/env python3
"""fakehttp: a snapshot-only reference data service (standard library only).

  GET /bdp?tickers=A,B&flds=X,Y
      -> {"data":[{"ticker":A,"field":X,"value":V} | {"ticker":..,"field":..,"error":"unknown security"}]}
  GET /health -> {"ok": true}

Reads the same data/data.json as the fake terminal.

Failure switches:
  --delay-ms N        sleep before every answer
  --fail-every N      every Nth /bdp request returns HTTP 500
  --unknown TICKER    pretend this ticker doesn't exist (repeatable)
"""

import argparse
import json
import logging
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

log = logging.getLogger("fakehttp")


def make_handler(data, args):
    count = {"n": 0}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *a):
            log.info("%s %s", self.address_string(), fmt % a)

        def reply(self, code, body):
            raw = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            url = urlparse(self.path)
            if url.path == "/health":
                return self.reply(200, {"ok": True})
            if url.path != "/bdp":
                return self.reply(404, {"error": "not found"})
            if args.delay_ms:
                time.sleep(args.delay_ms / 1000)
            count["n"] += 1
            if args.fail_every and count["n"] % args.fail_every == 0:
                return self.reply(500, {"error": "injected failure"})
            q = parse_qs(url.query)
            tickers = [t for v in q.get("tickers", []) for t in v.split(",") if t]
            fields = [f for v in q.get("flds", []) for f in v.split(",") if f]
            out = []
            for t in tickers:
                for f in fields:
                    v = data.get((t, f))
                    if v is None or t in args.unknown:
                        out.append({"ticker": t, "field": f, "error": "unknown security or field"})
                    else:
                        out.append({"ticker": t, "field": f, "value": v})
            self.reply(200, {"data": out})

    return Handler


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9100)
    ap.add_argument("--data", default="data/data.json")
    ap.add_argument("--delay-ms", type=int, default=0)
    ap.add_argument("--fail-every", type=int, default=0)
    ap.add_argument("--unknown", action="append", default=[])
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s fakehttp %(levelname)s %(message)s")
    with open(args.data) as fh:
        data = {(i["ticker"], i["field"]): i["value"] for i in json.load(fh)["instruments"]}
    srv = ThreadingHTTPServer((args.host, args.port), make_handler(data, args))
    log.info("listening on http://%s:%d", args.host, args.port)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
