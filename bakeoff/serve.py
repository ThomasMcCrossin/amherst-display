#!/usr/bin/env python3
"""Static server for the board: the tailnet gallery (default) or the Game TV deploy dir.
Usage: serve.py [port] [host] [root]. Never serves raw API caches."""
import functools, http.server, os, sys

ROOT = sys.argv[3] if len(sys.argv) > 3 else os.path.dirname(os.path.abspath(__file__))

class Handler(http.server.SimpleHTTPRequestHandler):
    def do_GET(self):
        route = self.path.split('?')[0]
        if route.startswith(('/data/raw', '/serve.py')):
            self.send_error(404); return
        if route == '/data/overnight-storylines.json':
            # A missing curated feed is a normal state before the first accepted game.
            # Open before writing the headers so an atomic rollback cannot race an exists check.
            try:
                with open(os.path.join(ROOT, 'data', 'overnight-storylines.json'), 'rb') as source:
                    payload = source.read()
            except FileNotFoundError:
                payload = b'null'
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        super().do_GET()
    def end_headers(self):
        self.send_header('Cache-Control', 'no-store')
        super().end_headers()

port = int(sys.argv[1]) if len(sys.argv) > 1 else 8794
host = sys.argv[2] if len(sys.argv) > 2 else '127.0.0.1'
http.server.ThreadingHTTPServer((host, port), functools.partial(Handler, directory=ROOT)).serve_forever()
