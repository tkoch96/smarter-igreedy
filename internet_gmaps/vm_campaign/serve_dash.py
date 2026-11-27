#!/usr/bin/env python3
"""Serve the geolocation run dashboards under one unguessable path; everything else is 404 (no listings).
usage: serve_dash.py <port> <token>   -> http://host:port/g-<token>/            (index of dashboards)
                                         http://host:port/g-<token>/<name>.html"""
import http.server, os, sys, html, base64, hashlib, hmac
PORT, TOKEN = int(sys.argv[1]), sys.argv[2]; ROOT = os.path.expanduser('~/geodash/pages'); PRE = f'/g-{TOKEN}/'
WRAP = '<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"></head><body>%s</body></html>'
AUTH = os.path.expanduser('~/geodash/auth')          # 'salt_hex:pbkdf2_hex' of b'user:password'; absent = no login
SALT, HASH = (open(AUTH).read().strip().split(':') if os.path.exists(AUTH) else (None, None))
OKS = set()                                          # Authorization headers already verified (PBKDF2 is slow on purpose)
def allowed(hdr):
    if HASH is None: return True
    if not hdr or not hdr.startswith('Basic '): return False
    if hdr in OKS: return True
    try: raw = base64.b64decode(hdr[6:])
    except Exception: return False
    ok = hmac.compare_digest(hashlib.pbkdf2_hmac('sha256', raw, bytes.fromhex(SALT), 200000).hex(), HASH)
    if ok: OKS.add(hdr)
    return ok
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        p = self.path.split('?')[0]
        if not p.startswith(PRE): return self.send_error(404)
        if not allowed(self.headers.get('Authorization')):
            self.send_response(401); self.send_header('WWW-Authenticate', 'Basic realm="geoloc dashboards"'); self.send_header('Content-Length', '0'); self.end_headers(); return
        if not p.startswith(PRE): return self.send_error(404)
        name = p[len(PRE):] or 'index.html'             # the one link opens the all-runs index
        files = sorted((f for f in os.listdir(ROOT) if f.endswith('.html') and f != 'index.html'), key=lambda f: -os.path.getmtime(os.path.join(ROOT, f)))
        if '/' in name or (name != 'index.html' and name not in files) or not os.path.isfile(os.path.join(ROOT, name)): return self.send_error(404)
        nav = ''
        if name != 'index.html':
            nav = ('<div style="font:13px system-ui;padding:8px 16px;display:flex;gap:10px;align-items:center;flex-wrap:wrap">'
                   '<a href="./" style="font-weight:600">&larr; All runs</a><label for="runsel">Run</label>'
                   '<select id="runsel" onchange="location.href=this.value" style="font:inherit;padding:4px 6px;max-width:100%">'
                   + ''.join(f'<option value="{html.escape(f)}"{" selected" if f == name else ""}>{html.escape(f[:-5])}</option>' for f in files)
                   + '</select></div>')
        body = WRAP % (nav + open(os.path.join(ROOT, name), encoding='utf-8').read())
        b = body.encode(); self.send_response(200); self.send_header('Content-Type', 'text/html; charset=utf-8'); self.send_header('Content-Length', str(len(b))); self.send_header('X-Robots-Tag', 'noindex'); self.end_headers(); self.wfile.write(b)
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(('0.0.0.0', PORT), H).serve_forever()
