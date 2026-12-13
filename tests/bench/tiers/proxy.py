#!/usr/bin/env python3
"""Only path-to-vhost adaptation; included in OpenWorkers server CPU/RSS totals."""
import http.client, http.server, os, sys
class Proxy(http.server.BaseHTTPRequestHandler):
    protocol_version='HTTP/1.1'
    def do_GET(self):
        parts=self.path.split('/',3)
        if len(parts)<4 or parts[1]!='s': self.send_error(404); return
        conn=http.client.HTTPConnection('127.0.0.1',int(sys.argv[2]),timeout=60)
        try:
            conn.request('GET','/'+parts[3],headers={'Host':parts[2]+'.tiers.local'})
            resp=conn.getresponse(); data=resp.read(); self.send_response(resp.status)
            self.send_header('Content-Length',str(len(data)))
            for key in ('content-type','server-timing'):
                if resp.getheader(key): self.send_header(key,resp.getheader(key))
            self.end_headers(); self.wfile.write(data)
        except OSError: self.send_error(502)
        finally: conn.close()
    def log_message(self,*args): pass
http.server.ThreadingHTTPServer((os.getenv('BIND','127.0.0.1'),int(sys.argv[1])),Proxy).serve_forever()
