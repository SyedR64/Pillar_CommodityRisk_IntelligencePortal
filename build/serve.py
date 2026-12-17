"""Preview the site on this computer: python3 build/serve.py [port]. Nothing is cached, and film can be skipped through."""
import functools, os, re, sys
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

class Handler(SimpleHTTPRequestHandler):
    def end_headers(self):
        self.send_header('Cache-Control', 'no-store')
        super().end_headers()

    def do_GET(self):
        # browsers ask for part of a film when you skip ahead; the built-in handler always sends the whole file
        want = re.fullmatch(r'bytes=(\d+)-(\d*)', self.headers.get('Range') or ''); path = self.translate_path(self.path)
        if not want or not os.path.isfile(path): return super().do_GET()
        size = os.path.getsize(path); a = int(want[1]); b = min(int(want[2] or size - 1), size - 1)
        if a > b: return self.send_error(416)
        self.send_response(206)
        for k, v in (('Content-Type', self.guess_type(path)), ('Accept-Ranges', 'bytes'), ('Content-Range', f'bytes {a}-{b}/{size}'), ('Content-Length', str(b - a + 1))): self.send_header(k, v)
        self.end_headers()
        try:
            with open(path, 'rb') as f:
                f.seek(a); left = b - a + 1
                while left > 0:
                    part = f.read(min(left, 1 << 18))
                    if not part: break
                    self.wfile.write(part); left -= len(part)
        except (BrokenPipeError, ConnectionResetError): pass   # the browser moved on to another part

    def log_message(self, *a): pass

class Server(ThreadingHTTPServer):
    request_queue_size = 128; daemon_threads = True

if __name__ == '__main__':
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8791
    print(f'http://localhost:{port}', flush=True)
    Server(('127.0.0.1', port), functools.partial(Handler, directory=ROOT)).serve_forever()
