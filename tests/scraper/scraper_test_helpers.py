import json
import subprocess
import sys
from pathlib import Path

from i2cc_scraper.config import Config


FIXTURES = Path(__file__).parent / 'fixtures'
PACKAGE_ROOT = Path(__file__).parents[2] / 'src' / 'scraper'


def fixture_html(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


OK_PAGE = b'<html><main>ok</main></html>'


def flaky(failures: int, status: int = 503, headers: dict | None = None):
    """A route that fails `failures` times with `status`, then serves OK_PAGE."""
    def handler(request, hit):
        if hit <= failures:
            request._send(status, {'Content-Type': 'text/html', **(headers or {})}, b'busy')
        else:
            request._send(200, {'Content-Type': 'text/html'}, OK_PAGE)
    return handler


def etag_route(etag: str, body: bytes, seen: list):
    """A file with an ETag that answers If-None-Match with 304. seen collects the requests'
    If-None-Match headers."""
    def handler(request, hit):
        seen.append(request.headers.get('If-None-Match'))
        if request.headers.get('If-None-Match') == etag:
            request.send_response(304)
            request.send_header('ETag', etag)
            request.end_headers()
        else:
            request._send(200, {'Content-Type': 'application/pdf', 'ETag': etag}, body)
    return handler


def run_cli(args: list[str], tmp_path: Path, env: dict | None = None) -> tuple[int, list, str]:
    """Run i2cc-download in a subprocess with a store in tmp_path, allowed to reach the local
    test server: (exit code, JSON results, stderr). env: more environment variables."""
    env = {'I2CC_BLOCK_PRIVATE_ADDRESSES': '0', 'I2CC_CRAWL_DELAY': '0', 'PATH': '/usr/bin:/bin',
           'HOME': str(tmp_path), 'PYTHONPATH': str(PACKAGE_ROOT), **(env or {})}
    run = subprocess.run([sys.executable, '-m', 'i2cc_scraper.downloader', *args,
                          '--out', str(tmp_path / 'store')],
                         capture_output=True, text=True, env=env, cwd=tmp_path, timeout=60)
    return run.returncode, json.loads(run.stdout or '[]'), run.stderr


TEST_CONFIG = Config(retry_backoff=0, retry_jitter=0, crawl_delay=0,
                     block_private_addresses=False)
