"""Config from the environment, the start-URL allowlist, and private-address blocking."""
import io
import ssl
import sys
from types import ModuleType, SimpleNamespace

import pytest
import requests
from urllib3 import connection

from i2cc_scraper import downloader, netguard, scraper
from i2cc_scraper.config import Config
from i2cc_scraper.netguard import UnsafeURLError, validate_start_url

PUBLIC_IP = '93.184.216.34'
GUARDED = Config(retry_backoff=0, retry_jitter=0, crawl_delay=0, block_private_addresses=True)


@pytest.fixture
def fake_dns(monkeypatch):
    """Resolve names from a table instead of DNS (unknown names don't resolve)."""
    table = {}

    def resolve(host):
        if host not in table:
            raise netguard.socket.gaierror('no such host')
        return [(None, None, None, '', (table[host], 0))]
    monkeypatch.setattr(netguard, '_resolve', resolve)
    return table


@pytest.fixture
def transport(monkeypatch):
    state = SimpleNamespace(dns={}, lookups=[], connects=[], sent=[], responses=[], tls=[])
    socket = netguard.socket

    def resolve(host, port, *args, **kwargs):
        state.lookups.append(host)
        if host not in state.dns:
            raise socket.gaierror('no such host')
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, '', (ip, port))
                for ip in state.dns[host]]

    class Socket:
        def __init__(self, *args):
            pass

        def setsockopt(self, *args):
            pass

        def settimeout(self, timeout):
            pass

        def connect(self, address):
            state.connects.append(address)

        def sendall(self, data):
            state.sent.append(bytes(data))

        def makefile(self, *args):
            return io.BytesIO(state.responses.pop(0))

        def close(self):
            pass

    def wrap(*, sock, server_hostname, cert_reqs, **kwargs):
        state.tls.append((server_hostname, cert_reqs))
        return sock, True

    monkeypatch.setattr(socket, 'getaddrinfo', resolve)
    monkeypatch.setattr(socket, 'socket', Socket)
    monkeypatch.setattr(connection, '_ssl_wrap_socket_and_match_hostname', wrap)
    return state


def ok_response(body):
    return f'HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n'.encode() + body


# --- Config ---------------------------------------------------------------------------------

def test_config_from_env():
    config = Config.from_env({'I2CC_TIMEOUT': '60', 'I2CC_RETRIES': '5',
                              'I2CC_BLOCK_PRIVATE_ADDRESSES': 'no',
                              'I2CC_ALLOWED_START_DOMAINS': 'Internet2.edu, incommon.org',
                              'UNRELATED': 'x'})
    assert (config.timeout, config.retries, config.block_private_addresses) == (60.0, 5, False)
    assert config.allowed_start_domains == ('internet2.edu', 'incommon.org')
    assert config.user_agent == Config().user_agent  # unset: default


@pytest.mark.parametrize('name, value', [('I2CC_RETRIES', 'three'),
                                         ('I2CC_BLOCK_PRIVATE_ADDRESSES', 'maybe')])
def test_config_from_env_rejects_bad_values(name, value):
    with pytest.raises(ValueError, match=name):
        Config.from_env({name: value})


# --- start URLs -----------------------------------------------------------------------------

@pytest.mark.parametrize('url', [
    'http://127.0.0.1/', 'http://localhost:8080/', 'http://10.0.3.7/', 'http://192.168.1.1/',
    'http://169.254.169.254/latest/meta-data/',  # cloud metadata endpoint
    'http://[::1]/', 'http://[::ffff:127.0.0.1]/', 'http://[fec0::1]/', 'http://0.0.0.0/',
    'http://224.0.0.1/',
])
def test_private_addresses_are_refused(fake_dns, url):
    fake_dns['localhost'] = '127.0.0.1'
    with pytest.raises(UnsafeURLError, match='private or internal'):
        validate_start_url(url, GUARDED)


@pytest.mark.parametrize('url', ['ftp://internet2.edu/', 'file:///etc/passwd', 'javascript:x',
                                 'https:///no-host'])
def test_only_http_urls_with_a_host(url):
    with pytest.raises(UnsafeURLError):
        validate_start_url(url, GUARDED)


def test_allowed_start_domains(fake_dns):
    config = Config(allowed_start_domains=('internet2.edu',))
    for host in ('internet2.edu', 'www.internet2.edu', 'spaces.at.internet2.edu',
                 'internet2.edu.evil.com', 'evilinternet2.edu'):
        fake_dns[host] = PUBLIC_IP
    for ok in ('https://internet2.edu/', 'https://www.internet2.edu/cloud-forum/',
               'https://spaces.at.internet2.edu/x'):
        assert validate_start_url(ok, config) == ok
    for bad in ('https://internet2.edu.evil.com/', 'https://evilinternet2.edu/'):
        with pytest.raises(UnsafeURLError, match='not an allowed domain'):
            validate_start_url(bad, config)


def test_crawl_refuses_a_disallowed_start_url():
    config = Config(allowed_start_domains=('internet2.edu',), block_private_addresses=False)
    with pytest.raises(UnsafeURLError):
        scraper.crawl_for_ingest('https://example.com/', 1, config=config)


def test_direct_asset_links_skip_the_allowlist():
    """A staff member may submit a YouTube or Drive link directly: it isn't crawled."""
    config = Config(allowed_start_domains=('internet2.edu',))
    results = scraper.crawl_for_ingest('https://www.youtube.com/watch?v=VIDEO1', 1, config=config)
    assert [r.type for r in results] == ['youtube']


# --- every request, including redirects ----------------------------------------------------

def test_crawling_the_local_server_is_refused_when_guarded(site):
    site.page('/', '<p>internal</p>')
    with pytest.raises(UnsafeURLError):
        scraper.crawl_for_ingest(site.url('/'), 1, config=GUARDED)
    assert site.hits['/'] == 0


def test_https_redirects_keep_the_validated_address_and_original_tls_name(transport):
    transport.dns.update({'first.test': [PUBLIC_IP], 'second.test': ['8.8.8.8']})
    transport.responses = [
        b'HTTP/1.1 302 Found\r\nLocation: https://second.test/next\r\n'
        b'Content-Length: 0\r\nConnection: close\r\n\r\n',
        ok_response(b'ok'),
    ]
    with scraper.new_session(GUARDED) as session:
        assert session.get('https://first.test/start').content == b'ok'
    assert transport.lookups == ['first.test', 'second.test']
    assert transport.connects == [(PUBLIC_IP, 443), ('8.8.8.8', 443)]
    assert [name for name, _ in transport.tls] == transport.lookups
    assert all(requirements in ('CERT_REQUIRED', ssl.CERT_REQUIRED)
               for _, requirements in transport.tls)
    assert b'Host: first.test\r\n' in b''.join(transport.sent)
    assert b'Host: second.test\r\n' in b''.join(transport.sent)


@pytest.mark.parametrize('answers, error', [
    (None, 'Could not resolve'),
    ([], 'Could not resolve'),
    ([PUBLIC_IP, '127.0.0.1'], 'private or internal'),
])
def test_redirect_destination_must_have_only_public_addresses(transport, answers, error):
    transport.dns['first.test'] = [PUBLIC_IP]
    if answers is not None:
        transport.dns['second.test'] = answers
    transport.responses = [b'HTTP/1.1 302 Found\r\nLocation: http://second.test/next\r\n'
                           b'Content-Length: 0\r\nConnection: close\r\n\r\n']
    with scraper.new_session(GUARDED) as session, pytest.raises(UnsafeURLError, match=error):
        session.get('http://first.test/start')
    assert transport.connects == [(PUBLIC_IP, 80)]


def test_guarded_requests_refuse_a_proxy(transport):
    transport.dns.update({'first.test': [PUBLIC_IP], 'proxy.test': [PUBLIC_IP]})
    transport.responses.append(ok_response(b'ok'))
    with scraper.new_session(GUARDED) as session, pytest.raises(UnsafeURLError, match='Proxies'):
        session.get('http://first.test/start', proxies={'http': 'http://proxy.test'})
    assert transport.connects == []


def test_config_from_env_accepts_floats_for_float_fields():
    config = Config.from_env({'I2CC_TIMEOUT': '2.5', 'I2CC_RETRY_AFTER_MAX': '0.5'})
    assert (config.timeout, config.retry_after_max) == (2.5, 0.5)


@pytest.fixture
def guarded_youtube(monkeypatch, transport):
    module = ModuleType('yt_dlp')
    module.utils = SimpleNamespace(DownloadError=type('YtDlpError', (Exception,), {}))
    networking = ModuleType('yt_dlp.networking')
    handler = ModuleType('yt_dlp.networking._requests')
    state = SimpleNamespace(options=[], download=[], info={})

    class RequestsRH:
        def _create_instance(self, cookiejar, legacy_ssl_support=None):
            session = requests.Session()
            session.trust_env = False
            return session

    class YoutubeDL:
        def __init__(self, options):
            state.options.append(options)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def build_request_director(self, handlers, preferences=None):
            assert len(handlers) == 1
            return handlers[0]()

        def extract_info(self, url, download):
            state.download.append(download)
            with self.build_request_director([RequestsRH])._create_instance(None) as session:
                session.get(url).raise_for_status()
            return state.info

    module.YoutubeDL = YoutubeDL
    handler.RequestsRH = RequestsRH
    monkeypatch.setitem(sys.modules, 'yt_dlp', module)
    monkeypatch.setitem(sys.modules, 'yt_dlp.networking', networking)
    monkeypatch.setitem(sys.modules, 'yt_dlp.networking._requests', handler)
    transport.dns.update({'www.youtube.com': [PUBLIC_IP], 'media.test': ['8.8.8.8']})
    transport.responses.append(ok_response(b'metadata'))
    return state


def test_guarded_youtube_extracts_metadata_and_streams_vtt_and_media(
        store, guarded_youtube, transport, monkeypatch):
    monkeypatch.setattr('shutil.which', lambda name: '/usr/local/bin/' + name)
    guarded_youtube.info.update({
        'url': 'http://media.test/video', 'protocol': 'http', 'ext': 'mp4',
        'requested_subtitles': {'en': {'url': 'http://media.test/captions', 'ext': 'vtt'}},
    })
    transport.responses.extend([ok_response(b'WEBVTT\n'), ok_response(b'video')])
    result = downloader.download('https://www.youtube.com/watch?v=VIDEO1', store, config=GUARDED)
    assert result.status == 'new'
    assert [store.path(file).read_bytes() for file in result.files] == [b'video', b'WEBVTT\n']
    assert guarded_youtube.download == [False]
    assert guarded_youtube.options[0]['js_runtimes'] == {'deno': {}}
    assert guarded_youtube.options[0]['remote_components'] == []
    assert transport.lookups == ['www.youtube.com', 'media.test', 'media.test']
    assert transport.connects == [(PUBLIC_IP, 443), ('8.8.8.8', 80), ('8.8.8.8', 80)]


def test_guarded_youtube_does_not_download_segmented_formats(store, guarded_youtube, transport):
    guarded_youtube.info.update({'url': 'http://media.test/stream', 'protocol': 'm3u8_native'})
    transport.responses.append(ok_response(b'metadata'))
    result = downloader.download('https://www.youtube.com/watch?v=VIDEO1', store, config=GUARDED)
    assert (result.status, result.reason) == ('failed', 'not_downloadable')
    assert guarded_youtube.download == [False]
    assert transport.connects == [(PUBLIC_IP, 443)]


# --- YouTube is never crawled ------------------------------------------------------------------

VIDEO_LINKS = ['https://www.youtube.com/watch?v=VIDEO1', 'https://youtu.be/VIDEO1',
               'https://music.youtube.com/watch?v=VIDEO1', 'https://www.youtube.com/v/VIDEO1',
               'https://www.youtube.com/watch?v=VIDEO1&list=PL1&index=2']
OTHER_YOUTUBE = ['https://www.youtube.com/playlist?list=PL1', 'https://www.youtube.com/@internet2',
                 'https://www.youtube.com/channel/UC1', 'https://www.youtube.com/results?search_query=x',
                 'https://www.youtube.com/', 'https://studio.youtube.com/']


@pytest.fixture
def no_page_fetches(monkeypatch):
    """Fail if the crawler tries to read any page."""
    def fetch(url, *args, **kwargs):
        raise AssertionError(f'tried to fetch {url}')
    monkeypatch.setattr(scraper, 'fetch', fetch)


@pytest.mark.parametrize('url', VIDEO_LINKS)
def test_a_video_link_is_not_crawled_just_returned_as_a_video(no_page_fetches, url):
    results = scraper.crawl_for_ingest(url, 2)
    assert [(r.url, r.type) for r in results] == [(url, 'youtube')]
    assert scraper.scrape(url).type == 'youtube' and scraper.find_urls(url) == []


@pytest.mark.parametrize('url', OTHER_YOUTUBE)
def test_other_youtube_pages_are_refused_not_crawled(no_page_fetches, url):
    for call in (lambda: scraper.crawl_for_ingest(url, 1), lambda: scraper.crawl(url, 1),
                 lambda: scraper.scrape(url), lambda: scraper.find_urls(url)):
        with pytest.raises(UnsafeURLError, match='never crawled'):
            call()


def test_youtube_is_refused_even_when_it_is_an_allowed_domain():
    config = Config(allowed_start_domains=('youtube.com',), block_private_addresses=False)
    with pytest.raises(UnsafeURLError, match='never crawled'):
        validate_start_url('https://www.youtube.com/playlist?list=PL1', config)


def test_a_link_to_a_youtube_page_is_not_followed_even_if_youtube_is_allowed(site):
    """The test server would answer a request for a YouTube URL with a connection error that the
    no-internet guard turns into a failure -- so this also proves nothing was requested."""
    site.page('/', '<a href="https://www.youtube.com/playlist?list=PL1">Playlist</a>'
                   '<a href="/about/">About</a>')
    site.page('/about/', '<p>About.</p>')
    results = scraper.crawl_for_ingest(site.url('/'), 2, allowed_domains=['127.0.0.1', 'youtube.com'])
    urls = {r.url.replace(site.base, '') for r in results}
    assert urls == {'/', '/about/'}
