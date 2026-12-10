import re
from typing import Optional
from urllib.parse import parse_qs, urlparse

YOUTUBE = 'youtube'
PANOPTO = 'panopto'
GOOGLE_DRIVE = 'google_drive'
FILE = 'file'  # a document/media file on any other site, recognized by its extension


class SourceRule:
    def __init__(self, kind: str, hosts: tuple[str, ...], path: re.Pattern[str], query_param: Optional[str] = None):
        self.kind = kind
        self.hosts = hosts
        self.path = path
        self.query_param = query_param


YOUTUBE_HOSTS = ('youtube.com', '*.youtube.com', 'youtube-nocookie.com', '*.youtube-nocookie.com')
DRIVE_HOSTS = ('drive.google.com',)

# A query parameter, when specified, must have a nonempty value.
SOURCE_RULES = (
    SourceRule(YOUTUBE, YOUTUBE_HOSTS, re.compile(r'^/watch/*\Z'), 'v'),
    SourceRule(YOUTUBE, YOUTUBE_HOSTS, re.compile(r'^/(?:embed|shorts|live|v)/[\w-]+')),
    SourceRule(YOUTUBE, ('youtu.be',), re.compile(r'^/[\w-]+')),
    SourceRule(PANOPTO, ('*.panopto.com', '*.panopto.eu'), re.compile(r'/Pages/(?:Viewer|Embed)\.aspx$', re.I), 'id'),
    SourceRule(GOOGLE_DRIVE, ('docs.google.com',),
               re.compile(r'^/(?:presentation|document|spreadsheets|file)/d/[\w-]+')),
    SourceRule(GOOGLE_DRIVE, DRIVE_HOSTS, re.compile(r'^/file/d/[\w-]+')),
    SourceRule(GOOGLE_DRIVE, DRIVE_HOSTS, re.compile(r'^/drive/(?:u/\d+/)?folders/[\w-]+')),
    SourceRule(GOOGLE_DRIVE, DRIVE_HOSTS, re.compile(r'^/(?:open|uc|folderview|embeddedfolderview)\Z'), 'id'),
)

ASSET_TYPES = frozenset(rule.kind for rule in SOURCE_RULES) | {FILE}

FILE_EXTENSIONS = frozenset({
    'pdf', 'ppt', 'pptx', 'pps', 'ppsx', 'doc', 'docx', 'xls', 'xlsx', 'odp', 'odt', 'ods', 'rtf',
    'mp4', 'm4v', 'mov', 'webm', 'mp3', 'm4a', 'wav',
})

# Content-Types of the files above, for links whose URL has no telling extension (e.g.
# "/download?id=7"): the crawler and downloader recognize them by the server's answer instead.
MIME_EXTENSIONS = {
    'application/pdf': 'pdf',
    'application/vnd.ms-powerpoint': 'ppt',
    'application/vnd.openxmlformats-officedocument.presentationml.presentation': 'pptx',
    'application/vnd.openxmlformats-officedocument.presentationml.slideshow': 'ppsx',
    'application/msword': 'doc',
    'application/vnd.openxmlformats-officedocument.wordprocessingml.document': 'docx',
    'application/vnd.ms-excel': 'xls',
    'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet': 'xlsx',
    'application/vnd.oasis.opendocument.presentation': 'odp',
    'application/vnd.oasis.opendocument.text': 'odt',
    'application/vnd.oasis.opendocument.spreadsheet': 'ods',
    'application/rtf': 'rtf', 'text/rtf': 'rtf',
    'video/mp4': 'mp4', 'video/x-m4v': 'm4v', 'video/quicktime': 'mov', 'video/webm': 'webm',
    'audio/mpeg': 'mp3', 'audio/mp4': 'm4a', 'audio/x-m4a': 'm4a',
    'audio/wav': 'wav', 'audio/x-wav': 'wav', 'audio/wave': 'wav',
}

DOMAIN_REGEX = re.compile(r'^(?:https?://)?(?:[^@/\n?#]+@)?(?:www\.)?([^:/\n?#]+)', re.IGNORECASE)


def get_domain(url: str) -> str:
    match = DOMAIN_REGEX.match(url.strip())
    return match.group(1).lower() if match else ''


def _matches_host(domain: str, hosts: tuple[str, ...]) -> bool:
    return domain in hosts or any(host.startswith('*.') and domain.endswith(host[1:]) for host in hosts)


def is_youtube_host(url: str) -> bool:
    """Also recognize channels and playlists so the crawler can skip those JavaScript pages."""
    domain = get_domain(url)
    return any(rule.kind == YOUTUBE and _matches_host(domain, rule.hosts) for rule in SOURCE_RULES)


def classify_url(url: str) -> Optional[str]:
    domain = get_domain(url)
    rules = [rule for rule in SOURCE_RULES if _matches_host(domain, rule.hosts)]
    if rules:
        path, query = _path_and_query(url)
        for rule in rules:
            if rule.path.search(path) and (rule.query_param is None or query.get(rule.query_param)):
                return rule.kind
        return None
    if domain and file_extension(url) in FILE_EXTENSIONS:
        return FILE
    return None


def _build_youtube_id(url: str) -> str:
    domain = get_domain(url)
    path, query = _path_and_query(url)

    if domain == 'youtu.be':
        video = path.strip('/').split('/')[0]
    elif path.rstrip('/') == '/watch':
        video = query['v'][0]
    else:  # /embed/<id>, /shorts/<id>, /live/<id>, /v/<id>
        video = path.split('/')[2]
    return f'{YOUTUBE}:{video}'

def _build_panopto_id(url: str) -> str:
    _, query = _path_and_query(url)

    return f'{PANOPTO}:{query["id"][0].lower()}'

def _build_google_drive_id(url: str) -> str:
    path, query = _path_and_query(url)

    match = re.search(r'/(?:d|folders)/([\w-]+)', path)
    return f'{GOOGLE_DRIVE}:{match.group(1) if match else query["id"][0]}'

ID_FUNCTION_MAP = {YOUTUBE: _build_youtube_id, PANOPTO: _build_panopto_id, GOOGLE_DRIVE: _build_google_drive_id}

def asset_id(url: str) -> Optional[str]:
    """A stable identity for a video/document, so different links to the same one match:
    'youtube:<video id>', 'panopto:<session id>', 'google_drive:<file or folder id>'. None for
    FILE links and anything else (compare those by URL)."""
    kind = classify_url(url)
    if kind is None or kind == FILE:
        return None

    id_function = ID_FUNCTION_MAP[kind]

    if id_function is None:
        return None

    return id_function(url)

def file_extension(url: str) -> str:
    """Lowercase extension of the path's last segment: '.../Slides.PDF?dl=1' -> 'pdf'."""
    last = _path_and_query(url)[0].rstrip('/').rsplit('/', 1)[-1]
    return last.rsplit('.', 1)[-1].lower() if '.' in last else ''


def extension_for_mime(content_type: str) -> str:
    """The FILE_EXTENSIONS extension for a Content-Type header ('application/pdf; x=y' -> 'pdf'),
    or '' if it isn't one of our document/media types."""
    return MIME_EXTENSIONS.get(content_type.split(';', 1)[0].strip().lower(), '')


def _path_and_query(url: str) -> tuple[str, dict[str, list[str]]]:
    """The URL's path and parsed query string. Scheme-less URLs ('youtu.be/abc') work too."""
    if '://' not in url:
        url = 'https://' + url.lstrip('/')
    parsed = urlparse(url.strip())
    return parsed.path, parse_qs(parsed.query)
