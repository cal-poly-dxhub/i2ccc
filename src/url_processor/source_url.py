"""Match provider links and direct files using sources.json."""
import json
import re
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from posixpath import basename, splitext
from urllib.parse import SplitResult, parse_qs, urlsplit

_HOST = re.compile(r"[a-z0-9-]+(?:\.[a-z0-9-]+)*")

# TODO: Look into deriving this automatically based on ingestion
VALID_PROCESSORS = frozenset({"process-pdf", "process-video", "process-audio", "process-text"})

@dataclass(frozen=True)
class SourceMatch:
    kind: str
    id: str | None
    subtype: str | None
    url: str

    @property
    def is_drive_folder_candidate(self) -> bool:
        # Drive /open links can point to either a file or a folder.
        return self.kind == "google_drive" and self.subtype in ("folder", "unknown")


@dataclass(frozen=True)
class _Rule:
    kind: str
    hosts: tuple[str, ...]
    path: re.Pattern
    query: str | None
    subtype: str | None
    lowercase_id: bool


def _template(url, subtypes):
    template = re.fullmatch(r"([^/?#]+)(/[^?#]*)(?:\?([\w-]+)=\{id\})?", url)
    if not template:
        raise ValueError("expected host/path with an optional ?key={id}")
    host, path, query = template.groups()
    segments = path.split("/")
    tokens = {
        "{id}": r"(?P<id>[\w-]+)",
        "{number}": r"\d+",
        "{domain}": rf"(?i:{_HOST.pattern})",
    }
    if subtypes is not None:
        if "{subtype}" not in segments or not isinstance(subtypes, list) or not subtypes or not all(
            isinstance(s, str) and s and "/" not in s for s in subtypes
        ):
            raise ValueError("expected {subtype} and a nonempty list of subtypes")
        tokens["{subtype}"] = "(?P<subtype>" + "|".join(map(re.escape, subtypes)) + ")"
    for segment in segments:
        if segment not in tokens and ("{" in segment or "}" in segment):
            raise ValueError(f"invalid placeholder {segment!r}")
    pattern = "/".join(tokens.get(s, re.escape(s)) for s in segments)
    # A final ID may be followed by /view or /edit, never a partial segment.
    end = r"(?=/|\Z)" if segments[-1] == "{id}" else r"\Z"
    return [host], "^" + pattern + end, query


def _compile_rule(kind, entry):
    for name in ("url", "pathRegex", "idQuery", "subtype"):
        if name in entry and (not isinstance(entry[name], str) or not entry[name]):
            raise ValueError(f"{name} must be a nonempty string")
    if "url" in entry:
        fields = {"url", "subtypes"}
        hosts, pattern, query = _template(entry["url"], entry.get("subtypes"))
    else:
        fields = {"hosts", "pathRegex", "idQuery"}
        hosts, pattern, query = entry["hosts"], entry["pathRegex"], entry.get("idQuery")
    if extra := entry.keys() - fields - {"subtype", "ignoreCase", "lowercaseId"}:
        raise ValueError(f"unknown fields {sorted(extra)}")
    for flag in ("ignoreCase", "lowercaseId"):
        if not isinstance(entry.get(flag, False), bool):
            raise ValueError(f"{flag} must be boolean")
    if not isinstance(hosts, list) or not hosts or not all(
        isinstance(h, str) and _HOST.fullmatch(h.lower().removeprefix("*.")) for h in hosts
    ):
        raise ValueError("expected host names such as example.org or *.example.org")
    path = re.compile(pattern, re.ASCII | (re.I if entry.get("ignoreCase") else 0))
    if ("id" in path.groupindex) == bool(query):
        raise ValueError("specify exactly one ID in the path or query")
    if "subtype" in path.groupindex and "subtype" in entry:
        raise ValueError("choose a fixed or captured subtype")
    hosts = tuple(h.lower().removeprefix("www.") for h in hosts)
    return _Rule(kind, hosts, path, query, entry.get("subtype"), entry.get("lowercaseId", False))


def _unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate field {key!r}")
        result[key] = value
    return result


def load_rules(filename: Path) -> tuple[tuple[_Rule, ...], dict[str, str], dict[str, str]]:
    config = json.loads(filename.read_text(encoding="utf-8"), object_pairs_hook=_unique_fields)
    if not isinstance(config, dict) or config.keys() != {"providers", "extensions"} or not all(
        isinstance(section, dict) for section in config.values()
    ):
        raise ValueError(f"{filename}: expected providers and extensions objects")
    rules = []
    for kind, entries in config["providers"].items():
        if not re.fullmatch("[a-z_]+", kind) or kind == "file":
            raise ValueError(f"{filename}: invalid or reserved provider {kind!r}")
        if not isinstance(entries, list) or not entries:
            raise ValueError(f"{filename}: expected a nonempty list of rules for {kind!r}")
        for index, entry in enumerate(entries):
            try:
                rules.append(_compile_rule(kind, entry))
            except (KeyError, TypeError, ValueError, re.error) as exc:
                raise ValueError(f"{filename}: {kind}[{index}]: {exc}") from exc
    types = {}
    processors = {}
    for category, extensions in config["extensions"].items():
        if not re.fullmatch("[a-z_]+", category) or not isinstance(extensions, dict) or not extensions:
            raise ValueError(f"{filename}: expected a nonempty extension map for {category!r}")
        for ext, processor in extensions.items():
            if not re.fullmatch("[a-z0-9]+", ext) or ext in types:
                raise ValueError(f"{filename}: invalid or duplicate extension {ext!r}")
            types[ext] = category
            if processor is None:
                continue  # Recognized, but not directly ingestible.
            if processor not in VALID_PROCESSORS:
                raise ValueError(f"{filename}: invalid processor for extension {ext!r}: {processor!r}")
            processors[ext] = processor
    return tuple(rules), types, processors


SOURCE_RULES, FILE_TYPES, PROCESSORS = load_rules(Path(__file__).resolve().parents[2] / "sources.json")


def file_extension(url: str | SplitResult) -> str:
    """Return the raw suffix for the collector, including unrecognized types."""
    parts = urlsplit(url) if isinstance(url, str) else url
    return splitext(parts.path)[1].lstrip(".").lower()


def match_source(url: str | None) -> SourceMatch | None:
    return parse_source(url)[0]


def parse_source(url: str | None) -> tuple[SourceMatch | None, str, str]:
    """Return the match, original filename and lowercase extension in one pass."""
    if not url:
        return None, "", ""
    try:
        url = url.strip()
        parts = urlsplit(url)
        if not parts.scheme and not parts.netloc:
            parts = urlsplit("//" + url)
    except ValueError:
        return None, "", ""
    ext = file_extension(parts)
    return _match_source(url, parts, ext), basename(parts.path), ext


def _match_source(url: str, parts: SplitResult, ext: str) -> SourceMatch | None:
    host = parts.netloc.lower().removeprefix("www.")
    if parts.scheme == "https":
        host = host.removesuffix(":443")
    elif parts.scheme == "http":
        host = host.removesuffix(":80")
    if parts.scheme not in ("", "http", "https") or not _HOST.fullmatch(host):
        return None
    if ("." + host).endswith((".youtube.com", ".youtube-nocookie.com", ".youtu.be")):
        return None
    rules = [rule for rule in SOURCE_RULES if any(fnmatchcase(host, h) for h in rule.hosts)]
    if not rules:
        category = FILE_TYPES.get(ext)
        return SourceMatch("file", None, category, url) if category else None
    for rule in rules:
        if not (match := rule.path.search(parts.path)):
            continue
        identity = parse_qs(parts.query).get(rule.query, [""])[0] if rule.query else match["id"]
        if not identity or not re.fullmatch(r"[\w-]+", identity, re.ASCII):
            continue
        if rule.lowercase_id:
            identity = identity.lower()
        subtype = match.groupdict().get("subtype", rule.subtype)
        canonical = url if rule.query else f"https://{host}{parts.path[:match.end()]}"
        return SourceMatch(rule.kind, identity, subtype, canonical)
    return None


def match_drive_url(url: str | None) -> SourceMatch | None:
    match = match_source(url)
    return match if match and match.kind == "google_drive" else None


def sanitize_drive_url(url: str | None) -> str | None:
    match = match_drive_url(url)
    return match.url if match else url
