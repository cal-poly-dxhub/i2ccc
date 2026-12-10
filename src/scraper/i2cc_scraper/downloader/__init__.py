"""Public download API. ingest raises TransientError for retryable failures.
The one-off download wrapper returns a failed DownloadResult instead.
"""
# Preserve imports used by existing callers of the downloader module.
from ..config import Config  # noqa: F401
from ..scraper import CrawlResult  # noqa: F401
from ..scraper import FAILED as FAILED_PAGE  # noqa: F401
from ..url_classifier import FILE  # noqa: F401
from ..url_classifier import GOOGLE_DRIVE  # noqa: F401
from ..store import KEY_PATTERN  # noqa: F401
from ..store import LocalStore  # noqa: F401
from ..scraper import NOT_FETCHED  # noqa: F401
from ..scraper import PAGE  # noqa: F401
from ..scraper import PAGE_TEXT  # noqa: F401
from ..url_classifier import PANOPTO  # noqa: F401
from ..store import Record  # noqa: F401
from ..store import Store  # noqa: F401
from ..netguard import UnsafeURLError  # noqa: F401
from ..url_classifier import YOUTUBE  # noqa: F401
from ..url_classifier import asset_id  # noqa: F401
from ..url_classifier import classify_url  # noqa: F401
from .. import config as config_module  # noqa: F401
from ..scraper import crawl_for_ingest  # noqa: F401
from ..url_classifier import extension_for_mime  # noqa: F401
from ..scraper import new_session  # noqa: F401
from ..store import now  # noqa: F401
from ..scraper import timeout_of  # noqa: F401
from ..scraper import url_key  # noqa: F401
from .errors import (  # noqa: F401
    DeadlineExceeded, DiskFullError,
    Reason, DownloadError, NotDownloadable, TransientError, classify_error, _for_status)
from ..fileio import CHUNK_SIZE, sweep_stale_dirs  # noqa: F401
from .models import (  # noqa: F401
    NEW, UPDATED, UNCHANGED, FAILED, DEFERRED, DownloadResult, Options, Source, _field, Context)
from .google_urls import (  # noqa: F401
    EXPORT_FORMATS, GOOGLE_FAILURE_HINT, parse_google_url, _export_url, _original_url)
from .commit import (  # noqa: F401
    _log_result, page_key, _url_hash, make_key, _key_for, _predict_key, _commit, _unchanged, _merged_context, _merge_found_on, _is_current, link_keys, unlink_page, captions_due, add_captions, failed_result, deferred_result)
from .http import (  # noqa: F401
    _Saved, _save, _save_once, _http_version, _conditional_headers, _filename_from_headers, _clean_extension, _clean_title)
from .youtube import (  # noqa: F401
    fetch_youtube, _youtube_format, _youtube_error, _js_runtime, _strip_ansi)
from .panopto import (  # noqa: F401
    PANOPTO_ID, fetch_panopto, _panopto_captions)
from .files import (  # noqa: F401
    fetch_file)
from .drive import (  # noqa: F401
    fetch_google_drive, _is_folder, _public_item, _fetch_folder, Expanded, expand, _add_listing_failure, _expand_public, _no_file_form, _expand_api, _FolderResult, list_google_folder, NATIVE_KINDS, EXPORT_FORMATS_API, _api_item, _raise_unless_permanent, _drive_version, _drive_web_url)
from .api import (  # noqa: F401
    ingest, save_page, download, _report_transient, FETCHERS)
from .plan import (  # noqa: F401
    download_all, _folder_summary, dedupe, _group_key, _merge_items, _link_rank, CrawlReport, crawl_into_store)
from .cli import (  # noqa: F401
    main)

import logging  # noqa: E402

log = logging.getLogger('i2cc_scraper.downloader')
