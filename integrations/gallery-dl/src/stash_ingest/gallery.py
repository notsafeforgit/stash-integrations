"""Native gallery-dl lifecycle; importing this module never changes live jobs."""

import collections
import copy
import functools
import os
import re
import sqlite3
from pathlib import Path
import tempfile
import types
from contextlib import contextmanager
from urllib.parse import urljoin, urlsplit
import requests

from gallery_dl import config, exception, job, text, version
from gallery_dl import path as gallery_path
from gallery_dl.extractor.common import Message

from . import deleted_media, missing_media, post_archive, reddit_imgur, redgifs, filename, instagram, mirror, recent, social_media, web_media, source
from .encoding import InvalidData
from .filesystem import destination_lock
from .runs import SourceFailure, SourcePaused, SourceTurnComplete
from .outbox import Capacity
from .publication_lock import PublicationBusy, publication_lock
from .source_window import validate_keywords
from .scan_resume import legacy_cursor
from .runtime import CAPTURE_VERSION, downloader_identity

# Metadata jobs bind to our capture protocol, independently of upstream patches.
SUPPORTED_VERSION = CAPTURE_VERSION


def source_url(extractor):
    # The ytdl: prefix selects an adapter; it is not part of the source URL.
    # Keep it on the extractor so gallery-dl preserves explicit-bridge options.
    if extractor.category in ('ytdl', 'ytdl-generic'):
        return extractor.ytdl_url
    return extractor.url


class SourceSession:
    """Check each source HTTP attempt, including gallery-dl's internal retries."""

    def __init__(self, producer, session):
        self.producer, self.session = producer, session

    def __getattr__(self, name):
        return getattr(self.session, name)

    def _deleted_redgifs_profile(self, requested):
        from urllib.parse import urlsplit
        run = getattr(getattr(self.producer, 'lease', None), 'run', None)
        if not isinstance(run, dict) or run.get('operation') != 'download' or run.get('attachment_retry'):
            return False
        target = urlsplit(run.get('target_url', ''))
        profile = re.fullmatch(r'/users/([A-Za-z0-9_-]{1,256})/?', target.path)
        listing = re.fullmatch(r'/v2/users/([A-Za-z0-9_-]{1,256})/search', requested.path)
        return bool(profile and listing and profile[1].lower() == listing[1].lower()
                    and target.scheme in ('http', 'https') and target.hostname in ('redgifs.com', 'www.redgifs.com')
                    and target.username is None and target.port is None and not target.query and not target.fragment
                    and requested.scheme == 'https' and requested.username is None and requested.port is None
                    and not requested.fragment)

    def request(self, *args, **kwargs):
        self.producer.check()
        url = args[1] if len(args) >= 2 else kwargs.get("url")
        permit = self.producer.request_source(url)
        scope = permit['source_scope']
        try:
            response = self.session.request(*args, **kwargs)
        except requests.exceptions.Timeout:
            self.producer.report_source(permit)
            self.producer.fail_source("timeout", scope)
        except requests.exceptions.RequestException:
            self.producer.report_source(permit)
            self.producer.fail_source("extraction_failed", scope)
        self.producer.report_source(permit, response)
        if scope == 'service:redgifs' and response.status_code in (400, 404, 410):
            from urllib.parse import urlsplit
            parsed = urlsplit(url)
            if parsed.hostname == 'api.redgifs.com' and parsed.path.startswith('/v2/users/') and parsed.path.endswith('/search'):
                try:
                    error = response.json()
                except (ValueError, TypeError):
                    error = None
                if isinstance(error, dict):
                    messages = [item[key] for item in (error, error.get('error')) if isinstance(item, dict)
                                for key in ('message', 'description') if isinstance(item.get(key), str)]
                    if 'User account deleted.' in messages:
                        response.close()
                        code = 'account_deleted' if self._deleted_redgifs_profile(parsed) else 'not_found'
                        self.producer.fail_source(code, scope)
                    for value in messages:
                        if match := re.fullmatch(r'Page number must be between 1 and ([1-9][0-9]{0,6})', value):
                            response.close()
                            self.producer.fail_source('source_history_limit', scope, page_limit=int(match[1]))
        from .request_budget import network_security
        if response.status_code == 429 or network_security(response, scope):
            from .reddit_api import can_fallback
            if not can_fallback(response, url):
                response.close()
                self.producer.fail_source("rate_limited", scope)
        return response


class InitializationLog:
    """Do not silently proceed when gallery-dl skips a configured processor."""

    def __init__(self, owner, logger):
        self.owner, self.logger = owner, logger

    def __getattr__(self, name):
        return getattr(self.logger, name)

    def warning(self, *args, **kwargs):
        if self.owner._native_initializing:
            raise InvalidData("Configured postprocessor could not initialize; run remains unfinished")
        return self.logger.warning(*args, **kwargs)

    def error(self, *args, **kwargs):
        if self.owner._native_initializing:
            raise InvalidData("Configured postprocessor could not initialize; run remains unfinished")
        return self.logger.error(*args, **kwargs)


def callback_owner(callback):
    while isinstance(callback, functools.partial) or hasattr(callback, "__wrapped__"):
        if isinstance(callback, functools.partial):
            callback = callback.args[0] if callback.args and callable(callback.args[0]) else callback.func
        else:
            callback = callback.__wrapped__
    return getattr(callback, "__self__", None)


@contextmanager
def worker_publication(owner, check):
    try:
        with publication_lock(owner.lock_directory, check):
            yield
    except PublicationBusy as exc:
        # gallery-dl may catch an exception in a child job or finalizer. Keep
        # the temporary stop on the shared producer so neither a parent nor
        # the worker can subsequently mistake that traversal for success.
        owner.producer.publication_failure = exc
        raise
    except requests.exceptions.RequestException:
        # requests errors inherit OSError but are website/transport failures.
        raise
    except (OSError, sqlite3.Error) as exc:
        owner.producer.storage_failure = exc
        raise exception.StopExtraction() from None


def publication_guard(method):
    @functools.wraps(method)
    def guarded(self, *args, **kwargs):
        check = self.producer.root.verify if method.__name__ == "handle_finalize" else self.producer.check
        with worker_publication(self, check):
            return method(self, *args, **kwargs)
    return guarded


def publication_callback(owner, callback):
    @functools.wraps(callback)
    def guarded(*args, **kwargs):
        with worker_publication(owner, owner.producer.root.verify):
            return callback(*args, **kwargs)
    return guarded


@contextmanager
def atomic_text(path, encoding="utf-8", newline=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".stash-write-", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding=encoding, newline=newline) as output:
            yield output
            output.flush()
            os.fsync(output.fileno())
        if path.exists():
            os.chmod(temporary, path.stat().st_mode & 0o777)
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


TWITTER_COLLECTIONS = ("TwitterTweetsExtractor", "TwitterTimelineExtractor", "TwitterMediaExtractor", "TwitterWithRepliesExtractor",
                       "TwitterRepostsExtractor", "TwitterHighlightsExtractor", "TwitterLikesExtractor")


def twitter_collection_queue(extractor, url, data):
    """A profile dispatcher routes to dated post collections, not a post itself."""
    from gallery_dl.extractor import twitter

    child = data.get("_extractor")
    allowed = tuple(getattr(twitter, name) for name in TWITTER_COLLECTIONS if hasattr(twitter, name))
    return (isinstance(extractor, twitter.TwitterUserExtractor)
            and set(data) <= {"_extractor", "category", "subcategory"}
            and data.get("category", "twitter") == "twitter"
            and data.get("subcategory", "user") == "user"
            and child in allowed and child.from_url(url) is not None)


TWITTER_LOGIN_PATHS = frozenset({"/login", "/i/flow/login"})


def twitter_session(extractor):
    """Report X's login and verification redirects as session failures.

    gallery-dl only warns about them, and X then answers the profile lookup as
    if the account were missing, which Stash would recheck only after 30 days.
    """
    request = getattr(extractor, "request", None)
    if request is None or getattr(request, "stash_twitter_session", None) is True:
        return

    def checked(url, *args, **kwargs):
        response = request(url, *args, **kwargs)
        for step in (*(getattr(response, "history", None) or ()), response):
            location = step.headers.get("Location") if 300 <= step.status_code < 400 else None
            path = urlsplit(urljoin(step.url, location) if location else step.url).path.rstrip("/")
            if path == "/account/access" or path.startswith("/account/access/"):
                raise exception.ChallengeError("X account verification required", step)
            if path in TWITTER_LOGIN_PATHS:
                raise exception.AuthenticationError("X login session expired; update its cookies")
        return response

    checked.stash_twitter_session = True
    extractor.request = checked


def _twitter_website_url(user):
    """Extract and expand a Twitter/X profile's dedicated website URL.

    Upstream gallery-dl checks plural ``user.get("websites")`` instead of X's
    singular ``user["website"]`` and does not expand t.co links from
    ``profile_bio.entities.url.urls``.
    """
    if not isinstance(user, dict):
        return None
    expansions = {}
    first_expanded = None
    containers = (
        user["profile_bio"].get("entities") if isinstance(user.get("profile_bio"), dict) else None,
        user.get("entities"),
        user["legacy"].get("entities") if isinstance(user.get("legacy"), dict) else None,
    )
    for entities in containers:
        if not isinstance(entities, dict):
            continue
        section = entities.get("url")
        items = section.get("urls") if isinstance(section, dict) else None
        if not isinstance(items, list):
            continue
        for item in items:
            if not isinstance(item, dict):
                continue
            expanded = item.get("expanded_url")
            short = item.get("url")
            if isinstance(expanded, str) and expanded.strip():
                expanded = expanded.strip()
                if first_expanded is None:
                    first_expanded = expanded
                if isinstance(short, str) and short.strip():
                    expansions[short.strip()] = expanded
    raw = None
    for candidate in (
        user["website"].get("url") if isinstance(user.get("website"), dict) else None,
        user["websites"].get("url") if isinstance(user.get("websites"), dict) else None,
        user.get("url"),
        user["legacy"].get("url") if isinstance(user.get("legacy"), dict) else None,
    ):
        if isinstance(candidate, str) and candidate.strip():
            raw = candidate.strip()
            break
    if raw and raw in expansions:
        return expansions[raw]
    if first_expanded:
        return first_expanded
    return raw


def twitter_evidence(extractor):
    """Keep original membership before gallery-dl turns videos into previews."""
    twitter_session(extractor)
    transform_user = getattr(extractor, "_transform_user", None)
    if transform_user is not None and getattr(transform_user, "stash_twitter_user", None) is not True:
        def user_profile(self, user):
            udata = transform_user(user)
            if isinstance(udata, dict) and isinstance(user, dict):
                website = _twitter_website_url(user)
                current = udata.get("url")
                if website and (not current or (isinstance(current, str) and urlsplit(current).hostname in ("t.co", "www.t.co"))):
                    udata["url"] = website
            return udata

        user_profile.stash_twitter_user = True
        extractor._transform_user = types.MethodType(user_profile, extractor)
    if not all(hasattr(extractor, name) for name in ("_extract_files", "_extract_media_source", "_transform_tweet")):
        return
    extract_files, transform, media_source = extractor._extract_files, extractor._transform_tweet, extractor._extract_media_source
    captured = {}

    def files(self, data, tweet):
        entries = (data.get("extended_entities") or {}).get("media")
        captured["tweet"] = tweet
        captured["media"] = copy.deepcopy(entries) if isinstance(entries, list) else None
        return extract_files(data, tweet)

    def transform_tweet(self, tweet):
        data = dict(transform(tweet))
        # The public transformer keeps reply_id/conversation_id but otherwise
        # loses the stable account ID needed to distinguish self-replies.
        legacy = tweet.get("legacy", tweet)
        if legacy.get("in_reply_to_user_id_str"):
            data["reply_user_id"] = legacy["in_reply_to_user_id_str"]
        if captured.get("tweet") is tweet and captured.get("media") is not None:
            if isinstance(data.get("legacy"), dict):
                data["legacy"] = {**data["legacy"], "extended_entities": {"media": captured["media"]}}
            else:
                data["extended_entities"] = {"media": captured["media"]}
        # _transform_tweet's first-media helper must not propagate that first
        # attachment ID onto every output through file.update(tdata).
        data.pop("media_id", None)
        return data

    def file_source(self, dest, media):
        result = media_source(dest, media)
        value = media.get("id_str", media.get("id"))
        if value is not None:
            dest["media_id"] = value
        return result

    extractor._extract_files = types.MethodType(files, extractor)
    extractor._transform_tweet = types.MethodType(transform_tweet, extractor)
    extractor._extract_media_source = types.MethodType(file_source, extractor)


class NativeDownloadJob(job.DownloadJob):
    """Use only with a claimed Producer and a shared persistent lock directory.

    Child jobs inherit these objects through gallery-dl's normal queue path.
    Callers own configuration fingerprints, heartbeat startup and final outcome.
    """

    def __init__(self, extractor, parent=None, *, producer=None, lock_directory=None):
        downloader_identity()
        self.producer = producer if producer is not None else parent.producer
        self.lock_directory = Path(lock_directory if lock_directory is not None else parent.lock_directory).resolve(strict=True)
        self.producer.check()
        self._native_prepared, self._native_lock, self._native_url = None, None, None
        self._native_phase = None
        self._native_initializing = False
        self._native_parent = parent
        self._native_source_date = None if parent is None else parent._native_queued_date
        self._native_queued_date = None
        self._native_collection_child = False
        self._native_collection_route = None
        self._native_scope = None
        self._native_deleted_target = None
        self._native_deleted_result = None
        self._native_missing_target = None
        self._native_missing_result = None
        self._native_post = None
        super().__init__(extractor, parent)
        extractor = self.extractor
        if parent is None and self.producer.source_category is not None and extractor.category != self.producer.source_category:
            raise InvalidData("Extractor does not match this worker profile's source category")
        if parent is None and source_url(extractor) != self.producer.lease.run["target_url"]:
            raise InvalidData("Extractor target differs from the claimed collection")
        if (parent is not None and self._native_source_date is None and not self.producer.window.traversal
                and not (parent._native_collection_child and extractor.category == parent.extractor.category
                         and extractor.category in ('instagram', 'bluesky', 'tiktok', 'twitter'))):
            raise InvalidData("Child extraction has no approved source-post window")
        recent.configure(extractor, self.producer)
        self._native_overlap = recent.chronological(extractor, self.producer) or bool(parent and parent._native_overlap)
        self.producer.window.configure(extractor, inherited=parent is not None, overlap=self._native_overlap)
        if hasattr(extractor, "_async_items"):
            extractor.items = extractor._async_items
        request = extractor.request

        def guarded_request(*args, **kwargs):
            self.producer.check()
            if self._native_scope is None:
                raise InvalidData("Source request preceded its service reservation")
            # Only the source request receives this proxy. The downloader's
            # session remains usable while its current file finishes.
            if len(args) >= 3:
                args = list(args)
                args[2] = SourceSession(self.producer, args[2] or extractor.session)
            else:
                kwargs["session"] = SourceSession(self.producer, kwargs.get("session") or extractor.session)
            previous_status = extractor.status
            parent = self._native_parent
            missing_owner = self._missing_owner()
            missing = missing_owner._native_missing_target if missing_owner else None
            url = args[0] if args else kwargs.get('url', '')
            while True:
                self.producer.check()
                try:
                    result = request(*args, **kwargs)
                except exception.HttpError as exc:
                    bound = parent._native_deleted_target if parent is not None else None
                    if extractor.category == 'redgifs' and extractor.subcategory == 'image' and bound:
                        status = deleted_media.response(exc, url, bound[0])
                        if status is not None:
                            extractor.status = previous_status
                            raise deleted_media.DeletedMedia(status) from None
                    if not missing_media.matches(exc, url, missing, extractor):
                        raise
                    status = missing_media.failed(self.producer.outbox, missing, exc.status)
                    # Preserve earlier errors; clear only the handled item's
                    # HTTP status. Every retry still uses the request budget.
                    extractor.status = previous_status
                    if status is not None:
                        raise missing_media.MissingMedia(status) from None
                else:
                    if extractor.subcategory != 'gallery' and missing_media.request_matches(url, missing, extractor):
                        missing_media.recovered(self.producer.outbox, missing)
                    return result

        extractor.request = guarded_request

    def _missing_owner(self):
        parent = self._native_parent
        while parent is not None:
            if parent._native_missing_target is not None:
                return parent
            parent = parent._native_parent
        return None

    def _post_state(self):
        owner = self
        while owner is not None:
            if owner._native_post is not None:
                return owner._native_post
            owner = owner._native_parent
        return None

    @publication_guard
    def _finish_post(self):
        if self._native_post is not None:
            self._native_post.finish(self.producer.outbox)

    def _skip_finished_post(self, url, data, *, queued=False):
        post = self._post_state()
        if post is None or not post.already:
            return False
        self.producer.routine_post_archived = True
        # Old item-only cursors must still encounter their exact attachment.
        # Consume its checkpoint without retrying an exhausted media transfer.
        if self.producer.resume_cursor and self.producer.saved_pagination is None:
            if queued:
                return False
            self._native_url = url
            self.pathfmt.set_filename(data)
            try:
                self._prepare(self.pathfmt)
                self.producer.checkpoint(self._native_cursor, self._native_replay, False)
            finally:
                self._release()
        return True

    def run(self):
        self.producer.check()
        validate_keywords(self.extractor)
        try:
            result = super().run()
            if self.producer.storage_failure is not None:
                raise self.producer.storage_failure
            if self.producer.source_failure is not None:
                raise self.producer.source_failure
            if self.producer.publication_failure is not None:
                raise self.producer.publication_failure
            if (result == 4 and getattr(self, '_native_delegated_failures', 0)
                    and not self.producer.unhandled_download_failure and not self.producer.failure_code):
                result = 0
            elif result == 4:
                self.producer.unhandled_download_failure = True
            if result and self._post_state() is not None:
                self._post_state().pending = True
            if self._native_parent is None and not result:
                self.producer.traversed()
            return result
        finally:
            self._release()

    def _init(self):
        self.producer.check()
        self._native_scope = self.producer.reserve_source(source_url(self.extractor))
        self._source_operation(super()._init)
        if self.extractor.category in web_media.CATEGORIES:
            web_media.install(self.extractor, self.producer, self._native_scope)
        elif self.extractor.category == "imgur":
            reddit_imgur.install(self.extractor)
        elif self.extractor.category == "redgifs":
            redgifs.install(self.extractor, self.producer, standalone=self._native_parent is None)
        elif self.extractor.category == "reddit" and self._native_parent is None:
            from . import reddit_profile
            reddit_profile.install(self.extractor, self.producer)
        elif self.extractor.category == "twitter":
            twitter_evidence(self.extractor)
        elif self.extractor.category == "instagram":
            instagram.install(self.extractor)
        elif self.extractor.category in ("kemono", "coomer"):
            mirror.install(self.extractor)
        elif self.extractor.category in ('bluesky', 'tiktok'):
            social_media.install(self.extractor)
        elif self.extractor.category in ('ytdl', 'ytdl-generic'):
            from . import ytdl_source
            ytdl_source.install(self.extractor, self.producer)
        if self.extractor.category in ('reddit', 'twitter', 'instagram'):
            from . import pagination
            pagination.install(self.extractor, self.producer)
            recent.install(self.extractor, self.producer)
            if self.extractor.category == 'reddit':
                post_archive.install_recursive_lookup(self.extractor, lambda: self.archive)
        elif self.extractor.category == 'redgifs' and self._native_parent is None:
            from . import pagination
            pagination.install(self.extractor, self.producer)
            recent.install(self.extractor, self.producer)

    def _source_operation(self, call, *args):
        try:
            return call(*args)
        except (InvalidData, Capacity, SourcePaused, SourceFailure, SourceTurnComplete, exception.ControlException):
            raise
        except (exception.ExtractionError, requests.exceptions.RequestException) as exc:
            if isinstance(exc, exception.AuthenticationError):
                code = "authentication"
            elif isinstance(exc, exception.AuthorizationError):
                from .account_errors import access_reason
                reason = access_reason(self.extractor, exc)
                if reason:
                    self.producer.fail_source('access_denied', self._native_scope, account_access=reason)
                code = "access_denied"
            elif isinstance(exc, exception.ChallengeError):
                code = "challenge"
            elif isinstance(exc, exception.NotFoundError) or getattr(exc, "status", None) == 404:
                from .account_errors import missing_code
                code = missing_code(self.extractor, exc)
            elif isinstance(exc, requests.exceptions.Timeout):
                code = "timeout"
            elif getattr(exc, "status", None) == 429:
                code = "rate_limited"
            elif getattr(exc, "status", None) in (401, 403):
                code = "access_denied"
            else:
                code = "extraction_failed"
            self.producer.fail_source(code, self._native_scope)

    def dispatch(self, messages):
        def guarded():
            self.producer.check()
            iterator = iter(messages)
            profile = self.extractor.category == 'twitter' and self.extractor.subcategory == 'user'
            routed = False
            while True:
                self.producer.check()
                try:
                    kind, url, data = self._source_operation(next, iterator)
                except StopIteration:
                    if profile and not routed:
                        # gallery-dl only warns about an unknown include. A
                        # profile that reads nothing must not complete history.
                        raise InvalidData('Twitter profile configuration selects no supported listing')
                    self._finish_post()
                    return
                except deleted_media.DeletedMedia as exc:
                    self._native_parent._native_deleted_result = exc.status
                    return
                except missing_media.MissingMedia as exc:
                    self._missing_owner()._native_missing_result = exc.status
                    return
                routed = True
                if (kind == Message.Directory and self.extractor.category == 'reddit'
                        and data.get('_native_archive_complete') is True
                        and post_archive.contains(self.archive, data.get('id'))):
                    # A completed recursive lookup can emit an empty directory
                    # placeholder. It has no source date or media to process.
                    continue
                if kind == Message.Queue and (instagram.collection_queue(self.extractor, url, data)
                                              or social_media.collection_queue(self.extractor, url, data)
                                              or twitter_collection_queue(self.extractor, url, data)):
                    # This is routing to a post collection, not a dated post.
                    # The child applies the original window to each source item.
                    self._native_collection_route = (url, data["_extractor"])
                    try:
                        yield kind, url, dict(data)
                    finally:
                        self._native_collection_route = None
                    continue
                value = self._native_source_date or self.producer.window.published(data, self.extractor.category)
                if self.producer.window.contains(value, overlap=self._native_overlap):
                    # Upstream augments/mutates keywords in place. Preserve the
                    # extractor's post for its subsequent attachment messages.
                    yield kind, url, dict(data)
        try:
            return super().dispatch(guarded())
        except SourceTurnComplete:
            raise exception.StopExtraction() from None
        except PublicationBusy:
            raise exception.StopExtraction() from None
        except sqlite3.Error as exc:
            self.producer.storage_failure = exc
            raise exception.StopExtraction() from None
        except (InvalidData, Capacity, SourcePaused) as exc:
            self.producer.failure_code = ("outbox_capacity" if isinstance(exc, Capacity) else
                                          "source_lease_lost" if isinstance(exc, SourcePaused) else "source_rejected")
            raise exception.AbortExtraction(str(exc)) from None

    @publication_guard
    def initialize(self, kwdict=None):
        if kwdict is None:
            raise InvalidData("Native file processing requires an accepted source post")
        self._check_directory(kwdict)
        if not self.extractor.config("download", True):
            raise InvalidData("A native download run cannot disable downloads; use enrichment work")
        named = config.getg("postprocessor") or {}
        overrides = self.extractor.config("postprocessor-options") or {}
        for options in self.extractor.config_accumulate("postprocessors") or ():
            if isinstance(options, str):
                options = named.get(options, {"name": options})
            elif "type" in options:
                options = {**(named.get(options["type"]) or {}), **options}
            options = {**options, **overrides}
            if options.get("async"):
                raise InvalidData("Native file completion requires synchronous postprocessors")
            if "gallery_catalog_hook" in str(options.get("function", "")):
                raise InvalidData("Remove legacy catalog writers before using the native adapter")
        self._native_initializing = True
        try:
            super().initialize(kwdict)
        finally:
            self._native_initializing = False
        if self.extractor.config("archive") and self.archive is None:
            raise InvalidData("Configured download archive is unavailable; downloads remain paused")
        self.hooks = collections.defaultdict(list, self.hooks)
        self._archive_write_file = self._archive_write_skip = self._archive_write_after = False
        # Upstream does not initialize the skip exception when skip is false.
        self._native_skip_rule = self._skipexc = getattr(self, "_skipexc", None)
        if self.producer.legacy_resume and self._native_skip_rule is None:
            # Old full-history/no-skip runs did not use checkpoint stop rules.
            self.producer.resume_cursor = ""
        if self.producer.resume_cursor or self.producer.replay_archive:
            self._skipexc = None
        seen = set()
        for callbacks in list(self.hooks.values()):
            for callback in list(callbacks):
                pp = callback_owner(callback)
                if pp is None or id(pp) in seen:
                    continue
                seen.add(id(pp))
                function = getattr(pp, "function", None)
                if function and "gallery_catalog_hook" in getattr(function, "__module__", ""):
                    raise InvalidData("Remove legacy catalog writers before using the native adapter")
                if type(pp).__name__ == "MetadataPP" and getattr(pp, "omode", None) == "w":
                    pp.open = types.MethodType(lambda self, path: atomic_text(path, self.encoding, self.newline), pp)
                if type(pp).__name__ == "ExecPP":
                    original = pp._exec

                    def strict(args, shell, original=original):
                        self.producer.configuration_check()
                        result = original(args, shell)
                        if result:
                            raise InvalidData("Postprocessor failed; download remains unfinished")
                        return result

                    pp._exec = strict
        self.hooks["prepare"].insert(0, self._prepare)
        self.hooks["file"].insert(0, self._postprocess)
        self.hooks["file"].append(self._before_rename)
        self.hooks["after"].append(self._complete)
        self.hooks["skip"].insert(0, self._repair_skip)
        self.hooks["skip"].append(functools.partial(self._complete, skipped=True))
        self.hooks["error"].insert(0, self._download_error)
        for event, callbacks in self.hooks.items():
            self.hooks[event] = [publication_callback(self, callback) for callback in callbacks]
        filename.install(self)
        original_exists = self.pathfmt.exists

        def exists():
            if original_exists():
                return True
            # The converter atomically publishes MKV before deleting GIF. A
            # crash before our completion/archive write must recover that final
            # output even if the website can no longer serve the original.
            return bool(self.extractor.config("skip", True) and self._converted_gif(self.pathfmt))

        self.pathfmt.exists = exists
        original_download = self.download

        def download(url):
            if self._native_prepared is None:
                raise InvalidData("Download has no durable source capture")
            self.producer.report_download(self._native_prepared, "started")
            self._native_phase = "download"
            return original_download(url)

        self.download = download

    def get_logger(self, name):
        logger = super().get_logger(name)
        return InitializationLog(self, logger) if name == "postprocessor" else logger

    @publication_guard
    def handle_directory(self, kwdict):
        if kwdict.get('_native_archive_complete'):
            return
        self.producer.check()
        self._finish_post()
        if self.pathfmt is not None:
            self._check_directory(kwdict)
        super().handle_directory(kwdict)
        self.producer.relative(self.pathfmt.realdirectory)
        if (self.producer.attachment_retries and self._native_parent is None
                and self.extractor.category == 'reddit' and not kwdict.get('comment')):
            self._native_post = post_archive.Post(kwdict, self.archive)
            if self._native_post.already:
                self.producer.routine_post_archived = True

    def _check_directory(self, kwdict):
        self.producer.check()
        candidate = copy.copy(self.pathfmt) if self.pathfmt is not None else gallery_path.PathFormat(self.extractor)
        # Gallery-dl's set_directory only formats paths. Validate the proposed
        # destination before its init/post callbacks can touch the filesystem.
        candidate.set_directory(dict(kwdict))
        self.producer.relative(candidate.realdirectory)

    @publication_guard
    def handle_url(self, url, kwdict):
        self.producer.check()
        self._native_prepared, self._native_phase = None, None
        if self._skip_finished_post(url, kwdict):
            return
        if self.extractor.category in ("kemono", "coomer", *web_media.CATEGORIES) and kwdict.get('extension', '').lower() not in mirror.VISUAL:
            # Keep non-playable source evidence, but do not download audio or
            # archives which cannot produce a supported native file receipt.
            kept = dict(kwdict, _url=url, source_extractor_url=source_url(self.extractor),
                        native_file_exclusion='unsupported_image_or_video_extension')
            prepared = self.producer.prepare(kept)
            self.producer.routine_post_new = True
            self.producer.report_download(prepared, "excluded", reason_code="unsupported_media")
            old_cursor = None
            if self.producer.legacy_resume:
                candidate = copy.copy(self.pathfmt)
                candidate.set_filename(dict(kwdict))
                old_cursor = legacy_cursor(self, candidate)
            cursor, replay = self.producer.cursor(prepared, legacy_cursor=old_cursor)
            self.producer.checkpoint(cursor, replay, False)
            self.log.info('Excluded unsupported source file type: %s', kwdict.get('extension', ''))
            return
        self._native_url = url
        try:
            return super().handle_url(url, kwdict)
        except InvalidData:
            if self._native_phase == "postprocess":
                self.producer.report_download(self._native_prepared, "failed", reason_code="postprocess_failed")
            raise
        except SourceFailure:
            if self._native_phase == "download":
                self.producer.report_download(self._native_prepared, "failed", reason_code="source_failure")
            raise
        except (OSError, requests.exceptions.RequestException):
            if self._native_phase in ("download", "postprocess"):
                self.producer.report_download(self._native_prepared, "failed", reason_code=(
                    "postprocess_failed" if self._native_phase == "postprocess" else "download_failed"))
            raise
        finally:
            self._release()

    @publication_guard
    def handle_finalize(self):
        return super().handle_finalize()

    def handle_queue(self, url, kwdict):
        self.producer.check()
        if self._skip_finished_post(url, kwdict, queued=True):
            return
        if self._native_collection_route == (url, kwdict.get("_extractor")):
            self._native_collection_child = True
            try:
                return super().handle_queue(url, kwdict)
            finally:
                self._native_collection_child = False
        value = self._native_source_date or self.producer.window.published(kwdict, self.extractor.category)
        if not self.producer.window.contains(value, overlap=self._native_overlap):
            return
        self._native_queued_date = value
        self._native_deleted_target = deleted_media.target(self.extractor.category, url, kwdict)
        self._native_deleted_result = None
        self._native_missing_target = missing_media.target(self.extractor.category, url, kwdict)
        self._native_missing_result = None
        before = self.producer.routine_post_items
        try:
            bound = self._native_deleted_target
            status = deleted_media.cached(self.producer.outbox, bound[0]) if bound else None
            missing = missing_media.cached(self.producer.outbox, self._native_missing_target)
            if status is None and missing is None:
                super().handle_queue(url, kwdict)
                status = self._native_deleted_result
                missing = self._native_missing_result
                fresh = status is not None
            else:
                fresh = False
            if missing is not None:
                target = self._native_missing_target
                post = self._post_state()
                if post is not None:
                    post.missing(target['service'], target['item'], target['attachment'])
                else:
                    self.producer.skipped(dict(target['metadata'], source_extractor_url=source_url(self.extractor)),
                                          target['attachment'], missing)
                self.log.info('Linked media is still missing after three attempts; skipping this item')
            if status is not None:
                post = self._post_state()
                if post is not None:
                    post.missing('redgifs', bound[0], bound[1])
                else:
                    self.producer.deleted(dict(bound[2], source_extractor_url=source_url(self.extractor)), bound[1], status)
                if fresh:
                    deleted_media.remember(self.producer.outbox, status)
                self.log.info('External media is confirmed deleted; continuing this post and the remaining source')
            if status is not None or missing is not None:
                # Keep gallery-dl's normal Reddit preview fallback. Failure of
                # that transfer still leaves the run retryable.
                if (self.fallback and '_fallback' in kwdict
                        and not (missing is not None and self._native_missing_target['attachment'] is None)):
                    fallback = kwdict['_fallback'] = iter(kwdict['_fallback'])
                    candidate = next(fallback, None)
                    if candidate is not None:
                        text.nameext_from_url(candidate, kwdict)
                        if kwdict['filename'].startswith(('HLS', 'DASH')):
                            kwdict['filename'] = candidate.rsplit('/', 2)[-2]
                        if candidate.startswith('ytdl:'):
                            kwdict['extension'] = 'mp4'
                        self.handle_url(candidate, kwdict)
        finally:
            # An empty/unsupported/failed child is not a wholly archived post.
            if self.producer.routine_post_items == before:
                self.producer.routine_post_new = True
                post = self._post_state()
                if post is not None and status is None and missing is None:
                    post.pending = True
            self._native_queued_date = None
            self._native_deleted_target = self._native_deleted_result = None
            self._native_missing_target = self._native_missing_result = None

    def _release(self):
        if self._native_lock is not None:
            self._native_lock.__exit__(None, None, None)
            self._native_lock = None

    def _prepare(self, pathfmt):
        self._release()
        self.producer.wait_for_outbox()
        pathfmt.kwdict.pop("_meta_path", None)
        filename.install(self).begin(pathfmt.kwdict)
        kept = dict(pathfmt.kwdict, _url=self._native_url, source_extractor_url=source_url(self.extractor))
        kept = redgifs.linked_gallery_source(self.extractor, kept)
        # Preserve the actual Reddit destination for a separately scheduled
        # Redgifs profile. This also runs for archive skips, before any download.
        # Never take a directory hint from website data or user keywords.
        kept.pop('native_redgifs_directory', None)
        if self.extractor.category == 'redgifs' and source._context(kept)[1] == 'reddit':
            kept['native_redgifs_directory'] = self.producer.relative(pathfmt.realdirectory)
        self._native_prepared = self.producer.prepare(kept)
        self.producer.routine_post_items += 1
        ref = self._native_prepared.attachment
        self.producer.routine_post_attachments.add((ref['namespace'], ref['value']))
        if self.archive is None or not self.archive.check(pathfmt.kwdict):
            self.producer.routine_post_new = True
        old_cursor = legacy_cursor(self, pathfmt) if self.producer.legacy_resume else None
        self._native_cursor, self._native_replay = self.producer.cursor(self._native_prepared, legacy_cursor=old_cursor)
        if not self.producer.resume_cursor and not self.producer.replay_archive and self._skipexc is None:
            self._skipexc = self._native_skip_rule
            if self._native_replay:
                self._skipcnt = -1
        saved = {key: getattr(pathfmt, key, None) for key in ("filename", "path", "realpath", "temppath")}
        try:
            pathfmt.build_path()
            relative = self.producer.relative(pathfmt.realpath)
        finally:
            for key, value in saved.items():
                setattr(pathfmt, key, value)
        # Transformations can change the extension; retain one lock for the
        # logical output stem and all its temporary/final encodings.
        identity = str(Path(relative).with_suffix(""))
        lock = destination_lock(self.lock_directory, self.producer.context["root_uuid"], identity, self.producer.check)
        lock.__enter__()
        self._native_lock = lock

    def _before_rename(self, pathfmt):
        path = Path(pathfmt.temppath)
        if path.is_file():
            self.producer.relative(path)
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

    def _postprocess(self, pathfmt):
        self._native_phase = "postprocess"

    def _download_error(self, pathfmt):
        self.producer.routine_post_new = True
        post = self._post_state()
        if post is not None:
            post.pending = True
        if self._native_prepared is None:
            raise InvalidData("Failed download has no durable source capture")
        event = self.producer.report_download(self._native_prepared, "failed", reason_code="download_failed")
        delegated = self.producer.retry_missing_file(self._native_prepared, event)
        if delegated:
            self._native_delegated_failures = getattr(self, '_native_delegated_failures', 0) + 1
            self.producer.checkpoint(self._native_cursor, self._native_replay, False)
        else:
            self.producer.unhandled_download_failure = True
        self._native_phase = None
        self._release()

    def _repair_skip(self, pathfmt):
        if self.archive is not None and self.archive.check(pathfmt.kwdict):
            return
        if not pathfmt.extension or not Path(pathfmt.realpath).is_file():
            return
        self._postprocess(pathfmt)
        for event in ("file", "after"):
            for callback in list(self.hooks[event]):
                if type(callback_owner(callback)).__name__ in {"MetadataPP", "ExecPP"}:
                    callback(pathfmt)

    def _complete(self, pathfmt, skipped=False):
        if self._native_prepared is None:
            raise InvalidData("File completion has no durable source capture")
        path = Path(pathfmt.realpath) if pathfmt.extension and pathfmt.realpath else None
        original_path = None
        converted = self._converted_gif(pathfmt)
        if converted is not None:
            original_path = path
            path = converted
        completed = path is not None and path.is_file()
        if not completed and not skipped:
            raise InvalidData("Successful download has no resolved final file; it remains unfinished")
        if completed:
            self.producer.complete(self._native_prepared, path, original_path=original_path)
            self._native_phase = None
            if self.archive is not None:
                self.archive.add(pathfmt.kwdict)
        else:
            archived = self.archive is not None and self.archive.check(pathfmt.kwdict)
            self.producer.report_download(self._native_prepared, "skipped", reason_code=(
                "archive_entry_without_file" if archived else "existing_without_file"))
            self._native_phase = None
        post = self._post_state()
        if post is not None:
            if completed or archived:
                post.completed(self._native_prepared.attachment)
            else:
                post.pending = True
        self._release()
        try:
            self.producer.checkpoint(self._native_cursor, self._native_replay, completed)
        except SourcePaused:
            # Completed bytes and their queued event survive a lost lease or
            # outage. The next source boundary stops before more extraction.
            pass

    def _converted_gif(self, pathfmt):
        if pathfmt.extension and pathfmt.realpath and filename.install(self).gif:
            original = Path(pathfmt.realpath)
            if (original.suffix.lower() == ".gif" and not original.is_file()
                    and original.with_suffix(".mkv").is_file()):
                return original.with_suffix(".mkv")
        return None
