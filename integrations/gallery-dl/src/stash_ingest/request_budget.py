"""Source HTTP permits and counters; media sessions do not use this adapter."""

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import math
import html
import json
import re
import sys
from urllib.parse import urlsplit
import uuid

from .encoding import InvalidData, encode
from .runs import SourcePaused, source_scope


TWITTER_LISTINGS = ('usermedia', 'userphototimeline', 'uservideotimeline', 'useroriginalstimeline', 'userrepliestimeline',
                    'userrepoststimeline', 'userhighlightstweets', 'searchtimeline')


def operation(url):
    path = urlsplit(url).path.lower()
    if urlsplit(url).hostname in {'sh.reddit.com', 'www.reddit.com'} and re.fullmatch(r'/user/[a-z0-9_-]+/', path):
        return 'profile'
    if any(value in path for value in TWITTER_LISTINGS + ('/submitted', '/search', '/timeline', '/.json')) and '/comments/' not in path:
        return 'listing'
    if any(value in path for value in ('userbyscreenname', 'userbyrestid', 'about.json', '/users/show')):
        return 'profile'
    if any(value in urlsplit(url).hostname for value in ('redgifs', 'imgur')):
        return 'media-resolution'
    return 'other'


def retry_after(response):
    headers = response.headers
    delay = 0
    now = datetime.now(timezone.utc)
    value = headers.get('Retry-After', '')
    if value:
        try:
            delay = float(value)
        except (ValueError, TypeError):
            try:
                delay = (parsedate_to_datetime(value) - now).total_seconds()
            except (ValueError, TypeError, OverflowError):
                pass
    for prefix in ('x-rate-limit-', 'x-ratelimit-'):
        try:
            if float(headers.get(prefix + 'remaining', '1')) <= 0:
                reset = float(headers[prefix + 'reset'])
                # Twitter uses an epoch; Reddit returns remaining seconds.
                delay = max(delay, reset - now.timestamp() if prefix == 'x-rate-limit-' else reset)
        except (ValueError, TypeError, KeyError, OverflowError):
            pass
    return min(86400, max(0, math.ceil(delay))) if math.isfinite(delay) else 60


def network_security(response, scope):
    """Recognize Reddit's block page, never a private account or post text."""
    if scope != 'service:reddit' or response.status_code not in (200, 403):
        return False
    content_type = response.headers.get('Content-Type', '').lower()
    if 'html' not in content_type:
        return False
    # Requests has already buffered this response. Reddit's inline styling can
    # put the block message well beyond 64 KiB; a prefix is not the document.
    body = html.unescape(response.content.decode('utf-8', 'replace')).lower().replace('’', "'")
    body = ' '.join(re.sub('<[^>]*>', ' ', body).split())
    return "you've been blocked by network security" in body


def response_result(permit, response):
    result = {'request_uuid': permit['request_uuid'],
              'status': 0 if response is None else response.status_code,
              'retry_after_seconds': 0 if response is None else retry_after(response)}
    blocked = response is not None and network_security(response, permit['source_scope'])
    from .reddit_api import can_fallback
    fallback = blocked and can_fallback(response)
    if blocked and not fallback:
        result['block_reason'] = 'network_security'
    if result['status'] == 429 or blocked:
        # Persist the distinction in worker logs without website URLs, cookies,
        # response bodies or account data. Aggregate pacing counters combine it.
        # The opt-in adapter can recover an HTTP 403 transport restriction via
        # authenticated OAuth. Record that real 403 and every Retry-After hint,
        # without misclassifying it as a service-wide quota exhaustion. OAuth
        # failures and all actual 429s still enter the ordinary shared backoff.
        print(json.dumps({'event': 'source_request_blocked', 'request_uuid': permit['request_uuid'],
                          'scope': permit['source_scope'], 'http_status': result['status'],
                          'block_reason': 'network_security' if blocked else 'http_429',
                          **({'recovery': 'oauth_fallback'} if fallback else {}),
                          'retry_after_seconds': result['retry_after_seconds']}, sort_keys=True), file=sys.stderr)
    return result


def request(producer, url):
    lease = producer.lease
    request_id = str(uuid.uuid4())
    while True:
        producer.check()
        with lease.lock:
            result = lease.client._request('POST', '/runs/' + lease.run_uuid + '/requests', encode({
                'owner_uuid': lease.owner, 'fence': lease.run['fence'], 'request_uuid': request_id,
                'url': url, 'class': producer.scan_mode, 'operation': operation(url),
                'account_monitoring_protocol': 1}, 16384))
        if (not isinstance(result, dict) or result.get('request_uuid') != request_id
                or not source_scope(result.get('source_scope')) or type(result.get('ready')) is not bool
                or type(result.get('wait_ms')) is not int or not 0 <= result['wait_ms'] <= 30000):
            raise InvalidData('Invalid shared source request permit')
        if result.get('pause_reason') is not None:
            if (result['pause_reason'] != 'account_unavailable' or result['ready'] or result['wait_ms'] != 0
                    or result['source_scope'] != 'service:reddit' or producer.scan_mode != 'routine'):
                raise InvalidData('Invalid account monitoring pause')
            # This is a local scheduling decision, not a new website failure.
            # Persist it through the normal cooperative exit and release the
            # worker immediately; the server preserves pending coverage.
            producer.fail_source('account_check_pending', result['source_scope'])
        if result['ready']:
            producer.check()
            return result
        # Keep heartbeats, cancellation and the useful-work turn responsive.
        if lease.stop.wait(max(.05, result['wait_ms'] / 1000)):
            raise SourcePaused('Source worker stopped while awaiting request budget')


def report(producer, permit, response=None):
    lease = producer.lease
    lease.check()
    with lease.lock:
        result = lease.client._request('POST', '/runs/' + lease.run_uuid + '/requests/result', encode({
            'owner_uuid': lease.owner, 'fence': lease.run['fence'], **response_result(permit, response)}, 4096))
    if result != {'recorded': True}:
        raise InvalidData('Invalid source request acknowledgement')


class MetadataBudget:
    """A source reservation with HTTP callbacks for the isolated metadata child."""
    def __init__(self, lease):
        self.lease = lease

    def __call__(self, url):
        return self.lease.reserve_source(url)

    def request(self, url):
        lease, request_id = self.lease, str(uuid.uuid4())
        while True:
            with lease.lock:
                lease.check()
                result = lease.client.request_source(lease.job, request_id, url)
                lease.check()
            if result['ready']:
                return result
            if result['wait_ms'] == 0:
                return None
            if lease.stop.wait(result['wait_ms'] / 1000):
                raise SourcePaused('Metadata worker stopped while awaiting idle budget')

    def report(self, result):
        with self.lease.lock:
            self.lease.check()
            self.lease.client.report_source(self.lease.job, result)
