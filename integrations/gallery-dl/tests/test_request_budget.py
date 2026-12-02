import unittest
import io
import json
from contextlib import redirect_stderr
from types import SimpleNamespace
from unittest.mock import Mock

from stash_ingest import request_budget
from stash_ingest.client import Unavailable
from stash_ingest.encoding import decode
from stash_ingest.runs import SourcePaused, SourceFailure
import test_producer


class BudgetTests(unittest.TestCase):
    setUp = test_producer.ProducerTests.setUp

    def test_twitter_listing_endpoints_are_listing_requests(self):
        for name in ('UserMedia', 'UserPhotoTimeline', 'UserVideoTimeline', 'UserOriginalsTimeline', 'SearchTimeline'):
            with self.subTest(name=name):
                self.assertEqual(request_budget.operation(f'https://x.com/i/api/graphql/hash/{name}'), 'listing')
        self.assertEqual(request_budget.operation('https://x.com/i/api/graphql/hash/UserByRestId'), 'profile')

    def test_wait_reuses_one_request_identity_and_does_not_hold_heartbeat_lock(self):
        calls = []
        def request(method, path, body):
            value = decode(body)
            calls.append(value)
            return {'request_uuid': value['request_uuid'], 'source_scope': 'service:twitter',
                    'ready': len(calls) > 1, 'wait_ms': 0 if len(calls) > 1 else 20}
        self.lease.client._request = request
        self.lease.stop = Mock()
        self.lease.stop.wait.return_value = False
        self.producer.scan_mode = 'routine'
        permit = self.producer.request_source('https://x.com/i/api/graphql/hash/UserPhotoTimeline')
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0]['request_uuid'], calls[1]['request_uuid'])
        self.assertEqual((calls[0]['class'], calls[0]['operation']), ('routine', 'listing'))
        self.assertTrue(permit['ready'])
        self.lease.stop.wait.assert_called_once()

    def test_server_outage_pauses_without_making_a_source_request(self):
        self.lease.client._request = Mock(side_effect=Unavailable('offline'))
        with self.assertRaises(SourcePaused):
            self.producer.request_source('https://x.com/i/api/graphql/hash/UserPhotoTimeline')
        self.assertEqual(self.lease.failure, 'source_request_unavailable')

    def test_unavailable_profile_releases_turn_without_waiting_or_http(self):
        def request(method, path, body):
            value = decode(body)
            self.assertEqual(value['account_monitoring_protocol'], 1)
            return {'request_uuid': value['request_uuid'], 'source_scope': 'service:reddit',
                    'ready': False, 'wait_ms': 0, 'pause_reason': 'account_unavailable'}
        self.lease.client._request = Mock(side_effect=request)
        self.lease.stop = Mock()
        self.producer.scan_mode = 'routine'
        with self.assertRaises(SourceFailure) as raised:
            self.producer.request_source('https://www.reddit.com/search.json?q=author%3Aexample')
        self.assertEqual(raised.exception.code, 'account_check_pending')
        self.lease.stop.wait.assert_not_called()
        self.lease.client._request.assert_called_once()
        # gallery-dl can catch an extraction exception; the producer still
        # retains the pause so no successful coverage can be reported.
        with self.assertRaises(SourceFailure):
            self.producer.check()

    def test_rate_limit_hints_are_shared_and_bounded(self):
        response = SimpleNamespace(status_code=200, headers={'x-ratelimit-remaining': '0', 'x-ratelimit-reset': '45.5'})
        self.assertEqual(request_budget.retry_after(response), 46)
        response = SimpleNamespace(status_code=429, headers={'Retry-After': '120'})
        self.assertEqual(request_budget.retry_after(response), 120)
        response.headers['Retry-After'] = '99999999'
        self.assertEqual(request_budget.retry_after(response), 86400)
        response.headers['Retry-After'] = 'invalid'
        self.assertEqual(request_budget.retry_after(response), 0)  # The server owns adaptive fallback.


class NetworkSecurityTests(unittest.TestCase):
    def test_block_diagnostics_retain_reason_without_response_content(self):
        for response, reason in ((self.response(), 'network_security'), (self.response(429), 'http_429')):
            response.url = 'https://private-token@example.invalid'
            output = io.StringIO()
            with redirect_stderr(output):
                result = request_budget.response_result({'request_uuid': 'request', 'source_scope': 'service:reddit'}, response)
            logged = json.loads(output.getvalue())
            self.assertEqual(logged['block_reason'], reason)
            self.assertEqual(logged['http_status'], result['status'])
            self.assertEqual(logged['request_uuid'], 'request')
            self.assertNotIn('private-token', output.getvalue())
            self.assertNotIn('blocked by network security', output.getvalue())

    def response(self, status=403, content_type='text/html', body=b"<div>You've been blocked by network security.</div>"):
        import requests
        result = requests.Response()
        result.status_code = status
        result.headers['Content-Type'] = content_type
        result._content = body
        return result

    def test_block_is_distinct_from_missing_private_accounts_and_post_text(self):
        for status in (200, 403):
            response = self.response(status)
            result = request_budget.response_result({'request_uuid': 'request', 'source_scope': 'service:reddit'}, response)
            self.assertEqual(result, {'request_uuid': 'request', 'status': status,
                                     'retry_after_seconds': 0, 'block_reason': 'network_security'})
            self.assertFalse(request_budget.network_security(response, 'service:twitter'))
        for response in (self.response(404), self.response(content_type='application/json'),
                         self.response(body=b'<div>This community is private</div>')):
            self.assertFalse(request_budget.network_security(response, 'service:reddit'))
        self.assertTrue(request_budget.network_security(self.response(body=b"<div>You&#39;ve been <b>blocked</b> by network security.</div>"), 'service:reddit'))

    def test_block_after_large_inline_styles_is_not_missed(self):
        # The live block response put its message at byte 189318 of 189908.
        # Larger layouts must not silently fall back to an account failure.
        for prefix_bytes in (190000, 1024 * 1024):
            with self.subTest(prefix_bytes=prefix_bytes):
                body = (b'<html><head><style>' + b' ' * prefix_bytes
                        + b'</style></head><body><div>You&#39;ve been '
                        + b'<b>blocked</b> by network security.</div></body></html>')
                response = self.response(body=body)
                result = request_budget.response_result(
                    {'request_uuid': 'request', 'source_scope': 'service:reddit'}, response)
                self.assertEqual(result['block_reason'], 'network_security')
                self.assertEqual(result['status'], 403)
                response.headers['Content-Type'] = 'application/json'
                self.assertFalse(request_budget.network_security(response, 'service:reddit'))

    def test_short_retry_after_is_not_inflated_by_local_sleep_defaults(self):
        response = self.response(429)
        response.headers['Retry-After'] = '7'
        self.assertEqual(request_budget.retry_after(response), 7)
