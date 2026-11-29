from stash_ingest.outbox import SCHEMA
from test_outbox_migration import schema_twenty_two
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
import json
import sqlite3
from unittest.mock import Mock, patch
import unittest
import uuid

from stash_ingest.client import Client, Unavailable
from stash_ingest.launchers import reddit_main, redgifs_main
from stash_ingest.outbox import Capacity, Conflict, LeaseLost, Outbox
from stash_ingest.scheduled_calls import ScheduledCalls, advance_schedule
from stash_ingest.encoding import InvalidData, decode
from stash_ingest.source_calls import RETIRE_AFTER_SECONDS, SourceCalls, resolve_once
from helpers import PRODUCER, ROOT
import test_launchers


def spec():
    return {'service': 'reddit', 'mode': 'new', 'source': {'root_uuid': ROOT, 'operation': 'download',
        'policy_sha256': 'a' * 64, 'cooldown_seconds': 0,
        'window': {'since': '2026-10-17T07:00:00.000Z', 'until': '2026-10-24T07:00:00.000Z'}}}


class SchedulingTests(unittest.TestCase):
    def setUp(self):
        test_launchers.LauncherTests.setUp(self)
        self.now = 1000
        self.box = self.open()
        self.addCleanup(lambda: self.box.close())
        self.calls = ScheduledCalls(self.box)
        self.client = Mock(endpoint=self.box.endpoint, producer=PRODUCER)
        self.client.capabilities.return_value = {'source_subscriptions': True}
        self.client._request.return_value = {'items': [{'enabled': True, 'revision': 7, 'collection': {
            'uuid': '10000000-0000-4000-8000-000000000001', 'root_uuid': ROOT, 'namespace': 'native:reddit',
            'target_url': 'https://www.reddit.com/user/example/', 'state': 'active'}}], 'total': 1}

    invoke = test_launchers.LauncherTests.invoke

    def open(self):
        return Outbox(self.outbox, 'http://fixture.invalid', PRODUCER, clock=lambda: self.now)

    def record(self, call=None):
        return self.calls.record(call or self.call, 'b' * 64, spec)

    def test_launcher_saves_before_network_and_retry_freezes_original_policy_and_relative_window(self):
        self.value['source_category'] = 'reddit'
        self.profile.write_text(json.dumps(self.value))
        args = [*self.base, '--subscriptions', '--profile', str(self.profile), '--date-min-relative', '1 week ago']
        self.client.capabilities.side_effect = Unavailable('http_error', 503, 120)
        with patch('stash_ingest.launchers.Client', return_value=self.client), patch('stash_ingest.launchers.Outbox', side_effect=lambda *a, **k: self.open()):
            status, result, error = self.invoke(reddit_main, args)
            self.assertEqual((status, error, result['state']), (0, '', 'pending'))
            self.assertEqual(result['scheduling']['http_status'], 503)
            original = self.calls.definition(self.calls.find(self.call))
            self.profile.unlink()
            self.now += 60
            self.assertEqual(self.invoke(reddit_main, args)[1], result)
            self.assertEqual(self.client.capabilities.call_count, 1)
            self.assertEqual(self.invoke(reddit_main, [*args, '--strict-errors'])[0], 2)
        self.box.close()
        self.box = self.open()
        self.calls = ScheduledCalls(self.box)
        self.now += 60
        self.client.capabilities.side_effect = None
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'recorded')
        recorded = SourceCalls(self.box).summary(self.call)
        self.assertEqual(recorded['definition']['window'], original['source']['window'])
        self.assertEqual(recorded['definition']['policy_sha256'], original['source']['policy_sha256'])
        self.assertEqual(recorded['target_count'], 2)
        with patch('stash_ingest.launchers.Client', return_value=self.client):
            self.assertEqual(self.invoke(reddit_main, args)[1]['state'], 'recorded')
        self.assertEqual(self.client.capabilities.call_count, 2)

    def test_outage_retries_indefinitely_with_capped_delay_and_honors_retry_after(self):
        self.record()
        for attempt in range(1, 14):
            self.client.capabilities.side_effect = Unavailable('network_unavailable')
            result = advance_schedule(self.calls, self.client)
            self.assertEqual(result['state'], 'pending')
            self.assertEqual(result['available_at'] - self.now, min(300, 15 * 2 ** min(attempt-1, 5)))
            self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'idle')
            self.now = result['available_at']
        self.client.capabilities.side_effect = Unavailable('queue_full', 429, 3600)
        self.assertEqual(advance_schedule(self.calls, self.client)['available_at'], self.now + 3600)

    def test_redgifs_subscription_schedule_recovers_with_original_scope(self):
        self.value['source_category'] = 'redgifs'
        self.value['gallery']['skip'] = True
        self.profile.write_text(json.dumps(self.value))
        collection = self.client._request.return_value['items'][0]['collection']
        collection.update(namespace='native:redgifs', target_url='https://www.redgifs.com/users/uploader')
        args = [*self.base, '--subscriptions', '--profile', str(self.profile), '--full-history']
        self.client.capabilities.side_effect = Unavailable('network_unavailable')
        with patch('stash_ingest.launchers.Client', return_value=self.client), patch('stash_ingest.launchers.Outbox', side_effect=lambda *a, **k: self.open()):
            self.assertEqual(self.invoke(redgifs_main, args)[1]['state'], 'pending')
        self.box.close()
        self.box = self.open()
        self.calls = ScheduledCalls(self.box)
        self.now += 300
        self.client.capabilities.side_effect = None
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'recorded')
        definition = SourceCalls(self.box).summary(self.call)['definition']
        self.assertIsNone(definition['window']['since'])
        self.assertEqual(definition['subscriptions'], {collection['target_url']: {'collection_uuid': collection['uuid'], 'revision': 7}})
        self.assertEqual(SourceCalls(self.box).summary(self.call)['target_count'], 1)

    def test_authentication_and_malformed_responses_require_explicit_retry_without_blocking_other_calls(self):
        self.record()
        self.client.capabilities.side_effect = Unavailable('stash_token_rejected', 401)
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'review')
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'idle')
        second = str(uuid.uuid4())
        self.record(second)
        self.client.capabilities.side_effect = None
        self.assertEqual(advance_schedule(self.calls, self.client)['uuid'], second)
        self.calls.retry(self.call)
        self.client._request.return_value = {'items': 'not a list'}
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'review')

    def test_interruption_and_stale_lease_cannot_duplicate_handoff(self):
        self.record()
        old = self.calls.claim()
        self.box.close()
        self.box = self.open()
        self.calls = ScheduledCalls(self.box)
        self.now += 901
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'recorded')
        with self.assertRaises(LeaseLost):
            self.calls.finish(old, [], {})
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'idle')
        self.assertEqual(SourceCalls(self.box).summary()['calls'], 1)

    def test_handoff_rolls_back_both_sides_and_can_resume(self):
        self.record()
        self.box.db.execute("""CREATE TRIGGER stop_handoff BEFORE UPDATE ON scheduled_calls WHEN NEW.state='recorded'
            BEGIN SELECT RAISE(ABORT,'interrupted'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            advance_schedule(self.calls, self.client)
        self.assertEqual(SourceCalls(self.box).summary()['calls'], 0)
        self.box.db.execute('DROP TRIGGER stop_handoff')
        self.now += 901
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'recorded')

    def test_empty_subscription_list_is_final_and_capacity_retains_intents(self):
        self.record()
        with self.assertRaises(Capacity):
            ScheduledCalls(self.box, max_calls=1).record(str(uuid.uuid4()), 'b'*64, spec)
        self.client._request.return_value = {'items': [], 'total': 0}
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'empty')
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'idle')

    def test_concurrent_recorders_keep_one_intent_and_changed_options_conflict(self):
        def record(_):
            with closing(self.open()) as box:
                return ScheduledCalls(box).record(self.call, 'b'*64, spec)
        with ThreadPoolExecutor(max_workers=4) as workers:
            results = list(workers.map(record, range(8)))
        self.assertTrue(all(value == results[0] for value in results))
        with self.assertRaises(Conflict):
            self.calls.record(self.call, 'c'*64, spec)
        self.calls.record(self.call, 'b'*64, Mock(side_effect=AssertionError('recomputed')))

    def test_upgrade_from_nineteen_preserves_existing_caller_and_can_reopen(self):
        value = spec()['source']
        SourceCalls(self.box).record(self.call, 'b'*64, lambda: {**value, 'targets': ['https://example.invalid/profile']})
        before = SourceCalls(self.box).summary(self.call)
        self.box.db.execute('DROP TABLE scheduled_calls')
        self.box.db.execute("DROP INDEX request_run_tickets")
        schema_twenty_two(self.box.db)
        self.box.db.execute('PRAGMA user_version=19')
        self.box.close()
        self.box = self.open()
        self.assertEqual(self.box.db.execute('PRAGMA user_version').fetchone()[0], SCHEMA)
        self.assertEqual(SourceCalls(self.box).summary(self.call), before)

    def test_real_http_503_response_is_retained_with_status_but_without_response_secrets(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import os
        import threading
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_GET(self):
                self.send_response(503)
                self.send_header('Retry-After', '240')
                self.end_headers()
                self.wfile.write(b'private upstream diagnostic')
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            endpoint = f'http://127.0.0.1:{server.server_port}'
            with closing(Outbox(self.directory/'http.sqlite', endpoint, PRODUCER, clock=lambda: self.now)) as box:
                calls = ScheduledCalls(box)
                calls.record(self.call, 'b'*64, spec)
                with patch.dict(os.environ, {'STASH_INGEST_TOKEN': 'fixture-secret'}):
                    result = advance_schedule(calls, Client(endpoint, PRODUCER))
                self.assertEqual((result['state'], result['http_status'], result['available_at']), ('pending', 503, self.now+240))
                self.assertNotIn('private', json.dumps(result))
                self.assertNotIn('fixture-secret', json.dumps(result))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(5)

    def test_dispatch_retries_scheduling_while_other_work_can_progress(self):
        from types import SimpleNamespace
        from stash_ingest.worker_dispatch import dispatch_all
        self.record()
        self.client.capabilities.side_effect = Unavailable('http_error', 503)
        profiles = SimpleNamespace(uuid=str(uuid.uuid4()), entries=[])
        with patch('stash_ingest.worker_dispatch.WorkerDispatcher.once', return_value={'state': 'source_succeeded'}) as work:
            result = dispatch_all(self.box, self.client, profiles)
        self.assertEqual(result['scheduling']['state'], 'pending')
        self.assertEqual(result['state'], 'source_succeeded')
        work.assert_called_once()

    def test_later_subscription_page_failure_never_commits_a_partial_target_list(self):
        self.record()
        original = self.calls.definition(self.calls.find(self.call))
        template = self.client._request.return_value['items'][0]
        items = [{**template, 'collection': {**template['collection'],
            'uuid': f'10000000-0000-4000-8000-{i:012d}',
            'target_url': f'https://www.reddit.com/user/example{i}/'}} for i in range(1,101)]
        self.client._request.side_effect = [{'items': items, 'total': 100}, Unavailable('http_error', 503)]
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'pending')
        self.assertEqual(SourceCalls(self.box).summary()['calls'], 0)
        self.now += 15
        self.client._request.side_effect = [{'items': items, 'total': 100}, {'items': [], 'total': 100}]
        self.assertEqual(advance_schedule(self.calls, self.client)['state'], 'recorded')
        recorded = SourceCalls(self.box).summary(self.call)
        self.assertEqual(recorded['target_count'], 200)
        self.assertEqual(recorded['definition']['window'], original['source']['window'])

    def test_http_recovery_classification_retains_terminal_errors_for_review(self):
        for status in (408, 425, 429, 500, 502, 503, 504, 400, 401, 403, 404, 409, 422):
            call = str(uuid.uuid4())
            self.record(call)
            self.client.capabilities.side_effect = Unavailable('http_error', status)
            result = advance_schedule(self.calls, self.client, call=call)
            self.assertEqual(result['state'], 'pending' if status in (408,425,429,500,502,503,504) else 'review')
            self.assertEqual(result['http_status'], status)


class RetirementTests(unittest.TestCase):
    COLLECTION = '10000000-0000-4000-8000-000000000001'
    open, record = SchedulingTests.open, SchedulingTests.record

    def setUp(self):
        SchedulingTests.setUp(self)
        self.page = self.client._request.return_value
        self.unresolved = set()
        self.client._request.return_value = None
        self.client._request.side_effect = self.http
        self.client.capabilities.return_value = {'source_subscriptions': True, 'collection_lookup': True}

    def http(self, method, route, body=None, **kwargs):
        if route != '/collections/lookup':
            return self.page
        request = decode(body)
        return {'root_uuid': request['root_uuid'], 'targets': [{'target_url': url, 'has_more': False,
            'candidates': [] if url in self.unresolved else [
                {'collection_uuid': self.COLLECTION, 'collection_revision': 1, 'state': 'active', 'retrieval_url': url}]}
            for url in request['targets']]}

    def queued(self):
        call = str(uuid.uuid4())
        self.record(call)
        self.assertEqual(advance_schedule(self.calls, self.client, call=call)['state'], 'recorded')
        while resolve_once(SourceCalls(self.box), self.client)['state'] not in ('idle',):
            pass
        return call

    def rows(self, call):
        db = self.box.db
        return tuple(db.execute(f'SELECT count(*) FROM {table} WHERE {column}=?', (call,)).fetchone()[0]
                     for table, column in (('scheduled_calls', 'uuid'), ('source_calls', 'uuid'), ('source_call_targets', 'call_uuid')))

    def count(self, table):
        return self.box.db.execute(f'SELECT count(*) FROM {table}').fetchone()[0]

    def test_full_snapshot_capacity_retires_the_oldest_finished_schedule_and_keeps_its_tickets(self):
        with patch.dict(SourceCalls.__init__.__kwdefaults__, {'max_targets': 4}):
            old, kept = self.queued(), self.queued()
            self.assertEqual(SourceCalls(self.box).summary(old)['counts']['queued'], 2)
            tickets, requests = self.count('run_intent_tickets'), self.count('run_intents')
            self.now += RETIRE_AFTER_SECONDS
            new = str(uuid.uuid4())
            self.record(new)
            self.assertEqual(advance_schedule(self.calls, self.client, call=new)['state'], 'recorded')
        self.assertEqual(self.rows(old), (0, 0, 0))
        self.assertEqual(self.rows(kept), (1, 1, 2))
        self.assertEqual(self.rows(new), (1, 1, 2))
        self.assertEqual((self.count('run_intent_tickets'), self.count('run_intents')), (tickets, requests))
        with self.assertRaises(InvalidData):
            self.calls.summary(old)

    def test_recent_reviewed_and_other_callers_snapshots_hold_capacity(self):
        with patch.dict(SourceCalls.__init__.__kwdefaults__, {'max_targets': 2}):
            recent = self.queued()
            self.now += RETIRE_AFTER_SECONDS - 1
            waiting = str(uuid.uuid4())
            self.record(waiting)
            result = advance_schedule(self.calls, self.client, call=waiting)
            self.assertEqual((result['state'], result['error_code']), ('pending', 'caller_submission_capacity'))
            self.assertEqual(self.rows(recent), (1, 1, 2))
            # Once old enough, the next retry records the waiting intent.
            self.now += 300
            self.assertEqual(advance_schedule(self.calls, self.client, call=waiting)['state'], 'recorded')
            self.assertEqual(self.rows(recent), (0, 0, 0))

            reviewed = waiting
            self.unresolved = {row[0] for row in self.box.db.execute(
                'SELECT target_url FROM source_call_targets WHERE call_uuid=? LIMIT 1', (reviewed,))}
            while resolve_once(SourceCalls(self.box), self.client)['state'] != 'idle':
                pass
            self.assertEqual(SourceCalls(self.box).summary(reviewed)['state'], 'review')
            self.now += 2 * RETIRE_AFTER_SECONDS
            blocked = str(uuid.uuid4())
            self.record(blocked)
            self.assertEqual(advance_schedule(self.calls, self.client, call=blocked)['state'], 'pending')
            self.assertEqual(self.rows(reviewed), (1, 1, 2))

    def test_direct_caller_snapshots_are_never_retired(self):
        calls = SourceCalls(self.box, max_targets=1)
        target = 'https://www.reddit.com/user/example/submitted/?sort=new'
        direct = str(uuid.uuid4())
        calls.record(direct, 'b' * 64, lambda: {**spec()['source'], 'targets': [target]})
        while resolve_once(calls, self.client)['state'] != 'idle':
            pass
        self.now += 2 * RETIRE_AFTER_SECONDS
        with self.assertRaises(Capacity):
            calls.record(str(uuid.uuid4()), 'b' * 64, lambda: {**spec()['source'], 'targets': [target]})
        self.assertEqual(calls.summary(direct)['counts']['queued'], 1)

    def test_full_scheduling_capacity_retires_old_empty_and_finished_intents(self):
        limited = ScheduledCalls(self.box, max_calls=2)
        empty = str(uuid.uuid4())
        self.record(empty)
        self.page, saved = {'items': [], 'total': 0}, self.page
        self.assertEqual(advance_schedule(self.calls, self.client, call=empty)['state'], 'empty')
        self.page = saved
        finished = self.queued()
        with self.assertRaises(Capacity):
            limited.record(str(uuid.uuid4()), 'b' * 64, spec)
        self.now += RETIRE_AFTER_SECONDS
        limited.record(str(uuid.uuid4()), 'b' * 64, spec)
        self.assertEqual(self.rows(empty), (0, 0, 0))
        self.assertEqual(self.rows(finished), (1, 1, 2))
        limited.record(str(uuid.uuid4()), 'b' * 64, spec)
        self.assertEqual(self.rows(finished), (0, 0, 0))

