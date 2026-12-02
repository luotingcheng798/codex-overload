"""Isolated automatic proxy tests; no real model calls or credentials."""
import http.client
import importlib.util
import ssl
import threading
import time
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('relay_auto_test', ROOT / 'relay' / 'relay.py')
relay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(relay)
R0, R1 = ('127.0.0.1', 7890), ('127.0.0.1', 7897)


class AutoProxyTests(unittest.TestCase):
    def setUp(self):
        relay.ARGS = types.SimpleNamespace(log='')

    def choose(self, pool, excluded=()):
        return pool.choose(time.monotonic() + 3, excluded)

    def test_parallel_probe_and_fastest_cached_route(self):
        barrier = threading.Barrier(2)
        calls = []
        def probe(host, port, route, timeout):
            calls.append(route)
            barrier.wait(timeout=2)
            return 0.4 if route == R0 else 0.1
        pool = relay.AutoProxyPool('example.invalid', 443, probe)
        self.assertEqual(self.choose(pool), R1)
        self.assertEqual(self.choose(pool), R1)
        self.assertCountEqual(calls, [R0, R1])

    def test_failed_route_switches_to_cached_alternative(self):
        calls = []
        def probe(host, port, route, timeout):
            calls.append(route)
            return 0.1 if route == R0 else 0.5
        pool = relay.AutoProxyPool('example.invalid', 443, probe)
        self.assertEqual(self.choose(pool), R0)
        pool.mark_failed(R0)
        self.assertEqual(self.choose(pool, {R0}), R1)
        self.assertEqual(len(calls), 2)

    def test_failover_reprobes_previously_unavailable_alternative(self):
        up = {R0: True, R1: False}
        def probe(host, port, route, timeout):
            if not up[route]:
                raise ConnectionRefusedError()
            return 0.1
        pool = relay.AutoProxyPool('example.invalid', 443, probe)
        self.assertEqual(self.choose(pool), R0)
        up.update({R0: False, R1: True})
        pool.mark_failed(R0)
        self.assertEqual(self.choose(pool, {R0}), R1)

    def test_all_down_does_not_fall_back_to_direct(self):
        def probe(*args):
            raise ConnectionRefusedError()
        pool = relay.AutoProxyPool('example.invalid', 443, probe)
        with self.assertRaises(relay.ProxyUnavailable):
            self.choose(pool)
        relay.ARGS = types.SimpleNamespace(log='', proxy='auto', proxy_pool=pool,
                                            upstream_host='example.invalid', upstream_port=443)
        with self.assertRaises(relay.ProxyUnavailable):
            relay.upstream_connection(1)

    def test_certificate_and_policy_errors_are_not_network_failover(self):
        self.assertFalse(relay.proxy_connect_failure(ssl.SSLCertVerificationError('invalid')))
        self.assertFalse(relay.proxy_connect_failure(OSError('Tunnel connection failed: 403 Forbidden')))
        self.assertTrue(relay.proxy_connect_failure(ConnectionRefusedError()))
        self.assertTrue(relay.proxy_connect_failure(ssl.SSLEOFError()))

    def test_hysteresis_and_refresh(self):
        delays = {R0: 0.1, R1: 0.5}
        pool = relay.AutoProxyPool('example.invalid', 443, lambda h,p,r,t: delays[r])
        self.assertEqual(self.choose(pool), R0)
        delays.update({R0: 0.2, R1: 0.1})
        pool.checked_at -= 46
        self.assertEqual(self.choose(pool), R0)
        delays.update({R0: 1.0, R1: 0.1})
        pool.checked_at -= 46
        self.assertEqual(self.choose(pool), R1)

    def test_probe_does_not_send_http_request(self):
        conn = mock.Mock()
        with mock.patch.object(relay, 'make_proxy_connection', return_value=conn):
            self.assertGreaterEqual(relay.probe_proxy('example.invalid', 443, R0, 1), 0)
        conn.connect.assert_called_once()
        conn.request.assert_not_called()
        conn.close.assert_called_once()


class AutoProxyRequestTests(unittest.TestCase):
    def setUp(self):
        self.pool = mock.Mock()
        self.pool.routes = (R0, R1)
        self.pool.choose.side_effect = [R0, R1]
        relay.ARGS = types.SimpleNamespace(log='', proxy='auto', proxy_pool=self.pool,
            upstream_host='example.invalid', upstream_port=443, upstream_scheme='https',
            upstream_prefix='', total_budget=5, max_attempts=5, timeout=2,
            commit_deadline=2, backoff_base=0, backoff_max=0)
        self.server = relay.LocalRelayServer(('127.0.0.1', 0), relay.Handler)
        self.worker = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.worker.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.worker.join(timeout=2)

    def request(self, results):
        with mock.patch.object(relay, 'attempt', side_effect=results) as attempt:
            conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=5)
            try:
                conn.request('POST', '/responses', b'{}')
                resp = conn.getresponse()
                status, body = resp.status, resp.read()
            finally:
                conn.close()
        routes = [call.kwargs['proxy_route'] for call in attempt.call_args_list]
        return status, body, routes

    def test_pre_send_network_failure_can_switch_once(self):
        refused = ('proxy_retry', 0, {}, b'', None, 'connect error: ConnectionRefusedError')
        ok = ('passthrough', 200, {}, b'OK', None, 'done')
        self.assertEqual(self.request([refused, ok]), (200, b'OK', [R0, R1]))
        self.pool.mark_failed.assert_called_once_with(R0)

    def test_overload_retry_is_pinned(self):
        overload = ('retry', 200, {}, b'overload', None, 'overload')
        ok = ('passthrough', 200, {}, b'OK', None, 'done')
        self.assertEqual(self.request([overload, ok]), (200, b'OK', [R0, R0]))
        self.pool.choose.assert_called_once()
        self.pool.mark_failed.assert_not_called()

    def test_network_failure_after_overload_does_not_rotate(self):
        overload = ('retry', 200, {}, b'overload', None, 'overload')
        refused = ('proxy_retry', 0, {}, b'', None, 'connect error: ConnectionRefusedError')
        status, body, routes = self.request([overload, refused])
        self.assertEqual(status, 503)
        self.assertEqual(routes, [R0, R0])
        self.pool.choose.assert_called_once()

    def test_rate_limit_and_auth_errors_pass_through_without_switching(self):
        for status in (401, 403, 429):
            with self.subTest(status=status):
                self.pool.reset_mock()
                self.pool.choose.side_effect = [R0, R1]
                err = ('passthrough', status, {'Retry-After': '6'}, b'limited', None, 'denied')
                self.assertEqual(self.request([err]), (status, b'limited', [R0]))
                self.pool.choose.assert_called_once()
                self.pool.mark_failed.assert_not_called()

    def test_ambiguous_sent_request_never_switches(self):
        err = ('passthrough', 502, {}, b'interrupted', None, 'transport interrupted')
        self.assertEqual(self.request([err]), (502, b'interrupted', [R0]))
        self.pool.mark_failed.assert_not_called()

    def test_no_healthy_route_never_attempts_post(self):
        self.pool.choose.side_effect = relay.ProxyUnavailable('no healthy configured local proxy')
        with mock.patch.object(relay, 'AUTO_RECOVERY_WAIT', 0.15):
            status, body, routes = self.request([])
        self.assertEqual(status, 503)
        self.assertIn(b'no healthy local proxy', body)
        self.assertEqual(routes, [])



class RecoveryTests(unittest.TestCase):
    def setUp(self):
        relay.ARGS = types.SimpleNamespace(log='')
        p = mock.patch.object(relay, 'AUTO_RECHECK', 0.04)
        p.start()
        self.addCleanup(p.stop)
        p = mock.patch.object(relay, 'AUTO_FAST_ROUTE_GRACE', 0.12)
        p.start()
        self.addCleanup(p.stop)

    def pool(self, probe):
        return relay.AutoProxyPool('example.invalid', 443, probe)

    def test_same_route_recovers_without_a_model_request(self):
        start = time.monotonic()
        def probe(host, port, route, timeout):
            if route == R1 and time.monotonic() - start > 0.1:
                return 0.1
            raise ConnectionRefusedError()
        self.assertEqual(relay.wait_for_proxy(self.pool(probe), start + 2, lambda: False), R1)

    def test_outage_wait_is_bounded(self):
        def probe(*args):
            raise ConnectionRefusedError()
        start = time.monotonic()
        with self.assertRaises(relay.ProxyUnavailable):
            relay.wait_for_proxy(self.pool(probe), start + 0.2, lambda: False)
        self.assertLess(time.monotonic() - start, 0.8)

    def test_client_cancellation_interrupts_recovery(self):
        cancel, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        def probe(*args):
            release.wait(2)
            return 0.1
        timer = threading.Timer(0.1, cancel.set)
        timer.start()
        self.addCleanup(timer.cancel)
        start = time.monotonic()
        with self.assertRaises(relay.ProxyCancelled):
            relay.wait_for_proxy(self.pool(probe), start + 3, cancel.is_set)
        self.assertLess(time.monotonic() - start, 0.8)

    def test_concurrent_requests_share_probes(self):
        calls, results = [], []
        release = threading.Event()
        self.addCleanup(release.set)
        def probe(host, port, route, timeout):
            calls.append(route)
            release.wait(2)
            return 0.1 if route == R1 else 0.5
        pool = self.pool(probe)
        workers = [threading.Thread(target=lambda: results.append(
            relay.wait_for_proxy(pool, time.monotonic() + 3, lambda: False))) for _ in range(8)]
        for worker in workers:
            worker.start()
        time.sleep(0.1)
        release.set()
        for worker in workers:
            worker.join(3)
        self.assertCountEqual(calls, [R0, R1])
        self.assertEqual(results, [R1] * 8)

    def test_slow_secondary_does_not_block_healthy_route(self):
        release = threading.Event()
        self.addCleanup(release.set)
        def probe(host, port, route, timeout):
            if route == R0:
                release.wait(2)
                raise TimeoutError()
            return 0.1
        start = time.monotonic()
        route = self.pool(probe).choose(start + 2)
        self.assertEqual(route, R1)
        self.assertLess(time.monotonic() - start, 0.8)

    def test_retry_after_milliseconds_and_malformed_hints(self):
        headers = relay.ResponseHeaders({'Retry-After': '2', 'Retry-After-MS': '2500'})
        headers.event_retry_after = 4
        self.assertEqual(relay.retry_after(headers), 4)
        self.assertEqual(relay.retry_after({'Retry-After': 'nan'}), 0)
        self.assertEqual(relay.retry_after({'Retry-After': {}}), 0)
        self.assertEqual(relay.event_retry_delay(b'{"response":{"error":{"headers":{"Retry-After-MS":8000}}}}'), 8)
        self.assertEqual(relay.event_retry_delay(b'bad'), 0)
        self.assertEqual(relay.retry_after(relay.mark_sse(headers)), 4)
        self.assertEqual(relay.retry_after(relay.decoded_error_headers(headers)), 4)


if __name__ == '__main__':
    unittest.main()
