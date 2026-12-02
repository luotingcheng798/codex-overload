# V7: Local proxy recovery (7890 / 7897)

Use `-Proxy auto` with the Windows installer (or `--proxy auto` with the relay).
Exit Codex before upgrading, uninstall the previous version using its original
directory, then install the new version. Explicit fixed proxy mode remains
available. Do not change account, model, or request contents.

- New requests use certificate-verified HTTPS CONNECT/TLS probes, without
  credentials or model API calls. The healthy result cache is 45 seconds.
- Both ports unavailable: wait for recovery for up to 30 seconds within the
  original request budget; recheck failures after 3 seconds. Concurrent requests
  share the same probe round. A healthy port can be selected after a 2-second
  grace period if the other probe is slow. Cancellation stops the waiting
  client, not another client's shared probe.
- A network failure before sending the POST may recover on the same or other
  healthy port, within the existing attempt cap. There is no direct fallback.
- When recovery is exhausted, local 503 includes Retry-After: 5. The client
  decides whether to retry. Socket-level timeouts may affect actual elapsed time.
- Once POST has been sent, its retries remain pinned; no rotation for overload,
  429, quota, access or policy errors. No replay of ambiguous/committed requests.
  The existing 5-attempt/120-second guard and TLS validation remain unchanged.
- Adopt the embedded retry hint and Retry-After-MS parsing from upstream commit
  1910d4e41651ee1599270f70b256ac0ec9eadd82 (MIT), keeping conservative
  classification. V7 also integrates the upstream large tool-echo handling,
  bounded post-commit SSE diagnostics and dashboard changes. The default
  prelude limit is 1 MiB for both raw and decoded bytes; see
  [large tool echoes](large-tool-echoes.md).

Offline regression tests:

    python -m unittest discover -s tests -p test_auto_proxy.py -v

These tests use simulated networks and must not call live model services.
Windows installation and real proxy behavior need separate verification.

Typical logs:

    diagnostic: response-compat v7 (upstream large SSE handling; bounded proxy recovery; conservative retry guard)
    diagnostic: auto proxy health (verified TLS) 7890=unavailable(ConnectionRefusedError) 7897=unavailable(TimeoutError)
    [12345] diagnostic: waiting for local proxy recovery
    [12345] diagnostic: auto proxy recovered port=7897
