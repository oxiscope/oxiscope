#!/usr/bin/env python3
"""Real SDK -> local server -> HTTP/CLI/MCP assertions -> crash/restart verification.
No credentials or user event data are written to the JSON report.
"""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
TS = ROOT / 'tests/sdk/typescript'
RUST = ROOT / 'tests/sdk/rust'


def run(command, **kwargs):
    return subprocess.run(command, check=True, text=True, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--install', action='store_true', help='npm ci and install Chromium for the pinned Playwright')
    parser.add_argument('--skip-browser', action='store_true', help='Mark browser SKIPPED, never PASS')
    parser.add_argument('--report', type=Path, default=ROOT / 'target/sdk-harness.json')
    args = parser.parse_args()
    report = {'schema_version': 1, 'started_at': datetime.now(timezone.utc).isoformat(),
              'status': 'running', 'results': [], 'checks': []}
    proc = None
    args.report.parent.mkdir(parents=True, exist_ok=True)
    try:
        run(['cargo', 'build', '--locked', '-p', 'oxi-server'], cwd=ROOT)
        run(['cargo', 'build', '--locked', '--manifest-path', str(RUST / 'Cargo.toml')], cwd=ROOT)
        if args.install:
            run(['npm', 'ci', '--no-audit', '--no-fund'], cwd=TS)
            if not args.skip_browser:
                run(['npx', '--no-install', 'playwright', 'install', 'chromium'], cwd=TS)
        binary = ROOT / 'target/debug' / ('oxiscope.exe' if os.name == 'nt' else 'oxiscope')
        with tempfile.TemporaryDirectory(prefix='oxiscope-sdk-') as tmp:
            data = Path(tmp) / 'data'
            with socket.socket() as s:
                s.bind(('127.0.0.1', 0))
                port = s.getsockname()[1]
            base = f'http://127.0.0.1:{port}'
            command = [str(binary), '--data-dir', str(data), '--host', '127.0.0.1', '--port', str(port), '--base-url', base]
            config = json.loads(run(command + ['config'], capture_output=True).stdout)
            env = dict(os.environ, SENTRY_DSN=config['dsn'])
            headers = {'Authorization': 'Bearer ' + config['api_token']}

            def get(path, authorized=True):
                req = urllib.request.Request(base + path, headers=headers if authorized else {})
                with urllib.request.urlopen(req, timeout=5) as response:
                    return json.load(response)

            def start():
                p = subprocess.Popen(command + ['serve'], stdout=subprocess.DEVNULL, stderr=log)
                for _ in range(100):
                    if p.poll() is not None:
                        raise RuntimeError('server exited during startup')
                    try:
                        get('/health/ready', False)
                        return p
                    except (OSError, urllib.error.URLError):
                        time.sleep(.1)
                p.kill(); p.wait()
                raise RuntimeError('server did not become ready')

            with open(Path(tmp) / 'server.log', 'w+') as log:
                proc = start()
                try:
                    try:
                        get('/api/v1/issues', False)
                        raise AssertionError('unauthenticated issue read allowed')
                    except urllib.error.HTTPError as error:
                        assert error.code == 401
                    report['checks'].append('private_reads_require_api_token')
                    fixtures = [(['npx', '--no-install', 'tsx', 'node.ts'], TS)]
                    if not args.skip_browser:
                        fixtures.append((['npx', '--no-install', 'tsx', 'browser.ts'], TS))
                    else:
                        report['results'].append({'sdk': 'typescript-browser', 'status': 'skipped'})
                    rust_binary = RUST / 'target/debug' / ('oxiscope-sdk-fixture.exe' if os.name == 'nt' else 'oxiscope-sdk-fixture')
                    fixtures.append(([str(rust_binary)], ROOT))
                    all_ids = []
                    for cmd, cwd in fixtures:
                        result = json.loads(run(cmd, cwd=cwd, env=env, capture_output=True, timeout=120).stdout.strip().splitlines()[-1])
                        assert len(result['ids']) == 3 and len(set(result['ids'])) == 3
                        for index, event_id in enumerate(result['ids']):
                            event = get('/api/v1/events/' + event_id)
                            assert event['event_id'] == event_id
                            assert event['tags']['harness'] == result['sdk']
                            assert event['release'] == 'sdk-harness@1'
                            assert event['environment'] == 'test'
                            assert event['contexts']['harness']['unicode'] == '部署測試'
                            breadcrumbs = event['breadcrumbs']
                            if isinstance(breadcrumbs, dict): breadcrumbs = breadcrumbs['values']
                            assert any(b.get('message') == 'before capture' for b in breadcrumbs)
                            assert event['sdk']['version'] == result['version']
                            if index < 2:
                                assert event['exception']['values'], 'missing exception chain'
                                frames = [f for e in event['exception']['values'] for f in e.get('stacktrace', {}).get('frames', [])]
                                # Rust can attach its backtrace to the current thread.
                                frames += event.get('stacktrace', {}).get('frames', [])
                                threads = event.get('threads', {})
                                if isinstance(threads, dict): threads = threads.get('values', [])
                                frames += [f for t in threads for f in t.get('stacktrace', {}).get('frames', [])]
                                assert frames, 'missing stack trace'
                        all_ids.extend(result['ids'])
                        result['status'] = 'pass'
                        report['results'].append(result)
                        print(f"PASS {result['sdk']} {result['version']}: 3 persisted events", flush=True)
                    issues = get('/api/v1/issues')['items']
                    producers = sum(r.get('status') == 'pass' for r in report['results'])
                    assert len(issues) == producers * 2
                    assert sorted(i['count'] for i in issues) == [1] * producers + [2] * producers
                    report['checks'].append('custom_fingerprint_grouping')
                    cli = json.loads(run(command + ['issues'], capture_output=True).stdout)
                    assert cli['items'] == issues
                    requests = [
                        {'jsonrpc': '2.0', 'id': 1, 'method': 'initialize', 'params': {'protocolVersion': '2025-11-25', 'capabilities': {}, 'clientInfo': {'name': 'sdk-harness', 'version': '1'}}},
                        {'jsonrpc': '2.0', 'method': 'notifications/initialized'},
                        {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/list'},
                        {'jsonrpc': '2.0', 'id': 3, 'method': 'tools/call', 'params': {'name': 'get_issue_context', 'arguments': {'issue_id': issues[0]['id']}}},
                    ]
                    replies = run(command + ['mcp'], input=''.join(json.dumps(r) + '\n' for r in requests), capture_output=True, timeout=15)
                    replies = [json.loads(line) for line in replies.stdout.splitlines()]
                    assert len(replies) == 3
                    assert len(replies[1]['result']['tools']) == 3
                    context = json.loads(replies[2]['result']['content'][0]['text'])
                    assert context['issue']['id'] == issues[0]['id']
                    assert context['event']['data']['event_id'] == issues[0]['latest_event_id']
                    report['checks'].append('cli_and_mcp_investigation')
                    proc.kill(); proc.wait(timeout=10)
                    proc = start()
                    for event_id in all_ids:
                        assert get('/api/v1/events/' + event_id)['event_id'] == event_id
                    assert get('/api/v1/issues')['items'] == issues
                    report['checks'].append('acknowledged_events_survive_process_kill_and_restart')
                    report['status'] = 'pass'
                finally:
                    if proc and proc.poll() is None:
                        proc.terminate()
                        try: proc.wait(timeout=10)
                        except subprocess.TimeoutExpired: proc.kill(); proc.wait()
                    if report['status'] != 'pass':
                        log.seek(0)
                        print(log.read()[-4000:])
    except Exception as error:
        report['status'] = 'fail'
        report['error'] = type(error).__name__
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            # SDK diagnostics may contain DSNs: avoid copying secrets into report/output.
            print('Fixture failed; stderr withheld because SDK diagnostics may contain credentials.')
        raise
    finally:
        args.report.write_text(json.dumps(report, indent=2) + '\n')
        print(f"Report: {args.report}")

if __name__ == '__main__':
    main()
