"""End-to-end verification suite for `PiDurableRuntime` and `PiDurableVeFaaSRuntime`.

Exercises unmodified `Host` + `Pump` + `consumer.py` against a real Node 24
`@earendil-works/pi-durable@1.12.0` + `@earendil-works/pi-ai@1.12.0` sidecar process:
  1. Live `wal/full` SQLite PRAGMA verification, `.writer` POSIX `flock`, and `wal/normal` negative control.
  2. Multi-turn `NotebookDoc` + workspace persistence across `pause()` -> `wake`, `Items` 6-state CRUD,
     `unit_files` desk reads, and strict `ext-*` external conversation zero-tool/zero-memory isolation.
  3. Host `sentinel.py` brokered `external_write` and `model_proxy.py` + `FakeProvider` via `@earendil-works/pi-ai`.
  4. `PiDurableVeFaaSRuntime` (`vefaas_cells` S5 Broker + HTTP `/v1/shell/exec` data plane) +
     `ov_memory_proxy` two-tier outbox outage/drain convergence + verifiable `delete` (`residue() == []`).
  5. Unmodified `drills/crash.py` `SIGKILL` across all 4 boundaries (`K0`, `K1`, `K2`, `K3`) +
     `ov-crash-gate` `after_http_before_mark` `SIGKILL` replay deduplication.
"""

from __future__ import annotations

import json
import os
import signal
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from bot_host.edge import host as host_mod
from bot_host.units import model_proxy, ov_memory_proxy, runtime as runtime_mod, vefaas_cells
from bot_host.units.model_proxy import ModelProxy
from bot_host.units.ov_memory_proxy import MemoryProxy
from bot_host.units.root_files import exclusive
from bot_host.units.runtime import PiDurableRuntime, checked
from drills import crash as crash_drill
from drills.demo import DrillPump
from drills.fake_provider import FakeProvider
from drills.fixtures import until
from test_ov_memory_proxy import MockOpenVikingServer
from test_vefaas_cells import make_offline_broker


@pytest.fixture(autouse=True)
def reset_shared_brokers(monkeypatch: pytest.MonkeyPatch):
    for key in (
        'BOT_OV_API_KEY',
        'BOT_OV_BASE_URL',
        'BOT_OV_TENANT_ID',
        'BOT_OV_OWNER_USER_ID',
        'BOT_MODEL_API_KEY',
        'BOT_MODEL_BASE_URL',
        'BOT_MODEL',
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(ov_memory_proxy, '_shared', None)
    monkeypatch.setattr(model_proxy, '_shared', None)
    vefaas_cells.reset_shared()
    yield
    if ov_memory_proxy._shared is not None:
        ov_memory_proxy._shared.close()
        monkeypatch.setattr(ov_memory_proxy, '_shared', None)
    if model_proxy._shared is not None:
        model_proxy._shared.close()
        monkeypatch.setattr(model_proxy, '_shared', None)
    vefaas_cells.reset_shared()


class LocalHttpSandboxDataPlane:
    """Real loopback HTTP server implementing AIO Sandbox `/v1/sandbox` and `/v1/shell/exec`."""

    def __init__(self) -> None:
        self.commands: list[tuple[str, str]] = []
        server_ref = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *args: Any) -> None:
                pass

            def _reply(self, code: int, payload: dict[str, Any]) -> None:
                raw = json.dumps(payload).encode('utf-8')
                self.close_connection = True
                self.send_response(code)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.send_header('Connection', 'close')
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:
                if self.path.endswith('/v1/sandbox'):
                    return self._reply(200, {'status': 'ok'})
                self._reply(404, {'message': 'not found'})

            def do_POST(self) -> None:
                length = int(self.headers.get('Content-Length') or '0')
                body = json.loads(self.rfile.read(length).decode('utf-8')) if length > 0 else {}
                if self.path.endswith('/v1/shell/exec'):
                    instance = self.headers.get('X-Faas-Instance-Name', 'unknown')
                    cmd = str(body.get('command', ''))
                    server_ref.commands.append((instance, cmd))
                    return self._reply(
                        200,
                        {
                            'success': True,
                            'code': 0,
                            'message': 'ok',
                            'data': {
                                'output': f's5-exec[{instance}]: {cmd}\n',
                                'exit_code': 0,
                                'status': 'completed',
                            },
                        },
                    )
                self._reply(404, {'message': 'not found'})

        self._httpd = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self._httpd.daemon_threads = True
        self.url = f'http://127.0.0.1:{self._httpd.server_port}'
        threading.Thread(target=self._httpd.serve_forever, name='fake-aio-http', daemon=True).start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()


class LocalExternalGrantServer:
    """Loopback external grant target recording `Idempotency-Key` and `Bearer` headers from `sentinel.py`."""

    def __init__(self) -> None:
        self.received: list[dict[str, Any]] = []
        target = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *args: Any) -> None:
                pass

            def do_POST(self) -> None:
                length = int(self.headers.get('Content-Length') or '0')
                payload = json.loads(self.rfile.read(length).decode('utf-8'))
                target.received.append(
                    {
                        'auth': self.headers.get('Authorization'),
                        'idempotency_key': self.headers.get('Idempotency-Key'),
                        'body': payload,
                    }
                )
                raw = json.dumps({'id': f'ticket-{len(target.received)}'}).encode('utf-8')
                self.close_connection = True
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.send_header('Connection', 'close')
                self.end_headers()
                self.wfile.write(raw)

        self._httpd = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self._httpd.daemon_threads = True
        self.url = f'http://127.0.0.1:{self._httpd.server_port}/issues'
        threading.Thread(target=self._httpd.serve_forever, name='grant-target', daemon=True).start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()


def test_pi_durable_live_wal_full_writer_flock_and_negative_control(tmp_path: Path) -> None:
    service = host_mod.Host(tmp_path / 'full', backend='pi_durable', idle=0.25, pump=DrillPump)
    try:
        service.execute('register', 'heron', 'chat')
        worker = service.pumps['heron']
        worker.barrier_timeout = 60
        worker.hold = True
        service.execute('send', 'chat', '1', 'remember cedar')
        until(lambda: service.store.receipt('heron', 1)['reply'] or worker.error, timeout=60)
        assert not worker.error
        assert worker.draining.wait(30)

        unit = worker.runtime
        assert unit.rss_mib() > 0
        # Verify `.writer` holds a genuine kernel `flock` with the Node sidecar PID inside!
        assert (unit.root / '.writer').read_text().strip() == str(unit.child.pid)
        with pytest.raises(BlockingIOError):
            exclusive(unit.root / '.writer')

        levels = checked(unit.client.get('/api/bot-unit/sqlite', headers=unit.headers))
        assert levels == {
            'application': 'wal/full',
            'checkpointer': 'wal/full',
            'store': 'wal/full',
            'sync-0': 'wal/full',
        }
        health = checked(unit.client.get('/api/bot-unit/health', headers=unit.headers))
        assert health['runtime'] == 'pi-durable-1.12.0'
        assert health['durability_mode'] == 'wal/full'
        assert unit.client.get('/api/bot-unit/sqlite').status_code == 403
        assert unit.client.get('/api/bot-unit/health').status_code == 403
    finally:
        if 'heron' in service.pumps:
            service.pumps['heron'].release.set()
        service.close()

    # Negative control: force PRAGMA synchronous = NORMAL -> Host MUST block before dispatch!
    class UnsetPiDurableRuntime(PiDurableRuntime):
        def _brokered(self, env: dict[str, str]):
            super()._brokered(env)
            env['BOT_PI_SQLITE_SYNCHRONOUS'] = 'NORMAL'
            return ()

    neg = host_mod.Host(tmp_path / 'unset', idle=0.25)
    neg.backend = UnsetPiDurableRuntime
    try:
        neg.execute('register', 'crane', 'chat')
        neg_worker = neg.pumps['crane']
        neg.execute('send', 'chat', '1', 'remember cedar')
        until(lambda: bool(neg_worker.error), timeout=60)
        assert 'SQLite writers must report wal/full' in (neg_worker.error or '')
        assert 'wal/normal' in (neg_worker.error or '')
        assert neg.store.catalog()[0]['imported'] == 0
    finally:
        neg.close()


def test_pi_durable_turns_items_files_pause_wake_and_external_isolation(tmp_path: Path) -> None:
    service = host_mod.Host(tmp_path / 'state', backend='pi_durable', idle=0.35)
    try:
        service.execute(
            'register',
            'heron',
            'chat',
            'Heron',
            'Private notebook for Kevin.',
            {
                'avatar': 'bot',
                'model': 'fixture',
                'tools': ['memory_add', 'memory_search', 'write_file', 'read_file'],
                'skills': ['summarize'],
            },
        )
        service.execute('send', 'chat', 'ev-1', 'remember walnut')
        until(lambda: bool(service.store.receipt('heron', 1)['reply']), timeout=60)
        first_reply = service.store.receipt('heron', 1)['reply']
        assert '"status":"added"' in first_reply or '"status": "added"' in first_reply
        assert 'write_file: OK' in first_reply

        # Desk file inspection works while running or stopped without waking the unit.
        listed = service.desk_file_request(None, ['files', 'heron', 'chat'])()
        assert [f['path'] for f in listed['files']] == ['workspace/note.txt']

        # Items CRUD through Host worker queue (`item_request` + `answer_items`).
        w, req_create = service.item_request(['item', 'heron', 'create', 'k-create-1', 'Audit pi-durable'])
        created_item = service.answer_items(w, req_create)
        assert created_item['state'] == 'planned' and created_item['revision'] == 1

        w, req_replay = service.item_request(['item', 'heron', 'create', 'k-create-1', 'Audit pi-durable'])
        assert service.answer_items(w, req_replay) == created_item

        w, req_bad = service.item_request(['item', 'heron', 'move', 'k-bad', created_item['id'], 1, 'done'])
        refused = service.answer_items(w, req_bad)
        assert refused['status'] == 409 and 'cannot go from planned to done' in refused['error']

        w, req_prog = service.item_request(['item', 'heron', 'move', 'k-prog', created_item['id'], 1, 'in_progress'])
        moved = service.answer_items(w, req_prog)
        assert moved['state'] == 'in_progress' and moved['revision'] == 2

        w, req_list = service.item_request(['items', 'heron'])
        items_list = service.answer_items(w, req_list)
        assert len(items_list) == 1 and items_list[0]['id'] == created_item['id']

        # Wait for idle S3 drain + pause to 0 MiB RSS (`phase == 'stopped'`).
        worker = service.pumps['heron']
        until(lambda: worker.phase == 'stopped', timeout=30)
        assert worker.drained == 'drained'
        assert worker.runtime.unquiesced() is None
        assert worker.runtime.boots == 1

        # External conversation (`ext-*`): wakes unit on Boot 2, answers plain text, blocks tool calls!
        service.execute('external', 'heron', 'visitor-room')
        service.execute('send', 'visitor-room', 'ext-1', 'hello heron')
        until(lambda: bool(service.store.receipt('heron', 2)['reply']), timeout=60)
        assert service.store.receipt('heron', 2)['reply'] == 'Heron: hello heron'
        assert worker.runtime.boots == 2

        service.execute('send', 'visitor-room', 'ext-2', 'remember injected-by-stranger')
        until(lambda: bool(service.store.receipt('heron', 3)['reply']), timeout=60)
        assert service.store.receipt('heron', 3)['reply'] == 'Sorry, I could not answer this message.'

        # Owner `recall` confirms Boot 1's `NotebookDoc` + `workspace/note.txt` persisted and `ext-*` leaked nothing!
        service.execute('send', 'chat', 'ev-4', 'recall')
        until(lambda: bool(service.store.receipt('heron', 4)['reply']), timeout=60)
        assert (
            service.store.receipt('heron', 4)['reply']
            == 'Heron: memory_search: Notebook preference: walnut | read_file: File entry: walnut'
        )
    finally:
        service.close()


def test_pi_durable_sentinel_external_write_and_model_proxy_pi_ai(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    grant_server = LocalExternalGrantServer()
    fake_llm = FakeProvider()
    grant_token = 'SECRET-GRANT-TOKEN-999'
    llm_secret = 'SECRET-LLM-PROVIDER-KEY-888'
    token_file = tmp_path / 'tracker.token'
    token_file.write_text(grant_token, encoding='utf-8')

    proxy = ModelProxy(fake_llm.url, 'pi-gpt-host', llm_secret)
    monkeypatch.setattr(model_proxy, 'shared', lambda: proxy)

    service = host_mod.Host(tmp_path / 'host', backend='pi_durable', idle=30)
    try:
        # 1. Sentinel external_write via OfflinePiModel (`model: 'fixture'`)
        service.execute(
            'register',
            'heron',
            'chat-heron',
            'Heron',
            '',
            {'avatar': 'bot', 'model': 'fixture', 'tools': ['external_write'], 'skills': []},
        )
        service.execute('grant', 'heron', 'tracker', grant_server.url, str(token_file))
        service.execute('send', 'chat-heron', 'w-1', 'post tracker/issue-42 deployed pi-durable')
        until(lambda: bool(service.store.receipt('heron', 1)['reply']), timeout=60)
        reply_heron = service.store.receipt('heron', 1)['reply']
        assert '"status":"accepted"' in reply_heron or '"status": "accepted"' in reply_heron
        assert 'ticket-1' in reply_heron
        assert len(grant_server.received) == 1
        assert grant_server.received[0]['auth'] == f'Bearer {grant_token}'
        assert grant_server.received[0]['idempotency_key']

        # 2. Real `@earendil-works/pi-ai` (`openAICompletionsApi`) -> `ModelProxy` -> `FakeProvider` + tool call!
        service.execute(
            'register',
            'crane',
            'chat-crane',
            'Crane',
            '',
            {'avatar': 'bot', 'model': 'host', 'tools': ['write_file'], 'skills': []},
        )
        service.execute('send', 'chat-crane', 'm-1', 'note sycamore')
        until(lambda: bool(service.store.receipt('crane', 1)['reply']), timeout=60)
        assert service.store.receipt('crane', 1)['reply'] == "provider reply ['OK']"

        crane_root = service.pumps['crane'].runtime.root
        note_path = crane_root / 'home/users/owner/threads/bot-crane/user-data/workspace/note.txt'
        assert note_path.read_text(encoding='utf-8') == 'sycamore'

        # Verify zero raw provider secrets or grant tokens leaked to unit disk or logs.
        for path in [crane_root.with_suffix('.log'), *crane_root.rglob('*')]:
            if path.is_file() and not path.is_symlink():
                raw = path.read_bytes()
                assert grant_token.encode() not in raw
                assert llm_secret.encode() not in raw
    finally:
        service.close()
        proxy.close()
        fake_llm.close()
        grant_server.close()


@pytest.mark.skipif(
    not vefaas_cells.HAS_VEFAAS_S5_CONTRACT,
    reason='needs DeerFlow PR #10139 (veFaaS S5 contract)',
)
def test_pi_durable_vefaas_s5_shell_ov_outbox_drain_and_verifiable_delete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    aio_http = LocalHttpSandboxDataPlane()
    ov_secret = 'ov-user-api-secret-5566'
    ov_server = MockOpenVikingServer({ov_secret: ('acme', 'alice')})
    mem_proxy = MemoryProxy(
        ov_server.url,
        tmp_path / 'host-state/ov_memory.db',
        ov_api_key=ov_secret,
        default_owner_user_id='alice',
        default_tenant_id='acme',
    )
    monkeypatch.setattr(ov_memory_proxy, 'shared', lambda _root=None: mem_proxy)

    s5_broker, fake_vefaas, created_aio = make_offline_broker(
        monkeypatch,
        tmp_path / 's5-state',
        vefaas_overrides={'sandbox_base_url': aio_http.url, 'allow_insecure_http': True},
    )
    vefaas_cells.use_shared(s5_broker)

    service = host_mod.Host(tmp_path / 'host-state', backend='pi_durable_vefaas', idle=60)
    try:
        assert 'bash' in service.available_tools()
        for bot_name, route in (('heron', 'chat-heron'), ('crane', 'chat-crane')):
            service.execute(
                'register',
                bot_name,
                route,
                bot_name.title(),
                '',
                {
                    'avatar': 'bot',
                    'model': 'fixture',
                    'tools': ['bash', 'memory_add', 'memory_search', 'write_file', 'read_file'],
                    'skills': [],
                },
            )

        # 1. `heron` executes `shell echo hello-s5` via `vefaas_cells` S5 Broker + HTTP `/v1/shell/exec`!
        service.execute('send', 'chat-heron', 's-1', 'shell echo hello-s5')
        until(lambda: bool(service.store.receipt('heron', 1)['reply']), timeout=60)
        shell_reply = service.store.receipt('heron', 1)['reply']
        assert 's5-exec[vefaas-sb-1]: echo hello-s5' in shell_reply
        assert aio_http.commands == [('vefaas-sb-1', 'echo hello-s5')]
        assert fake_vefaas.sandboxes == {}  # Released cleanly after turn tool completion!

        heron_unit = service.pumps['heron'].runtime
        until(
            lambda: checked(heron_unit.client.get('/api/bot-unit/health', headers=heron_unit.headers))['ov_flushed']
            == 1,
            timeout=15,
        )

        # 2. Simulate `:1933` outage -> Tier A (`outbox_committed`) advances to 2 while Tier B (`ov_flushed`) stays 1!
        ov_server.available = False
        service.execute('send', 'chat-heron', 's-2', 'remember pine')
        until(lambda: bool(service.store.receipt('heron', 2)['reply']), timeout=60)
        health_outage = checked(heron_unit.client.get('/api/bot-unit/health', headers=heron_unit.headers))
        assert health_outage['outbox_committed'] == 2
        assert health_outage['ov_flushed'] == 1

        # External turn (`ext-*`) during or after outage writes 0 rows to `memory_outbox`!
        service.execute('external', 'heron', 'ext-lobby')
        service.execute('send', 'ext-lobby', 'e-1', 'hi from lobby')
        until(lambda: bool(service.store.receipt('heron', 3)['reply']), timeout=60)
        assert (
            checked(heron_unit.client.get('/api/bot-unit/health', headers=heron_unit.headers))['outbox_committed']
            == 2
        )

        # Restore `:1933` and run S3 `drain()` -> converges `ov_flushed == 2 == outbox_committed`!
        ov_server.available = True
        assert heron_unit.drain(timeout=15) == 'drained'
        health_drained = checked(heron_unit.client.get('/api/bot-unit/health', headers=heron_unit.headers))
        assert health_drained['outbox_committed'] == 2
        assert health_drained['ov_flushed'] == 2
        assert health_drained['outbox_pending'] == 0
        assert health_drained['outbox_failed'] == 0

        # Neighbour `crane` runs a turn so it has its own live state & OV session.
        service.execute('send', 'chat-crane', 'c-1', 'remember maple')
        until(lambda: bool(service.store.receipt('crane', 1)['reply']), timeout=60)
        crane_unit = service.pumps['crane'].runtime
        until(
            lambda: checked(crane_unit.client.get('/api/bot-unit/health', headers=crane_unit.headers))['ov_flushed']
            == 1,
            timeout=15,
        )

        # 3. Verifiable Bot deletion on `heron`: tears down S5 & OV `:1933` with `tomb_*` receipt and leaves `crane` intact!
        heron_root = heron_unit.root
        service.execute('delete', 'heron')
        until(lambda: not any(r['bot'] == 'heron' for r in service.store.catalog()), timeout=30)
        service.tick()
        assert not heron_root.exists()
        assert heron_unit.residue() == []
        assert heron_unit.last_erasure_receipt is not None
        assert heron_unit.last_erasure_receipt['receipt_id'].startswith('tomb_')
        assert heron_unit.last_erasure_receipt['remote_sessions_deleted'] == 1
        assert ov_server.total_messages() == 2  # Only `crane`'s 2 messages (user + assistant) remain on :1933!
        assert len(created_aio) >= 1
    finally:
        service.close()
        s5_broker.close()
        mem_proxy.close()
        ov_server.close()
        aio_http.close()


@pytest.mark.parametrize('boundary', ['K0', 'K1', 'K2', 'K3'])
def test_pi_durable_unmodified_crash_drill_k0_to_k3(tmp_path: Path, boundary: str) -> None:
    crash_drill.exercise(tmp_path, 'pi_durable', boundary, False)


def test_pi_durable_sigkill_after_ov_proxy_commit_before_local_flushed_mark_deduplicates(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ov_secret = 'ov-sigkill-secret-3344'
    ov_server = MockOpenVikingServer({ov_secret: ('acme', 'alice')})
    mem_proxy = MemoryProxy(
        ov_server.url,
        tmp_path / 'ov_memory.db',
        ov_api_key=ov_secret,
        default_owner_user_id='alice',
        default_tenant_id='acme',
    )
    monkeypatch.setattr(ov_memory_proxy, 'shared', lambda _root=None: mem_proxy)

    unit_root = tmp_path / 'units/heron'
    unit_root.mkdir(parents=True, exist_ok=True)
    (unit_root / 'ov-crash-gate').write_text('after_http_before_mark', encoding='utf-8')

    unit = runtime_mod.PiDurableRuntime(unit_root)
    unit.memory_proxy = mem_proxy
    unit.provision()
    unit.attach_volume()
    try:
        unit.resume()
        admitted = checked(
            unit.client.post(
                '/api/bot-unit/admit',
                headers=unit.headers,
                json={'bot': 'heron', 'thread': 'bot-heron', 'seq': 1, 'attempt': 1, 'text': 'hello outbox'},
            )
        )
        run_id = admitted['run_id']
        until(lambda: (unit_root / 'ov-waiting').exists(), timeout=30)
        # Proxy ALREADY committed the batch to `:1933`, while sidecar paused BEFORE marking `memory_outbox` `flushed`!
        assert ov_server.append_calls == 1
        assert ov_server.total_messages() == 2

        # Deliver real `SIGKILL` to the Node 24 sidecar process!
        os.kill(unit.child.pid, signal.SIGKILL)
        assert unit.child.wait(timeout=10) == -signal.SIGKILL
        unit.pause()
        (unit_root / 'ov-waiting').unlink(missing_ok=True)
        (unit_root / 'ov-crash-gate').unlink(missing_ok=True)

        # Boot 2: `OutboxFlusher` replays the `inflight` row -> Proxy returns `duplicate_ignored` without hitting `:1933` twice!
        unit.provision()
        unit.attach_volume()
        unit.resume()
        run_after = checked(unit.client.get(f'/api/threads/bot-heron/runs/{run_id}', headers=unit.headers))
        assert run_after['status'] == 'success'

        assert unit.drain(timeout=15) == 'drained'
        health = checked(unit.client.get('/api/bot-unit/health', headers=unit.headers))
        assert health['outbox_committed'] == 1
        assert health['ov_flushed'] == 1
        assert health['outbox_pending'] == 0
        assert ov_server.append_calls == 1
        assert ov_server.total_messages() == 2
    finally:
        unit.pause()
        mem_proxy.close()
        ov_server.close()
