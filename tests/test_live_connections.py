"""An open browser's map follows connections made, broken and expired.

The page drew the connections it was sent on loading and changed them only when
a whole peer went away, so every line was soon wrong until a reload.
"""
import asyncio
import os
import shutil
import subprocess
import time
from types import SimpleNamespace

import orjson
import pytest

from test_public_ip_filter import peer_record

NODE = shutil.which("node")
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

SCRIPT = """
import assert from 'node:assert';
const el = { style: {}, classList: { add() {}, remove() {}, toggle() {} } };
globalThis.document = { getElementById: () => el, querySelector: () => el };
globalThis.window = { location: { protocol: 'http:', host: 'x' }, addEventListener() {} };
globalThis.localStorage = { getItem: () => null };
globalThis.WebSocket = class {};
// Imported only now: some modules use `window` as they load.
const { state } = await import('./js/state.js');
const { connect } = await import('./js/websocket.js');
let draws = 0, errors = 0;
console.error = (...a) => { errors++; process.stderr.write(a.join(' ') + '\\n'); };
connect({ updateView: () => draws++ });
const send = msg => { draws = 0; state.ws.onmessage({ data: JSON.stringify(msg) }); };
const shown = () => state.initialStateConnections.map(c => [...c].sort().join('')).sort().join(' ');
const event = fields => ({ type: 'event', timestamp: 1, event_type: 'connect_connected', ...fields });

state.initialStatePeers = ['a', 'b', 'c', 'd'].map(id => ({ id }));
state.initialStateConnections = [['a', 'b'], ['b', 'c']];

send({ type: 'event_batch', events: [event({ disconnection: ['b', 'a'] })] });
assert.equal(shown(), 'bc');
assert.equal(draws, 1);
send({ type: 'event_batch', events: [event({ connection: ['a', 'b'] }), event({})] });
assert.equal(shown(), 'ab bc', 'peers that reconnect get their line back');
send(event({ connection: ['c', 'b'] }));
assert.equal(shown(), 'ab bc', 'a known connection is not doubled');
send(event({ connection: ['a', 'stranger'] }));
assert.equal(shown(), 'ab bc', 'a peer that is not on the map gets no line');
send(event({ disconnection: ['b', 'c'] }));
assert.equal(shown(), 'ab');

send(event({ connection: ['c', 'd'] }));
send({ type: 'peers_removed', peers: [], peer_ids: [], connections: [['b', 'a']] });
assert.equal(shown(), 'cd', 'expired between peers that remain');
assert.equal(draws, 1);
assert.equal(state.initialStatePeers.length, 4);
send(event({ connection: ['a', 'b'] }));
send(event({ connection: ['b', 'c'] }));
send({ type: 'peers_removed', peers: ['d'], peer_ids: [], connections: [['c', 'd'], ['a', 'b']] });
assert.equal(shown(), 'bc', 'a peer left and another connection expired');
assert.equal(draws, 1);

// A peer that was never on the map is named only by its raw ID.
state.contractData = { k: { subscribers: ['a'], peer_states: [{ peer_id: 'Gone' }, { peer_id: 'Here' }] } };
state.contractStates = { k: { Gone: {}, Here: {} } };
send({ type: 'peers_removed', peers: [], peer_ids: ['Gone'], connections: [] });
assert.deepEqual(state.contractData.k.peer_states, [{ peer_id: 'Here' }]);
assert.deepEqual(state.contractStates, { k: { Here: {} } });
assert.equal(shown(), 'bc');
assert.equal(draws, 1);
assert.equal(errors, 0);
"""


# Skipped only off CI, where a missing node must fail instead.
@pytest.mark.skipif(NODE is None and not os.environ.get("CI"),
                    reason="node is required to run js/websocket.js")
def test_the_browser_applies_connection_changes():
    proc = subprocess.run([NODE or "node", "--input-type=module", "-e", SCRIPT], cwd=REPO,
                          capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, proc.stderr


def removal_message(srv, tmp_path, monkeypatch):
    """What one round of periodic_cleanup() sends to an open browser."""
    sent = []
    client = SimpleNamespace(enqueue=sent.append, dropped_count=0,
                             queue=SimpleNamespace(qsize=lambda: 0))
    monkeypatch.setattr(srv, "clients", [client])
    monkeypatch.setattr(srv, "TELEMETRY_LOG", tmp_path / "none.jsonl")
    monkeypatch.setattr(srv, "CLEANUP_INTERVAL_SECONDS", 0.01)

    async def run_until_sent():
        task = asyncio.create_task(srv.periodic_cleanup())
        while not sent and not task.done():
            await asyncio.sleep(0.01)
        task.cancel()

    asyncio.run(asyncio.wait_for(run_until_sent(), 5))
    msg = orjson.loads(sent[0])
    assert msg["type"] == "peers_removed"
    return msg


def test_silent_peers_off_the_map_are_sent_to_open_browsers(srv, tmp_path, monkeypatch):
    srv.attrs_peer_id_to_ip["Gone"] = "8.8.8.8"
    msg = removal_message(srv, tmp_path, monkeypatch)
    assert (msg["peers"], msg["peer_ids"], msg["connections"]) == ([], ["Gone"], [])


def test_peers_sharing_an_address_get_no_connection(srv):
    """Both ends would be the same dot, and its expiry was never announced."""
    now = time.time_ns()
    a, b = "A@8.8.8.8:31337 (@ 0.1)", "B@8.8.8.8:31338 (@ 0.2)"
    msg = srv.process_record(
        peer_record(now, "connect_connected", a, this_peer=a, connected_peer=b), store_history=False)
    assert msg and "connection" not in msg
    assert srv.connections == {}
    assert srv.peers["8.8.8.8"]["connections"] == set()


def test_expired_connections_are_sent_to_open_browsers(srv, tmp_path, monkeypatch):
    now = time.time_ns()
    old, fresh = frozenset({"8.8.8.8", "9.9.9.9"}), frozenset({"8.8.8.8", "1.1.1.1"})
    srv.connections.update({old: now - srv.CONNECTION_TTL_NS - 10**9, fresh: now})
    for ip, others in (("8.8.8.8", {"9.9.9.9", "1.1.1.1"}), ("9.9.9.9", {"8.8.8.8"})):
        srv.peers[ip] = {"id": srv.anonymize_ip(ip), "last_seen": now, "connections": others}

    msg = removal_message(srv, tmp_path, monkeypatch)
    assert (msg["peers"], msg["peer_ids"]) == ([], [])
    (pair,) = msg["connections"]
    assert set(pair) == {srv.anonymize_ip("8.8.8.8"), srv.anonymize_ip("9.9.9.9")}
    assert set(srv.connections) == {fresh}
    assert srv.peers["8.8.8.8"]["connections"] == {"1.1.1.1"}
    assert srv.peers["9.9.9.9"]["connections"] == set()
