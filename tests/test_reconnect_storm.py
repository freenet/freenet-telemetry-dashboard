"""Many browsers that connect at once must not keep the server busy.

On 2027-01-01 a proxy reload dropped 40 browsers together. Each one that came
back blocked the event loop for about a second while its own copy of the network
state was built, handshakes timed out, and the browsers tried again for an hour.
"""
import asyncio
import os
import shutil
import subprocess
import time

import orjson
import pytest
import websockets

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture
def live(srv, monkeypatch):
    """The server with a counted state build and a history cache to send."""
    builds = []

    def get_network_state():
        builds.append(time.monotonic())
        return {"type": "state", "build": len(builds)}

    monkeypatch.setattr(srv, "get_network_state", get_network_state)
    monkeypatch.setattr(srv, "clients", set())
    monkeypatch.setattr(srv, "_state_build", None, raising=False)
    monkeypatch.setattr(srv, "_next_state_build", 0.0, raising=False)
    monkeypatch.setattr(srv, "_state_waiters", [], raising=False)
    monkeypatch.setattr(srv, "_history_ready", asyncio.Event(), raising=False)
    monkeypatch.setattr(srv, "_history_cache", None)
    srv.builds = builds
    return srv


def set_history(srv, history='{"type":"history"}'):
    srv._history_cache = history
    srv._history_ready.set()


def shared_state(srv):
    return srv.shared_network_state(srv.ClientHandler(None))


def serve(srv):
    return websockets.serve(srv.handle_client, "127.0.0.1", 0,
                            process_request=srv.process_request)


def connect(server):
    port = server.sockets[0].getsockname()[1]
    return websockets.connect(f"ws://127.0.0.1:{port}/", max_size=None)


async def receive(ws):
    return orjson.loads(await asyncio.wait_for(ws.recv(), 10))


def test_clients_connecting_together_share_one_build(live):
    async def browser(server):
        async with connect(server) as ws:
            return await receive(ws), await receive(ws)

    async def run():
        set_history(live)
        # A build is due only in a moment, so all of them are waiting by then.
        live._next_state_build = time.monotonic() + 1
        async with serve(live) as server:
            return await asyncio.gather(*[browser(server) for _ in range(40)])

    got = asyncio.run(run())
    assert len(live.builds) == 1
    assert {history["type"] for _, history in got} == {"history"}
    for state, _ in got:
        assert state["type"] == "state" and state["build"] == 1
        assert state["your_ip_hash"] == live.ip_hash("127.0.0.1")
        assert state["you_are_peer"] is False and state["your_name"] is None
    assert len({state["priority_token"] for state, _ in got}) == 40


def test_builds_leave_the_event_loop_most_of_the_time(live, monkeypatch):
    def slow_build():
        live.builds.append(time.monotonic())
        time.sleep(0.1)
        return {"type": "state"}

    monkeypatch.setattr(live, "get_network_state", slow_build)

    async def run():
        for _ in range(3):
            await shared_state(live)

    asyncio.run(run())
    gaps = [b - a for a, b in zip(live.builds, live.builds[1:])]
    assert len(gaps) == 2 and min(gaps) >= 0.1 * (1 + live.STATE_BUILD_GAP_FACTOR)


def test_the_gap_between_builds_is_limited(live, monkeypatch):
    monkeypatch.setattr(live, "STATE_BUILD_MAX_GAP_S", 0.05)
    monkeypatch.setattr(live, "get_network_state", lambda: time.sleep(0.1) or {"a": 1})
    asyncio.run(shared_state(live))
    assert live._next_state_build - time.monotonic() <= 0.05


def test_a_failed_build_does_not_stop_the_next(live, monkeypatch):
    good = live.get_network_state

    async def run():
        monkeypatch.setattr(live, "get_network_state", lambda: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            await shared_state(live)
        monkeypatch.setattr(live, "get_network_state", good)
        return await shared_state(live)

    assert orjson.loads(asyncio.run(run()))["type"] == "state"


def test_a_client_that_leaves_does_not_cancel_the_build(live):
    async def run():
        live._next_state_build = time.monotonic() + 0.2
        leaving = asyncio.create_task(shared_state(live))
        staying = asyncio.create_task(shared_state(live))
        await asyncio.sleep(0.05)
        leaving.cancel()
        return await staying

    assert orjson.loads(asyncio.run(run()))["type"] == "state"
    assert len(live.builds) == 1


def test_updates_arrive_once_and_after_the_state_and_history(live, monkeypatch):
    """The state contains what came before it, and the browser clears its events
    when the history arrives."""
    def build():
        live.builds.append(1)
        # The first update after the build, before the state can have been sent.
        for client in live.clients:
            client.enqueue('{"type":"after"}')
        return {"type": "state"}

    monkeypatch.setattr(live, "get_network_state", build)

    async def run():
        set_history(live)
        live._next_state_build = time.monotonic() + 0.5
        async with serve(live) as server, connect(server) as ws:
            while not live.clients:
                await asyncio.sleep(0.01)
            await live.broadcast({"type": "before"})
            assert not live.builds
            return [(await receive(ws))["type"] for _ in range(3)]

    assert asyncio.run(run()) == ["state", "history", "after"]


def test_a_build_keeps_the_updates_of_clients_with_an_older_state(live):
    async def run():
        older, newer = live.ClientHandler(object()), live.ClientHandler(object())
        live.clients.update({older, newer})
        await live.shared_network_state(older)
        await live.broadcast({"type": "resource"})
        await live.shared_network_state(newer)
        return older.queue.qsize(), newer.queue.qsize()

    assert asyncio.run(run()) == (1, 0)


def test_clients_wait_for_the_first_history_instead_of_building_it(live, monkeypatch):
    calls = []
    monkeypatch.setattr(live, "_build_history_in_thread",
                        lambda *a: calls.append(a) or '{"type":"history"}')

    async def browser(server):
        async with connect(server) as ws:
            return [(await receive(ws))["type"] for _ in range(2)]

    async def run():
        async with serve(live) as server:
            browsers = asyncio.gather(*[browser(server) for _ in range(10)])
            while len(live.clients) < 10:
                await asyncio.sleep(0.01)
            await asyncio.sleep(0.2)
            assert not calls
            await live.refresh_history_cache()
            return await browsers

    assert asyncio.run(run()) == [["state", "history"]] * 10
    assert len(calls) == 1


def test_a_client_that_leaves_before_the_first_history_frees_its_slot(live):
    async def run():
        async with serve(live) as server:
            async with connect(server) as ws:
                assert (await receive(ws))["type"] == "state"
                await live.broadcast({"type": "resource"})
                assert (await receive(ws))["type"] == "resource"
                assert live.clients
            try:
                async with asyncio.timeout(5):
                    while live.clients:
                        await asyncio.sleep(0.01)
            finally:
                live._history_ready.set()  # or a failure here would hang

    asyncio.run(run())


def test_other_tasks_run_while_a_long_message_is_sent(live):
    history = orjson.dumps({"type": "history", "text": "h\u00e9llo \U0001f600 " * 300_000}).decode()
    turns = []

    async def other_task():
        while True:
            turns.append(time.monotonic())
            await asyncio.sleep(0)

    async def run():
        sent = asyncio.Event()

        async def handler(ws):
            client = live.ClientHandler(ws)
            other = asyncio.create_task(other_task())
            await asyncio.sleep(0)
            before = len(turns)
            await client.send_direct(history)
            turns[:] = turns[before:]
            other.cancel()
            sent.set()

        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            async with connect(server) as ws:
                message = await ws.recv()
                await sent.wait()
                return message

    assert asyncio.run(run()) == history
    assert len(turns) >= len(history) // live.SEND_FRAGMENT_CHARS


def test_contracts_without_subscribers_do_not_share_state(srv):
    """get_subscription_trees() uses one default for all contracts without an entry."""
    srv.subscriptions.clear()
    srv.seeding_state.clear()
    srv.contract_states.clear()
    srv.contract_states.update({"k1": {"p1": {}}, "k2": {"p2": {}}})
    try:
        trees = srv.get_subscription_trees({"p1"})
        assert set(trees) == {"k1"}
        trees = srv.get_subscription_trees()
        trees["k1"]["subscribers"].append("x")
        trees["k1"]["tree"]["x"] = []
        assert trees["k2"]["subscribers"] == [] and trees["k2"]["tree"] == {}
        assert srv.get_subscription_trees()["k2"]["tree"] == {}
    finally:
        srv.contract_states.clear()


RECONNECT_SCRIPT = """
import assert from 'node:assert';
const el = { style: {}, classList: { add() {}, remove() {}, toggle() {} } };
globalThis.document = { getElementById: () => el, querySelector: () => el };
globalThis.window = { location: { protocol: 'http:', host: 'x' }, addEventListener() {} };
globalThis.localStorage = { getItem: () => null, setItem() {} };
globalThis.WebSocket = class {};
const { state } = await import('./js/state.js');
const { connect } = await import('./js/websocket.js');
const waits = [];
globalThis.setTimeout = (f, ms) => { waits.push(ms); return 1; };
globalThis.clearTimeout = () => {};
console.log = console.error = () => {};
connect({});
const close = (random, code) => {
    Math.random = () => random;
    state.ws.onclose({ code });
    return waits.at(-1);
};
assert.equal(close(0, 1006), 1500);
assert.equal(close(0.5, 1006), 6000, 'longer after each failure');
state.ws.onopen();
assert.equal(close(0.5, 1006), 12000, 'opening alone is no success');
for (let i = 0; i < 2000; i++) close(0.5, 1006);
assert.equal(close(0.5, 1006), 30000, 'limited');
try { state.ws.onmessage({ data: JSON.stringify({ type: 'state' }) }); } catch {}
assert.equal(close(0.5, 1013), 10000, 'a full server is given longer');
"""


@pytest.mark.skipif(shutil.which("node") is None, reason="node is required to run js/websocket.js")
def test_browsers_spread_out_their_reconnects():
    proc = subprocess.run(["node", "--input-type=module", "-e", RECONNECT_SCRIPT],
                          cwd=REPO, capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, proc.stderr
