"""The congestion panel takes both names a completed transfer arrives under.

freenet-core #6647 reports QUIC transfers of 256 KiB or more as
`transfer_completed_large` so the collector keeps them whole; before it they
were `transfer_completed` and reached this panel from the sampled peers.
"""
import orjson
import pytest


def transfer_record(event_type, peer_addr, **body_fields):
    body = {
        "type": event_type,
        "peer_addr": peer_addr,
        "direction": "Send",
        "bytes_transferred": 5_054_032,
        "elapsed_ms": 75_000,
        "avg_throughput_bps": 539_096,
        "final_cwnd_bytes": 12_000,
        "final_srtt_ms": 400,
    }
    body.update(body_fields)
    return {
        "timeUnixNano": "1000",
        "attributes": [
            {"key": "event_type", "value": {"stringValue": event_type}},
            {"key": "peer_id", "value": {"stringValue": "peerA"}},
        ],
        "body": {"stringValue": orjson.dumps(body).decode()},
    }


@pytest.fixture
def no_transfers(srv):
    srv.transfer_events.clear()
    yield srv
    srv.transfer_events.clear()


@pytest.mark.parametrize("event_type", ["transfer_completed", "transfer_completed_large"])
def test_both_names_reach_the_congestion_panel(no_transfers, event_type):
    srv = no_transfers
    srv.process_record(transfer_record(event_type, "8.8.8.8:31337"), store_history=False)
    (event,) = srv.transfer_events
    assert event["event_type"] == "transfer_completed"
    assert event["bytes"] == 5_054_032
    assert event["elapsed_ms"] == 75_000
    assert event["cwnd"] == 12_000


def test_a_private_peer_stays_out_of_the_panel(no_transfers):
    srv = no_transfers
    srv.process_record(
        transfer_record("transfer_completed_large", "192.168.1.5:31337"),
        store_history=False,
    )
    assert srv.transfer_events == []
