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


def test_a_large_transfer_is_counted_once_from_its_sender(no_transfers):
    """#6647 reports a large transfer at both ends; the panel takes the Send."""
    srv = no_transfers
    srv.process_record(
        transfer_record("transfer_completed_large", "8.8.8.8:31337", direction="Send"),
        store_history=False,
    )
    srv.process_record(
        transfer_record(
            "transfer_completed_large",
            "8.8.4.4:31337",
            direction="Receive",
            final_cwnd_bytes=None,
        ),
        store_history=False,
    )
    (event,) = srv.transfer_events
    assert event["direction"] == "Send"
    assert event["peer_id"] == srv.anonymize_ip("8.8.8.8")


def test_null_fields_read_as_zero(no_transfers):
    """A key present with null (as #6647 sends the other direction's figures)
    reads as 0, not None."""
    srv = no_transfers
    nulls = dict.fromkeys(
        [
            "bytes_transferred",
            "elapsed_ms",
            "avg_throughput_bps",
            "final_cwnd_bytes",
            "final_srtt_ms",
            "slowdowns_triggered",
            "total_timeouts",
            "direction",
        ]
    )
    srv.process_record(
        transfer_record("transfer_completed", "8.8.8.8:31337", **nulls),
        store_history=False,
    )
    (event,) = srv.transfer_events
    for key in ["bytes", "elapsed_ms", "throughput_bps", "cwnd", "rtt_ms", "slowdowns", "timeouts"]:
        assert event[key] == 0, key
    assert event["direction"] == "Send"
