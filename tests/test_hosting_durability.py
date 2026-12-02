"""Tests for fleet-wide idle-TTL eviction ingestion and multi-week contract
durability tracking (previously-found contracts now returning not_found).
"""
import json
import time

import orjson
import pytest

import telemetry_db
from conftest import make_record


def _make_router_snapshot(ts, peer_attr, **body_fields):
    body = {"type": "router_snapshot", **body_fields}
    attrs = [{"key": "event_type", "value": {"stringValue": "router_snapshot"}}]
    if isinstance(peer_attr, str):
        attrs.append({"key": "peer_id", "value": {"stringValue": peer_attr}})
    elif peer_attr is not None:
        attrs.append({"key": "peer_id", "value": {"intValue": peer_attr}})
    return {
        "timeUnixNano": str(ts),
        "attributes": attrs,
        "body": {"stringValue": json.dumps(body)},
    }


def _invalidate_durability_cache(srv):
    srv._durability_cache["value"] = None
    srv._durability_cache["ts"] = 0.0


def test_router_snapshot_tracks_idle_ttl_deltas_restarts_and_filters_private_ips(srv):
    now = time.time_ns()
    pub_peer = "PeerPub1@8.8.8.8:31337 (@ 0.25)"
    priv_peer = "PeerPriv@127.0.0.1:31337 (@ 0.50)"

    # Private / CI peer must be ignored completely.
    srv.process_record(_make_router_snapshot(
        now - 10_000_000_000, priv_peer,
        hosting_idle_ttl_evictions_total=999,
        hosting_budget_evictions_total=500,
    ))
    ev0 = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev0["reporting_peers"] == 0
    assert ev0["idle_ttl_24h"] == 0
    assert ev0["idle_ttl_lifetime_sum"] == 0

    # First snapshot for public peer seeds baseline (lifetime tracked, no fake delta spike).
    srv.process_record(_make_router_snapshot(
        now - 60_000_000_000, pub_peer,
        hosting_idle_ttl_evictions_total=10,
        hosting_budget_evictions_total=4,
        hosting_cost_evictions_total=2,
        hosting_resident_overhead_evictions_total=1,
    ))
    ev1 = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev1["reporting_peers"] == 1
    assert ev1["idle_ttl_lifetime_sum"] == 10
    assert ev1["idle_ttl_24h"] == 0

    # Normal monotonic increment (+5 idle, +3 budget, +1 cost, +2 resident).
    srv.process_record(_make_router_snapshot(
        now - 30_000_000_000, pub_peer,
        hosting_idle_ttl_evictions_total=15,
        hosting_budget_evictions_total=7,
        hosting_cost_evictions_total=3,
        hosting_resident_overhead_evictions_total=3,
    ))
    ev2 = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev2["idle_ttl_24h"] == 5
    assert ev2["budget_24h"] == 3
    assert ev2["cost_24h"] == 1
    assert ev2["resident_overhead_24h"] == 2
    assert ev2["idle_ttl_lifetime_sum"] == 15

    # Out-of-order older snapshot and equal-timestamp duplicate must not corrupt state.
    srv.process_record(_make_router_snapshot(
        now - 45_000_000_000, pub_peer,
        hosting_idle_ttl_evictions_total=12,
    ))
    srv.process_record(_make_router_snapshot(
        now - 30_000_000_000, pub_peer,
        hosting_idle_ttl_evictions_total=99,
    ))
    ev_ooo = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev_ooo["idle_ttl_24h"] == 5
    assert ev_ooo["idle_ttl_lifetime_sum"] == 15

    # Process restart: counter resets below previous value (3 < 15 -> delta = 3).
    srv.process_record(_make_router_snapshot(
        now - 5_000_000_000, pub_peer,
        hosting_idle_ttl_evictions_total=3,
        hosting_budget_evictions_total=1,
        hosting_cost_evictions_total=0,
        hosting_resident_overhead_evictions_total=0,
    ))
    ev3 = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev3["idle_ttl_24h"] == 8
    assert ev3["budget_24h"] == 4
    assert ev3["idle_ttl_lifetime_sum"] == 3


def test_router_snapshot_separates_peers_sharing_ip_and_natted_peers(srv):
    now = time.time_ns()
    # Two peers behind one public IP (e.g., NAT or multi-node host) must keep
    # independent baselines and never fabricate restart deltas.
    peer_a = "PeerAlpha@8.8.8.8:31337 (@ 0.10)"
    peer_b = "PeerBeta@8.8.8.8:31338 (@ 0.90)"
    srv.process_record(_make_router_snapshot(
        now - 60_000_000_000, peer_a, hosting_idle_ttl_evictions_total=100,
    ))
    srv.process_record(_make_router_snapshot(
        now - 50_000_000_000, peer_b, hosting_idle_ttl_evictions_total=5,
    ))
    srv.process_record(_make_router_snapshot(
        now - 40_000_000_000, peer_a, hosting_idle_ttl_evictions_total=102,
    ))
    srv.process_record(_make_router_snapshot(
        now - 30_000_000_000, peer_b, hosting_idle_ttl_evictions_total=6,
    ))
    ev = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev["reporting_peers"] == 2
    assert ev["idle_ttl_24h"] == 3  # +2 from A, +1 from B (no fake +5 restart spike)
    assert ev["idle_ttl_lifetime_sum"] == 108

    # NATted peer advertising RFC1918 bind address resolves public IP via attrs_peer_id_to_ip
    # OR neighbor-learned peer_id_to_ip.
    srv.attrs_peer_id_to_ip["NatPeer"] = "1.1.1.1"
    srv.process_record(_make_router_snapshot(
        now - 20_000_000_000, "NatPeer@192.168.1.5:31337 (@ 0.42)",
        hosting_idle_ttl_evictions_total=4,
    ))
    srv.process_record(_make_router_snapshot(
        now - 10_000_000_000, "NatPeer@192.168.1.5:31337 (@ 0.42)",
        hosting_idle_ttl_evictions_total=10,
    ))
    srv.peer_id_to_ip["NeighborLearnedNat"] = "9.9.9.9"
    srv.process_record(_make_router_snapshot(
        now - 20_000_000_000, "NeighborLearnedNat@0.0.0.0:31337 (@ 0.55)",
        hosting_idle_ttl_evictions_total=1,
    ))
    srv.process_record(_make_router_snapshot(
        now - 10_000_000_000, "NeighborLearnedNat@0.0.0.0:31337 (@ 0.55)",
        hosting_idle_ttl_evictions_total=3,
    ))
    ev2 = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev2["reporting_peers"] == 4
    assert ev2["idle_ttl_24h"] == 11
    assert ev2["idle_ttl_lifetime_sum"] == 121


def test_router_snapshot_resolves_bare_peer_id_via_attrs_map(srv):
    now = time.time_ns()
    srv.attrs_peer_id_to_ip["BarePeerId"] = "1.1.1.1"
    srv.process_record(_make_router_snapshot(
        now - 20_000_000_000, "BarePeerId",
        hosting_idle_ttl_evictions_total=2,
    ))
    srv.process_record(_make_router_snapshot(
        now - 10_000_000_000, "BarePeerId",
        hosting_idle_ttl_evictions_total=9,
    ))
    ev = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev["reporting_peers"] == 1
    assert ev["idle_ttl_24h"] == 7
    assert ev["idle_ttl_lifetime_sum"] == 9


def test_router_snapshot_guards_skew_overflow_and_malformed_inputs(srv):
    now = time.time_ns()
    peer = "PeerGuard@8.8.4.4:31337 (@ 0.25)"

    # Future-skewed snapshot must be dropped without poisoning peer_hosting_evictions.
    future_ts = now + srv.METRICS_MAX_FUTURE_SKEW_NS + 60_000_000_000
    srv.process_record(_make_router_snapshot(
        future_ts, peer, hosting_idle_ttl_evictions_total=500,
    ))
    assert srv._future_skew_drops == 1
    assert peer.split("@")[0] not in srv.peer_hosting_evictions

    # Zero or >24h old timestamps must be ignored and must NOT poison coverage_hours.
    srv.process_record(_make_router_snapshot(0, peer, hosting_idle_ttl_evictions_total=50))
    srv.process_record(_make_router_snapshot(
        now - 25 * 3600 * 1_000_000_000, peer,
        hosting_idle_ttl_evictions_total=50,
    ))
    ev_old = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev_old["reporting_peers"] == 0
    assert ev_old["coverage_hours"] == 0.0
    assert srv._hosting_evictions_since_ns is None

    # Oversized peer_key (> 128 chars) must be rejected.
    srv.process_record(_make_router_snapshot(
        now - 5_000_000_000, ("P" * 200) + "@8.8.4.4:31337 (@ 0.25)",
        hosting_idle_ttl_evictions_total=5,
    ))
    assert not srv.peer_hosting_evictions

    # Non-string peer_id attribute must not crash.
    srv.process_record(_make_router_snapshot(
        now - 5_000_000_000, 12345, hosting_idle_ttl_evictions_total=5,
    ))

    # Oversized >10^12 / u64-max counter values and booleans/negatives/strings
    # must ALL be rejected (non-vacuous: peer_hosting_evictions stays empty,
    # AND when idle_ttl is valid, malformed sibling counters remain None).
    srv.process_record(_make_router_snapshot(
        now - 10_000_000_000, peer,
        hosting_idle_ttl_evictions_total=(1 << 64) - 1,
        hosting_budget_evictions_total=True,
        hosting_cost_evictions_total=-5,
        hosting_resident_overhead_evictions_total="9",
    ))
    srv.process_record(_make_router_snapshot(
        now - 9_000_000_000, peer,
        hosting_idle_ttl_evictions_total=srv.MAX_TELEMETRY_COUNTER + 1,
    ))
    assert not srv.peer_hosting_evictions
    payload = srv.get_metrics_timeseries()
    assert payload["hosting_evictions"]["reporting_peers"] == 0
    assert orjson.dumps(payload)

    srv.process_record(_make_router_snapshot(
        now - 8_000_000_000, peer,
        hosting_idle_ttl_evictions_total=1,
        hosting_budget_evictions_total=True,
        hosting_cost_evictions_total=-5,
        hosting_resident_overhead_evictions_total="9",
    ))
    entry = srv.peer_hosting_evictions["PeerGuard"]
    assert entry["idle_ttl_total"] == 1
    assert entry["budget_total"] is None
    assert entry["cost_total"] is None
    assert entry["resident_overhead_total"] is None


def test_hosting_evictions_snapshot_restore_prune_and_capacity(srv, monkeypatch):
    now = time.time_ns()
    hour = 3600 * 1_000_000_000
    peer = "PeerPersist@8.8.8.8:31337 (@ 0.11)"

    srv.process_record(_make_router_snapshot(
        now - 3 * hour, peer, hosting_idle_ttl_evictions_total=10,
    ))
    srv.process_record(_make_router_snapshot(
        now - 1 * hour, peer, hosting_idle_ttl_evictions_total=14,
    ))
    ev_before = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev_before["idle_ttl_24h"] == 4
    assert ev_before["idle_ttl_lifetime_sum"] == 14
    assert ev_before["coverage_hours"] >= 2.9

    # Snapshot -> clear in-memory state (simulated restart) -> restore.
    snap = srv.hosting_evictions_snapshot(now)
    srv.peer_hosting_evictions.clear()
    srv.hosting_eviction_buckets.clear()
    srv._hosting_evictions_since_ns = None

    restored = srv.restore_hosting_evictions(snap, now)
    assert restored == 1
    ev_after = srv.get_metrics_timeseries()["hosting_evictions"]
    assert ev_after["reporting_peers"] == 1
    assert ev_after["idle_ttl_24h"] == 4
    assert ev_after["idle_ttl_lifetime_sum"] == 14
    assert ev_after["coverage_hours"] >= 2.9

    # Rolling 24h precision: an eviction 23.5 hours ago (across a 4h boundary)
    # must STILL be included in idle_ttl_24h and survive snapshot/restore, while
    # an eviction 25 hours ago is excluded.
    end_ts = (now // (4 * hour)) * (4 * hour) + 3 * hour
    srv.hosting_eviction_buckets.clear()
    srv.record_hosting_eviction_deltas(end_ts - int(23.5 * hour), idle_delta=7, now_ns=end_ts)
    srv.record_hosting_eviction_deltas(end_ts - 25 * hour, idle_delta=99, now_ns=end_ts)
    assert srv.get_hosting_evictions_summary(end_ts)["idle_ttl_24h"] == 7
    snap_roll = srv.hosting_evictions_snapshot(end_ts)
    srv.hosting_eviction_buckets.clear()
    srv.peer_hosting_evictions.clear()
    srv._hosting_evictions_since_ns = None
    srv.restore_hosting_evictions(snap_roll, end_ts)
    assert srv.get_hosting_evictions_summary(end_ts)["idle_ttl_24h"] == 7

    # Restoring a completely stale snapshot (>24h outage) must NOT restore
    # coverage_hours on an empty state.
    srv.peer_hosting_evictions.clear()
    srv.hosting_eviction_buckets.clear()
    srv._hosting_evictions_since_ns = None
    srv.restore_hosting_evictions({
        "since_ns": now - 20 * hour,
        "peers": {"OldP": {"timestamp": now - 30 * hour, "idle_ttl_total": 5}},
        "buckets": {str(now - 30 * hour): [5, 0, 0, 0]},
    }, now)
    assert srv._hosting_evictions_since_ns is None
    assert srv.get_hosting_evictions_summary(now)["coverage_hours"] == 0.0

    # Stale peers and buckets older than 24h are evicted by prune_stale_hosting_evictions.
    srv.peer_hosting_evictions["StalePeer"] = {
        "timestamp": now - 25 * hour, "idle_ttl_total": 99,
        "budget_total": None, "cost_total": None,
        "resident_overhead_total": None, "contract_count": None,
    }
    srv.hosting_eviction_buckets[srv._hosting_bucket_key(now - 25 * hour)] = [99, 0, 0, 0]
    assert srv.get_hosting_evictions_summary(now)["idle_ttl_24h"] == 0
    assert srv.get_hosting_evictions_summary(now)["reporting_peers"] == 0
    assert srv.prune_stale_hosting_evictions(now) == 1
    assert "StalePeer" not in srv.peer_hosting_evictions
    assert not srv.hosting_eviction_buckets

    # Capacity guard: at cap, an older peer does not evict newer entries AND
    # does not poison _hosting_evictions_since_ns; a newer peer evicts oldest.
    srv.peer_hosting_evictions.clear()
    srv._hosting_evictions_since_ns = None
    monkeypatch.setattr(srv, "MAX_TRACKED_HOSTING_PEERS", 2)
    srv.process_record(_make_router_snapshot(
        now - 100_000_000_000, "CapA@8.8.8.1:31337 (@ 0.1)", hosting_idle_ttl_evictions_total=1,
    ))
    srv.process_record(_make_router_snapshot(
        now - 50_000_000_000, "CapB@8.8.8.2:31337 (@ 0.2)", hosting_idle_ttl_evictions_total=2,
    ))
    since_before_reject = srv._hosting_evictions_since_ns
    # Older than CapA: must be rejected without moving since_ns backward.
    srv.process_record(_make_router_snapshot(
        now - 10 * hour, "CapOld@8.8.8.3:31337 (@ 0.3)", hosting_idle_ttl_evictions_total=3,
    ))
    assert set(srv.peer_hosting_evictions.keys()) == {"CapA", "CapB"}
    assert srv._hosting_evictions_since_ns == since_before_reject
    # Newer than CapA: evicts CapA.
    srv.process_record(_make_router_snapshot(
        now - 10_000_000_000, "CapNew@8.8.8.4:31337 (@ 0.4)", hosting_idle_ttl_evictions_total=4,
    ))
    assert set(srv.peer_hosting_evictions.keys()) == {"CapB", "CapNew"}

    # Future-skewed head (+59m) at capacity must NOT block an honest newcomer (now - 5s).
    srv.peer_hosting_evictions.clear()
    srv.process_record(_make_router_snapshot(
        now + 59 * 60 * 1_000_000_000, "CapSkewHead@8.8.8.5:31337 (@ 0.5)",
        hosting_idle_ttl_evictions_total=1,
    ))
    srv.process_record(_make_router_snapshot(
        now - 20_000_000_000, "CapPeer2@8.8.8.6:31337 (@ 0.6)",
        hosting_idle_ttl_evictions_total=2,
    ))
    srv.process_record(_make_router_snapshot(
        now - 5_000_000_000, "CapHonest@8.8.8.7:31337 (@ 0.7)",
        hosting_idle_ttl_evictions_total=3,
    ))
    assert set(srv.peer_hosting_evictions.keys()) == {"CapPeer2", "CapHonest"}


def test_contract_durability_tracks_previously_found_disappearances_and_recovery(srv):
    now = time.time_ns()
    hour = 3600 * 1_000_000_000
    day = 24 * hour

    # 1. Never-found key (pre-PUT check or dead key) must NOT enter tracked set.
    srv.process_record(make_record(
        "get_terminal", now - 2 * hour, tx_id="nf-only",
        contract_key="DeadContractNeverExisted111", outcome="not_found",
        is_sub_op=False, attempts=3,
    ))

    # 2. Pre-PUT not_found followed by success must NOT be marked missing.
    srv.process_record(make_record(
        "get_terminal", now - 5 * hour, tx_id="preput-nf",
        contract_key="PrePutContract222222222222", outcome="not_found",
        is_sub_op=False, attempts=2,
    ))
    srv.process_record(make_record(
        "get_terminal", now - 4 * hour, tx_id="preput-ok",
        contract_key="PrePutContract222222222222", outcome="success",
        is_sub_op=False, attempts=2,
    ))

    # 3. Local cache hits (attempts=0) and sub-ops must NOT affect routed durability.
    srv.process_record(make_record(
        "get_terminal", now - 3 * hour, tx_id="loc-ok",
        contract_key="LocalOnlyContract333333333", outcome="success",
        is_sub_op=False, attempts=0,
    ))
    srv.process_record(make_record(
        "get_terminal", now - 3 * hour, tx_id="sub-ok",
        contract_key="SubOpOnlyContract444444444", outcome="success",
        is_sub_op=True, attempts=2,
    ))

    # 4. Contract that succeeded 30h ago and returned not_found 1h ago (>= 24h idle gap).
    srv.process_record(make_record(
        "get_terminal", now - 30 * hour, tx_id="vanish-ok",
        contract_key="VanishedAfterIdle555555555", outcome="success",
        is_sub_op=False, attempts=2,
    ))
    srv.process_record(make_record(
        "get_terminal", now - 1 * hour, tx_id="vanish-nf",
        contract_key="VanishedAfterIdle555555555", outcome="not_found",
        is_sub_op=False, attempts=4,
    ))

    # 5. Contract that succeeded 4h ago and returned not_found 1h ago (< 24h idle gap).
    srv.process_record(make_record(
        "get_terminal", now - 4 * hour, tx_id="short-ok",
        contract_key="ShortGapMissing66666666666", outcome="success",
        is_sub_op=False, attempts=1,
    ))
    srv.process_record(make_record(
        "get_terminal", now - 1 * hour, tx_id="short-nf",
        contract_key="ShortGapMissing66666666666", outcome="not_found",
        is_sub_op=False, attempts=2,
    ))

    # 6. Contract that went missing and then RECOVERED across separate flushes.
    srv.process_record(make_record(
        "get_terminal", now - 48 * hour, tx_id="rec-ok1",
        contract_key="RecoveredContract777777777", outcome="success",
        is_sub_op=False, attempts=1,
    ))
    srv.db.flush()
    srv.process_record(make_record(
        "get_terminal", now - 10 * hour, tx_id="rec-nf",
        contract_key="RecoveredContract777777777", outcome="not_found",
        is_sub_op=False, attempts=2,
    ))
    srv.db.flush()
    _invalidate_durability_cache(srv)
    assert srv.get_metrics_timeseries()["contract_durability"]["missing_now"] == 3

    srv.process_record(make_record(
        "get_terminal", now - 2 * hour, tx_id="rec-ok2",
        contract_key="RecoveredContract777777777", outcome="success",
        is_sub_op=False, attempts=1,
    ))
    srv.db.flush()
    _invalidate_durability_cache(srv)

    # Confirm recovery cleared old NF timestamps in SQLite so a subsequent NF
    # computes its idle gap from the new success, not the stale pre-recovery NF.
    rec_row = srv.db.conn.execute(
        "SELECT first_nf_after_ok_ns, last_nf_after_ok_ns, nf_after_ok_count "
        "FROM contract_reachability WHERE contract_key = 'RecoveredContract777777777'"
    ).fetchone()
    assert rec_row == (None, None, 0)

    dur = srv.get_metrics_timeseries()["contract_durability"]
    assert dur["window_days"] == 14
    assert dur["tracked_contracts"] == 4
    assert dur["missing_now"] == 2
    assert dur["missing_after_24h_idle"] == 1
    assert len(dur["recent_disappearances"]) == 2
    assert dur["recent_disappearances"][0]["contract_short"].endswith("...")

    # After recovery, a second NF only 1h later must NOT count as >= 24h idle.
    srv.process_record(make_record(
        "get_terminal", now - 1 * hour, tx_id="rec-nf2",
        contract_key="RecoveredContract777777777", outcome="not_found",
        is_sub_op=False, attempts=2,
    ))
    srv.db.flush()
    _invalidate_durability_cache(srv)
    dur2 = srv.get_metrics_timeseries()["contract_durability"]
    assert dur2["missing_now"] == 3
    assert dur2["missing_after_24h_idle"] == 1

    # Non-vacuous prune() test:
    # - 10d-old row with last_nf=NULL survives 24h event prune
    # - 35d-old row with recent (5d-old) NF survives 30d reachability prune
    # - 35d-old row with no recent NF IS pruned
    srv.db.conn.execute(
        "INSERT INTO contract_reachability "
        "(contract_key, first_ok_ns, last_ok_ns, ok_count, first_nf_after_ok_ns, last_nf_after_ok_ns, nf_after_ok_count) "
        "VALUES "
        "('TenDayOkOnly', ?, ?, 1, NULL, NULL, 0), "
        "('OldOkRecentNf', ?, ?, 1, ?, ?, 1), "
        "('AncientContract88888888888', ?, ?, 1, NULL, NULL, 0)",
        (
            now - 10 * day, now - 10 * day,
            now - 35 * day, now - 35 * day, now - 5 * day, now - 5 * day,
            now - 35 * day, now - 35 * day,
        ),
    )
    srv.db.prune()
    remaining_keys = {
        r[0] for r in srv.db.conn.execute("SELECT contract_key FROM contract_reachability")
    }
    assert "AncientContract88888888888" not in remaining_keys
    assert "TenDayOkOnly" in remaining_keys
    assert "OldOkRecentNf" in remaining_keys
    assert "VanishedAfterIdle555555555" in remaining_keys


def test_contract_durability_edge_cases_ordering_boundaries_and_out_of_order(srv):
    now = time.time_ns()
    hour = 3600 * 1_000_000_000
    day = 24 * hour
    db = srv.db

    # 1. Equal-timestamp recovery (ok == nf): must clear missing state.
    t_eq = now - 5 * hour
    db.insert_get_terminal(t_eq - hour, "eq-1", "p", "EqRecoverKey", "success", False, 1, 1, 10.0)
    db.flush()
    db.insert_get_terminal(t_eq, "eq-2", "p", "EqRecoverKey", "not_found", False, 2, 1, 10.0)
    db.flush()
    db.insert_get_terminal(t_eq, "eq-3", "p", "EqRecoverKey", "success", False, 1, 1, 10.0)
    db.flush()
    row_eq = db.conn.execute(
        "SELECT last_nf_after_ok_ns FROM contract_reachability WHERE contract_key='EqRecoverKey'"
    ).fetchone()
    assert row_eq == (None,)

    # 2. Out-of-order delayed OK between first_nf and last_nf:
    # first_nf_after_ok_ns becomes NULL (exact first post-OK failure is unknown,
    # so we must NOT fabricate a >=24h idle gap), while missing_now stays true.
    t0 = now - 60 * hour
    db.insert_get_terminal(t0, "mid-ok0", "p", "MidLateOkKey", "success", False, 1, 1, 10.0)
    db.flush()
    db.insert_get_terminal(t0 + 10 * hour, "mid-nf1", "p", "MidLateOkKey", "not_found", False, 1, 1, 10.0)
    db.insert_get_terminal(t0 + 21 * hour, "mid-nf2", "p", "MidLateOkKey", "not_found", False, 1, 1, 10.0)
    db.insert_get_terminal(t0 + 50 * hour, "mid-nf3", "p", "MidLateOkKey", "not_found", False, 1, 1, 10.0)
    db.flush()
    # Late-arriving success at t0 + 20h (only 1h before mid-nf2, 30h before mid-nf3):
    db.insert_get_terminal(t0 + 20 * hour, "mid-ok1", "p", "MidLateOkKey", "success", False, 1, 1, 10.0)
    db.flush()
    # A subsequent NF at t0 + 55h must preserve first_nf_after_ok_ns = NULL (unknown)
    # rather than fabricating a 35h idle gap.
    db.insert_get_terminal(t0 + 55 * hour, "mid-nf4", "p", "MidLateOkKey", "not_found", False, 1, 1, 10.0)
    db.flush()
    last_ok, first_nf, last_nf = db.conn.execute(
        "SELECT last_ok_ns, first_nf_after_ok_ns, last_nf_after_ok_ns "
        "FROM contract_reachability WHERE contract_key='MidLateOkKey'"
    ).fetchone()
    assert last_ok == t0 + 20 * hour
    assert first_nf is None
    assert last_nf == t0 + 55 * hour

    # 3. Out-of-order NF-before-OK across a flush boundary (and same-batch):
    # NF arrives in flush 1 (unmatched -> cached), delayed older OK arrives in flush 2
    # -> NF is preserved ONCE (nf_after_ok_count == 1), and a subsequent delayed OK
    # does NOT replay or inflate nf_after_ok_count.
    db.insert_get_terminal(now - 2 * hour, "ooo-nf", "p", "OooFlushKey", "not_found", False, 2, 1, 10.0)
    db.flush()
    db.insert_get_terminal(now - 30 * hour, "ooo-ok", "p", "OooFlushKey", "success", False, 2, 1, 10.0)
    db.flush()
    db.insert_get_terminal(now - 32 * hour, "ooo-ok-older", "p", "OooFlushKey", "success", False, 2, 1, 10.0)
    db.flush()
    row_ooo = db.conn.execute(
        "SELECT last_ok_ns, last_nf_after_ok_ns, nf_after_ok_count "
        "FROM contract_reachability WHERE contract_key='OooFlushKey'"
    ).fetchone()
    assert row_ooo == (now - 30 * hour, now - 2 * hour, 1)

    # Same-batch NF then older OK: nf_after_ok_count must be 1, not 2.
    db.insert_get_terminal(now - 3 * hour, "sb-nf", "p", "SameBatchOoo", "not_found", False, 2, 1, 10.0)
    db.insert_get_terminal(now - 4 * hour, "sb-ok", "p", "SameBatchOoo", "success", False, 2, 1, 10.0)
    db.flush()
    row_sb = db.conn.execute(
        "SELECT last_ok_ns, last_nf_after_ok_ns, nf_after_ok_count "
        "FROM contract_reachability WHERE contract_key='SameBatchOoo'"
    ).fetchone()
    assert row_sb == (now - 4 * hour, now - 3 * hour, 1)

    # Straddling unmatched NFs (10h, 21h, 50h) flushed before a batch of TWO
    # delayed OKs (5h and 20h): classifying against the final post-batch last_ok
    # (20h) must preserve first_nf=NULL (NOT >=24h idle!), while missing_now=1.
    t_strad = now - 60 * hour
    db.insert_get_terminal(t_strad + 10 * hour, "st-nf1", "p", "StraddleUnmatchedKey", "not_found", False, 1, 1, 10.0)
    db.insert_get_terminal(t_strad + 21 * hour, "st-nf2", "p", "StraddleUnmatchedKey", "not_found", False, 1, 1, 10.0)
    db.insert_get_terminal(t_strad + 50 * hour, "st-nf3", "p", "StraddleUnmatchedKey", "not_found", False, 1, 1, 10.0)
    db.flush()
    db.insert_get_terminal(t_strad + 5 * hour, "st-ok0", "p", "StraddleUnmatchedKey", "success", False, 1, 1, 10.0)
    db.insert_get_terminal(t_strad + 20 * hour, "st-ok1", "p", "StraddleUnmatchedKey", "success", False, 1, 1, 10.0)
    db.flush()
    row_st = db.conn.execute(
        "SELECT last_ok_ns, first_nf_after_ok_ns, last_nf_after_ok_ns "
        "FROM contract_reachability WHERE contract_key='StraddleUnmatchedKey'"
    ).fetchone()
    assert row_st == (t_strad + 20 * hour, None, t_strad + 50 * hour)

    # 4. Exact 24h idle boundary: (24h - 1ns) does NOT count, exact 24h DOES count.
    db.insert_get_terminal(now - 26 * hour, "b1-ok", "p", "JustUnder24h", "success", False, 1, 1, 10.0)
    db.insert_get_terminal(now - 26 * hour + day - 1, "b1-nf", "p", "JustUnder24h", "not_found", False, 1, 1, 10.0)
    db.insert_get_terminal(now - 26 * hour, "b2-ok", "p", "Exact24h", "success", False, 1, 1, 10.0)
    db.insert_get_terminal(now - 26 * hour + day, "b2-nf", "p", "Exact24h", "not_found", False, 1, 1, 10.0)

    # 5. Window boundary: 15d-old last_ok excluded from 14d summary, 13d-old included.
    db.insert_get_terminal(now - 15 * day, "w-old-ok", "p", "Outside14dWindow", "success", False, 1, 1, 10.0)
    db.insert_get_terminal(now - 14 * day + hour, "w-old-nf", "p", "Outside14dWindow", "not_found", False, 1, 1, 10.0)
    db.insert_get_terminal(now - 13 * day, "w-in-ok", "p", "Inside14dWindow", "success", False, 1, 1, 10.0)
    db.insert_get_terminal(now - 12 * day, "w-in-nf", "p", "Inside14dWindow", "not_found", False, 1, 1, 10.0)

    # 6. Extra disappearances to verify DESC ordering and LIMIT 5.
    for i in range(4):
        ck = f"ExtraDisappearedKey{i:02d}_padding"
        db.insert_get_terminal(now - (40 + i) * hour, f"ex-ok-{i}", "p", ck, "success", False, 1, 1, 10.0)
        db.insert_get_terminal(now - (5 - i) * 60_000_000_000, f"ex-nf-{i}", "p", ck, "not_found", False, 1, 1, 10.0)

    db.flush()
    summary = db.get_contract_durability_summary(now_ns=now, window_days=14)
    # Tracked inside 14d: EqRecoverKey, MidLateOkKey, OooFlushKey, SameBatchOoo,
    # StraddleUnmatchedKey, JustUnder24h, Exact24h, Inside14dWindow, ExtraDisappearedKey00..03 = 12.
    assert summary["tracked_contracts"] == 12
    assert summary["missing_now"] == 11  # all except EqRecoverKey
    # >= 24h idle: OooFlushKey (28h), Exact24h (24h), Inside14dWindow (24h), Extra00..03 (>=39h) = 7
    # (MidLateOkKey & StraddleUnmatchedKey have unknown first_nf -> excluded)
    assert summary["missing_after_24h_idle"] == 7
    recent = summary["recent_disappearances"]
    assert len(recent) == 5
    nf_times = [r["last_nf_ns"] for r in recent]
    assert nf_times == sorted(nf_times, reverse=True)
    assert recent[0]["contract_short"] == "ExtraDisappe..."


def test_insert_get_terminal_validation_and_flush_rollback_atomicity(tmp_path, monkeypatch):
    db = telemetry_db.TelemetryDB(str(tmp_path / "guard.db"))
    db.open()
    try:
        now = time.time_ns()
        # Malformed types/bounds must not raise or disable DB writes.
        db.insert_get_terminal(now + 10 * 3600 * 1_000_000_000, "fut", "p", "FutureKey", "success", False, 2, 1, 10.0)
        db.insert_get_terminal((1 << 63) + 5, "ovf", "p", "OverflowKey", "success", False, 2, 1, 10.0)
        db.insert_get_terminal(True, "bool-ts", "p", "BoolTsKey", "success", False, 2, 1, 10.0)
        db.insert_get_terminal(now, "bad-att", "p", "BadAttemptsKey", "success", False, "2", 1, 10.0)
        db.insert_get_terminal(now, "bool-att", "p", "BoolAttemptsKey", "success", False, True, 1, 10.0)
        db.insert_get_terminal(now, "long-ck", "p", "X" * 200, "success", False, 2, 1, 10.0)
        db.flush()
        assert db._enabled is True
        count = db.conn.execute("SELECT COUNT(*) FROM contract_reachability").fetchone()[0]
        assert count == 0

        # Row cap in prune() enforces MAX_CONTRACT_REACHABILITY_ROWS.
        monkeypatch.setattr(telemetry_db, "MAX_CONTRACT_REACHABILITY_ROWS", 3)
        for i in range(5):
            db.insert_get_terminal(now - (10 - i) * 1_000_000_000, f"c{i}", "p", f"CapKey{i}", "success", False, 1, 1, 1.0)
        db.flush()
        db.prune()
        kept = {r[0] for r in db.conn.execute("SELECT contract_key FROM contract_reachability")}
        assert kept == {"CapKey2", "CapKey3", "CapKey4"}

        # Rollback atomicity: if flush fails mid-transaction, buffers are NOT cleared
        # AND prior statements in the failed transaction (get_terminals insert) are rolled back.
        db.insert_get_terminal(now, "rb-1", "p", "RollbackKey", "success", False, 1, 1, 1.0)
        assert len(db._reach_ok_buf) == 1
        db.conn.execute("DROP TABLE contract_reachability")
        with pytest.raises(Exception):
            db.flush()
        assert len(db._reach_ok_buf) == 1
        assert len(db._getterm_buf) == 1
        assert db.conn.execute(
            "SELECT COUNT(*) FROM get_terminals WHERE tx_id='rb-1'"
        ).fetchone()[0] == 0
    finally:
        db.close()


def test_durability_cache_does_not_cache_transient_sqlite_errors(srv, monkeypatch):
    now = time.time_ns()
    srv.db.insert_get_terminal(now - 3600 * 1_000_000_000, "c-ok", "p", "CachedKey", "success", False, 1, 1, 1.0)
    srv.db.flush()

    real_query = srv.db.get_contract_durability_summary
    calls = {"n": 0}

    def flaky_query(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("SQLITE_BUSY")
        return real_query(*args, **kwargs)

    monkeypatch.setattr(srv.db, "get_contract_durability_summary", flaky_query)
    first = srv.get_cached_contract_durability_summary()
    assert first["tracked_contracts"] == 0
    # Transient error must NOT be cached for 30s; next call recovers immediately.
    second = srv.get_cached_contract_durability_summary()
    assert second["tracked_contracts"] == 1
    assert calls["n"] == 2
    # Successful result IS cached on subsequent calls within TTL.
    third = srv.get_cached_contract_durability_summary()
    assert third["tracked_contracts"] == 1
    assert calls["n"] == 2
