"""
SQLite-backed storage for Freenet telemetry events, transactions, and flows.

Replaces the in-memory event_history deque and transactions dict with persistent
indexed storage. Enables instant startup (no 4.6GB JSONL parsing), deeper history
(days instead of minutes), and server-side flow queries for replay animation.

Note: The contract filter on flows is approximate — it matches flows whose peers
appear in any transaction for the contract, which may include false positives.
Duplicate events may occur if the server crashes mid-ingest before storing the
byte offset; this is benign for visualization purposes.
"""

import os
import sqlite3
import time
from itertools import islice

import orjson

# Overridable to run against a scratch database in local development.
DEFAULT_DB_PATH = os.environ.get(
    "FREENET_DASHBOARD_DB", "/var/www/freenet-dashboard/telemetry.db")

# Keep 24 hours of data by default. The telemetry firehose scales with the peer
# count, and the network doubled in two days (2026-07-26), which put the DB at
# 157 GB on a volume with 168 GB free — a 48h window leaves no room for another
# doubling. A 7-day window previously grew the DB past 300 GB and filled the
# root disk (2026-05-22). 24h keeps a full day of lookback at roughly half the
# footprint; the raw JSONL retains a comparable window if deeper lookback is
# needed. Tune this constant to taste — lowering it takes effect on the next
# prune() and drains gradually, since prune() works in bounded batches.
DEFAULT_RETENTION_NS = 24 * 60 * 60 * 1_000_000_000

# prune() batching. A retention cut (or a long outage) leaves a backlog far
# larger than one cycle's worth of data; deleting it in a single transaction
# balloons the WAL and blocks ingest for the whole delete. A runaway WAL grew a
# 329 GB husk and filled the disk (2026-05-22). Bounded batches keep each
# transaction small and let a backlog drain over many cycles instead.
PRUNE_ROW_BATCH = 20_000  # rows per DELETE for events/flows
PRUNE_TX_BATCH = 2_000  # transactions (with their tx_events) per DELETE
# ws_server is single-threaded asyncio, so prune() blocks the event loop (and
# therefore the log tailer and every WebSocket client) for as long as it runs.
# Keep the budget short: in steady state prune returns early once the ~60s of
# newly-expired rows are gone, and a backlog just takes more cycles to drain.
PRUNE_TIME_BUDGET_S = 5.0  # max wall-clock spent pruning per call

SCHEMA_TABLES = """
-- Events: replaces event_history deque
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp_ns INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    peer_id TEXT,
    tx_id TEXT,
    contract_key TEXT,
    data TEXT NOT NULL  -- full event dict as JSON
);

-- Transactions: replaces transactions dict
--
-- tx_shape describes the SHAPE of what we observed, never the result:
--   'open'    -- a genuine start event was seen, no terminal yet
--   'settled' -- a genuine terminal event was seen; `outcome` says which
--   'partial' -- events seen, but neither a start nor a terminal. Propagation
--                events (update_broadcast_received and friends) land here.
--
-- `outcome` is NULL unless tx_shape='settled', so a rate computed over it
-- returns no rows rather than a confident wrong number when nothing was
-- measured. What it means depends on the op, and the difference matters:
--
--   GET  -- CLIENT-FACING. Sourced from get_terminal, the only event the core
--           emits at the client boundary. Safe to compute a success rate from,
--           and the get_terminals table exists for exactly that.
--   everything else -- HOP-OBSERVED. The core has no ClientTerminal analogue
--           for SUBSCRIBE/PUT/UPDATE (see event_kind.rs: ClientTerminal is a
--           GetEvent variant only), so their terminals are minted at each peer
--           on the response path. One transaction can therefore produce several,
--           and this column records the winner under TX_OUTCOME_PRECEDENCE in
--           ws_server.py. It says "a terminal of this kind was observed
--           somewhere on the path", NOT "this is what the client saw", and it
--           MUST NOT be aggregated into a success rate — doing so weights by
--           hop count, which is the exact defect issue #15 was filed about.
--
-- `status` is the superseded column, kept in place and untouched. Nothing
-- writes it any more; it survives so a rollback to pre-#16 code still finds
-- the column it expects. Read tx_shape/outcome instead. It can be dropped once
-- rolling back that far is no longer a concern.
CREATE TABLE IF NOT EXISTS transactions (
    tx_id TEXT PRIMARY KEY,
    op TEXT NOT NULL,
    contract_key TEXT,
    contract_short TEXT,
    start_ns INTEGER NOT NULL,
    end_ns INTEGER,
    status TEXT DEFAULT 'pending',
    tx_shape TEXT DEFAULT 'partial',
    outcome TEXT,
    duration_ms REAL,
    event_count INTEGER DEFAULT 0
);

-- Client-facing GET outcomes, projected out of the `get_terminal` event.
--
-- This is the ONLY event that reports the outcome a GET client actually saw.
-- get_request/get_success/get_not_found are emitted per HOP, so their ratio
-- tracks route length, not user-visible success. Kept as its own small table
-- (~200k rows/day) so GET health can be aggregated without either scanning the
-- multi-hundred-GB events table or adding an event_type index to it.
--
-- `attempts` is load-bearing and must be split on before any rate is computed:
--   attempts = 0   -- LOCAL store hit. The GET never left the machine, so it
--                     cannot fail. 100.00% success over 213,787 samples in the
--                     24h to 2026-08-08, and 0 ms at p50/p90/p99.
--   attempts >= 1  -- NETWORK-ROUTED. This is the only population that measures
--                     whether the network can serve a request.
-- Local hits are ~95% of direct GETs, so a rate over the union is ~95% no
-- matter how badly the network is doing — it read 95.4% on 2026-08-08 while
-- routed GET success was 8.5% (not_found 74.2%, timeout_exhausted 17.3%).
-- Never aggregate across the two. See TelemetryDB.route_class.
CREATE TABLE IF NOT EXISTS get_terminals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp_ns INTEGER NOT NULL,
    tx_id TEXT,
    peer_id TEXT,
    contract_key TEXT,
    outcome TEXT NOT NULL,       -- success | not_found | timeout_exhausted | ...
    is_sub_op INTEGER NOT NULL,  -- 0 = client-issued GET, 1 = sub-operation
    attempts INTEGER,
    hop_count INTEGER,
    elapsed_ms REAL
);

-- Transaction events: individual events within a transaction
CREATE TABLE IF NOT EXISTS tx_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tx_id TEXT NOT NULL,
    timestamp_ns INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    peer_id TEXT
);

-- Pre-computed flows: peer-to-peer message hops
-- tx_id stored for contract filtering via JOIN
CREATE TABLE IF NOT EXISTS flows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp_ns INTEGER NOT NULL,
    from_peer TEXT NOT NULL,
    to_peer TEXT NOT NULL,
    event_type TEXT NOT NULL,
    tx_id TEXT
);

-- Metadata for tracking ingest position
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT
);

CREATE TABLE IF NOT EXISTS contract_reachability (
    contract_key TEXT PRIMARY KEY,
    first_ok_ns INTEGER NOT NULL,
    last_ok_ns INTEGER NOT NULL,
    ok_count INTEGER NOT NULL DEFAULT 1,
    first_nf_after_ok_ns INTEGER,
    last_nf_after_ok_ns INTEGER,
    nf_after_ok_count INTEGER NOT NULL DEFAULT 0
);
-- Brand-new small table (at most MAX_CONTRACT_REACHABILITY_ROWS entries);
-- creating its two indexes synchronously avoids full-table scans on first
-- deploy without touching the multi-GB events/flows tables.
CREATE INDEX IF NOT EXISTS idx_contract_reachability_last_ok
    ON contract_reachability(last_ok_ns);
CREATE INDEX IF NOT EXISTS idx_contract_reachability_last_nf
    ON contract_reachability(last_nf_after_ok_ns)
    WHERE last_nf_after_ok_ns IS NOT NULL;

-- Synthetic network checks (freenet-core #4665). Separate tables because the
-- value here is the multi-week trend: the 48h prune that the telemetry
-- firehose needs would delete a 7-day retention series before it could be
-- plotted. prune() must never touch these.
-- Keyed by (scenario, run_id): run ids are the nightly's timestamp, so two
-- checks running the same night would otherwise overwrite each other.
CREATE TABLE IF NOT EXISTS check_runs (
    run_id           TEXT    NOT NULL,
    scenario         TEXT    NOT NULL,   -- "put_get", "update_propagation", ...
    vantage          TEXT    NOT NULL,   -- where it ran from: "nova", "ci", ...
    timestamp_ns     INTEGER NOT NULL,
    duration_ms      INTEGER,
    verdict          TEXT    NOT NULL,   -- pass | degraded | fail | error
    ops_total        INTEGER,
    ops_failed       INTEGER,
    software_version TEXT,
    conditions       TEXT,              -- JSON blob, UI-opaque
    PRIMARY KEY (scenario, run_id)
);

CREATE TABLE IF NOT EXISTS check_ops (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id         TEXT    NOT NULL,
    scenario       TEXT    NOT NULL,
    vantage        TEXT    NOT NULL,
    timestamp_ns   INTEGER NOT NULL,
    op             TEXT    NOT NULL,     -- put | get | update | subscribe | ...
    dimension      TEXT,                 -- "0h", "24h", "7d", "join", ...
    dimension_secs INTEGER,              -- numeric form for ordering; NULL if N/A
    contract_key   TEXT,                 -- join key into events/transactions/flows
    ok             INTEGER NOT NULL,
    latency_ms     REAL,
    bytes          INTEGER,
    error          TEXT,
    extra          TEXT                  -- JSON blob, UI-opaque
);
"""

# Indexes are created separately so they can be deferred on large DBs.
# On a 128GB DB, CREATE INDEX IF NOT EXISTS still checks the full table
# for new indexes, which can take minutes. We create them in a background
# thread after the server is already accepting connections.
SCHEMA_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_events_ts ON events(timestamp_ns)",
    "CREATE INDEX IF NOT EXISTS idx_events_tx ON events(tx_id) WHERE tx_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_events_peer_ts ON events(peer_id, event_type, timestamp_ns) WHERE peer_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_tx_start ON transactions(start_ns)",
    "CREATE INDEX IF NOT EXISTS idx_tx_contract ON transactions(contract_key) WHERE contract_key IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_txe_txid ON tx_events(tx_id)",
    "CREATE INDEX IF NOT EXISTS idx_txe_type_ts ON tx_events(event_type, timestamp_ns)",
    "CREATE INDEX IF NOT EXISTS idx_txe_peer_ts ON tx_events(peer_id, event_type, timestamp_ns)",
    # get_terminals deliberately has NO index on timestamp_ns, for a structural
    # reason rather than a benchmarked one. get_terminal_buckets is called with
    # since_ns = METRICS_MAX_AGE_NS (8 days) against a 24h retention, so its
    # WHERE matches every row by construction, and it GROUPs BY a computed
    # bucket expression that no timestamp_ns index can serve — the query plan
    # keeps its temp B-tree either way. An index therefore cannot help the only
    # query this table exists for, at any row count. It would also make
    # correctness depend on an operator running create_indexes.py, since
    # nothing creates indexes at startup.
    #
    # The cost that DOES grow is prune's probe, which scans. The trigger is GET
    # volume rising at fixed retention, not retention changing. Measured:
    # 250k rows 382ms aggregate / 14ms probe; 500k 977/51; 1M 2142/167. prune
    # blocks the asyncio event loop and probes at least twice per cycle, so 1M
    # rows is roughly a 330ms stall per cycle with nothing alarming on it.
    # Cheap now and linear from here — but this module's own retention comment
    # records the network doubling in two days, so revisit when get_terminals
    # approaches ~1M rows in a window.
    "CREATE INDEX IF NOT EXISTS idx_flows_ts ON flows(timestamp_ns)",
    "CREATE INDEX IF NOT EXISTS idx_flows_tx ON flows(tx_id) WHERE tx_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_flows_type_ts ON flows(event_type, timestamp_ns)",
    "CREATE INDEX IF NOT EXISTS idx_check_runs_scenario_ts ON check_runs(scenario, timestamp_ns)",
    "CREATE INDEX IF NOT EXISTS idx_check_ops_scenario_ts ON check_ops(scenario, timestamp_ns)",
    "CREATE INDEX IF NOT EXISTS idx_check_ops_run ON check_ops(scenario, run_id)",
    "CREATE INDEX IF NOT EXISTS idx_check_ops_contract ON check_ops(contract_key) WHERE contract_key IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_contract_reachability_last_ok ON contract_reachability(last_ok_ns)",
    "CREATE INDEX IF NOT EXISTS idx_contract_reachability_last_nf ON contract_reachability(last_nf_after_ok_ns) WHERE last_nf_after_ok_ns IS NOT NULL",
]

# How far ahead of this machine's clock a timestamp may be and still count as
# ordinary clock skew. Anything later is a sender with a wrong clock. Such rows
# are never stored, and any already stored are ignored by the "most recent"
# reads and deleted by prune(): those reads sort by timestamp descending, so
# even a few hundred rows dated years ahead fill every slot and push out all
# real history, and an age-based prune alone never reaches them.
MAX_FUTURE_SKEW_NS = 60 * 60 * 1_000_000_000  # 1 hour


def future_limit_ns(now_ns=None):
    """Latest timestamp that is still plausible right now."""
    if now_ns is None:
        now_ns = time.time_ns()
    return now_ns + MAX_FUTURE_SKEW_NS


# prune() deletes only rows more than this far ahead. The margin is wider than
# MAX_FUTURE_SKEW_NS so that a host clock running a few hours slow (say, before
# time sync after a reboot) cannot delete current rows. Rows in between are
# hidden by the reads and age out normally once the clock passes them.
# Ingest has no such margin: while the host clock is more than an hour slow,
# process_record() drops current records too (see the comment there).
PRUNE_MAX_FUTURE_NS = 24 * 60 * 60 * 1_000_000_000  # 24 hours

# prune() batches, parameterised (older_than, newer_than, limit). Both halves of
# the OR are range terms on the same column, so where that column is indexed
# (events, flows, transactions) SQLite serves each half from the index
# (MULTI-INDEX OR) rather than scanning; a test pins this. get_terminals has no
# timestamp index and scans either way (see SCHEMA_INDEXES).
PRUNE_ROW_SQL = (
    "DELETE FROM {table} WHERE id IN "
    "(SELECT id FROM {table} WHERE timestamp_ns < ? OR timestamp_ns > ? LIMIT ?)"
)
PRUNE_TX_SQL = (
    "SELECT tx_id FROM transactions WHERE start_ns < ? OR start_ns > ? LIMIT ?"
)

CONTRACT_REACHABILITY_RETENTION_NS = 30 * 24 * 60 * 60 * 1_000_000_000  # 30 days
CONTRACT_REACHABILITY_MAX_FUTURE_SKEW_NS = MAX_FUTURE_SKEW_NS
MAX_CONTRACT_REACHABILITY_ROWS = 200_000
MAX_CONTRACT_KEY_LEN = 128
MAX_UNMATCHED_NF_ENTRIES = 4096
UNMATCHED_NF_TTL_NS = 10 * 60 * 1_000_000_000  # 10 minutes
_MAX_SQLITE_INT64 = (1 << 63) - 1

# Rows kept per table while the database cannot be written. At the ~110 events/s
# seen in December 2026 this covers about 15 minutes, in 100 to 200 MB.
MAX_BUFFERED_ROWS = 100_000
MAX_RETRY_DELAY_S = 60

# Errors that condemn one row, whatever the state of the database. Retrying
# such a row can never succeed. sqlite3.OperationalError is deliberately absent:
# locks, a full disk and a missing column can all be put right.
_ROW_ERRORS = (
    sqlite3.IntegrityError, sqlite3.DataError, sqlite3.InterfaceError,
    sqlite3.ProgrammingError, OverflowError, UnicodeEncodeError,
)


def is_lock_error(e):
    """True if `e` means that another connection held the lock for too long."""
    # The low byte is the primary code; the rest tells variants of it apart.
    return getattr(e, "sqlite_errorcode", 0) & 0xFF == sqlite3.SQLITE_BUSY


class TelemetryDB:
    def __init__(self, db_path=DEFAULT_DB_PATH):
        self.db_path = db_path
        self.conn = None
        self._event_buf = []
        self._tx_buf = {}  # tx_id -> tx tuple (batched upserts)
        self._txe_buf = []  # (tx_id, timestamp_ns, event_type, peer_id)
        self._flow_buf = []
        self._getterm_buf = []  # client-facing GET outcomes
        self._reach_ok_buf = []  # (contract_key, timestamp_ns) for routed direct GET successes
        self._reach_nf_buf = []  # (contract_key, timestamp_ns) for routed direct GET not_found
        # Short-lived bounded cache of routed not_found events that arrived before
        # a delayed older success across a flush boundary: ck -> [min_ts, max_ts, seen_at_ns].
        self._recent_unmatched_nf = {}
        self._stmt_buf = []  # (sql, params) of rare single writes; see _write_now
        self._FLUSH_SIZE = 200
        self._enabled = True  # a failed flush never clears this; it is retried
        self._flush_failures = 0  # consecutive
        self._retry_at = 0.0  # time.monotonic() before which ingest does not retry
        self._rows_dropped = 0  # since start: buffer overflow and refused rows

    def open(self):
        self.conn = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
            isolation_level=None,  # autocommit; we manage transactions manually
        )
        self.conn.execute("PRAGMA journal_mode=WAL")
        # Cap the WAL file: without a size limit the WAL never shrinks once it
        # balloons. A runaway WAL grew a 329 GB husk and filled the disk
        # (2026-05-22). 512 MB is truncated back after each checkpoint.
        self.conn.execute("PRAGMA journal_size_limit=536870912")  # 512 MB
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA cache_size=-64000")  # 64MB
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA temp_store=MEMORY")
        # Only create tables synchronously — indexes are deferred
        self.conn.executescript(SCHEMA_TABLES)
        self._migrate()

    def _migrate(self):
        """Bring an existing database up to the current schema.

        Purely additive: `status` is left in place and untouched, and the two
        new columns are appended beside it. Nothing is renamed and no row is
        rewritten, which has three consequences worth stating.

        It is effectively free. ADD COLUMN with a constant DEFAULT is
        metadata-only in SQLite, so existing rows report the default without a
        rewrite — measured at 0.011s against 2,931,393 rows, versus 7.1s for the
        in-place rewrite this replaced.

        It is reversible. Rolling back to pre-#16 code finds `status` exactly as
        it left it. That matters more than it first appears: flush() batches
        events, transactions, tx_events, flows and get_terminals into a single
        transaction, so a missing column would abort every batch and stop ALL
        dashboard ingest while the process looked healthy.

        It loses nothing. Legacy rows keep their real terminal in `status` and
        simply report tx_shape='partial' ("we have not classified this row"),
        which is honest rather than lossy. Deriving tx_shape from `status` at
        read time was considered and rejected: it would make a legacy row answer
        'partial' to direct SQL and 'settled' to the dashboard API, and ad-hoc
        SQL against this database is precisely how the #15 misdiagnosis
        happened. It also avoids promoting per-hop GET verdicts — legacy
        status='success' on a GET came from get_success, a per-hop event — into
        a column documented as an outcome.

        There is deliberately no PRAGMA user_version gate. The previous version
        needed one to keep an expensive rewrite from re-running every restart;
        with nothing expensive left, ADD COLUMN's own IF-absent check is the
        cheaper and more honest guard, and a version counter that no migration
        consults is a claim about ordering we would not be keeping.
        """
        cols = {row[1] for row in self.conn.execute("PRAGMA table_info(transactions)")}
        if not cols:
            return  # table absent entirely; executescript above will have made it
        # `status` is listed so it is RESTORED on a database that already ran
        # the superseded renaming migration. CREATE TABLE IF NOT EXISTS cannot
        # bring back a column that was renamed away, and without it a rollback
        # to pre-#16 code fails with "no such column: status" — which that
        # code's _try_flush swallows by switching DB writes off for good, so the
        # process keeps running and silently stops persisting everything. The
        # rollback safety net this whole migration exists to provide would be
        # missing on exactly the databases that most need it.
        for name, ddl in (("status", "TEXT DEFAULT 'pending'"),
                          ("tx_shape", "TEXT DEFAULT 'partial'"),
                          ("outcome", "TEXT")):
            if name not in cols:
                self.conn.execute(
                    f"ALTER TABLE transactions ADD COLUMN {name} {ddl}")

    # There is deliberately no ensure_indexes() here. One existed with zero
    # callers, which read as "indexes are created for you" — they are not, and
    # calling it would have taken an exclusive write lock for 30+ minutes per
    # new index on a 128 GB database, stalling live ingest. Indexes are created
    # offline by create_indexes.py while the server is stopped; that script is
    # the only sanctioned path. See the note in ws_server.main().

    def close(self):
        if self.conn:
            try:
                self.flush()
            except Exception:
                pass
            self.conn.close()
            self.conn = None

    # ---- Write path ----

    def insert_event(self, event):
        """Buffer an event for batch insert."""
        if not self._enabled:
            return
        self._event_buf.append((
            event.get("timestamp", 0),
            event.get("event_type", ""),
            event.get("peer_id"),
            event.get("tx_id"),
            event.get("contract_full"),
            orjson.dumps(event).decode(),
        ))
        if len(self._event_buf) >= self._FLUSH_SIZE:
            self._try_flush()

    def upsert_transaction(self, tx_id, op, contract_key, contract_short,
                           start_ns, end_ns, tx_shape, outcome, duration_ms,
                           event_count):
        """Buffer a transaction upsert.

        `tx_shape` is structural ('open'/'settled'/'partial'); `outcome` is the
        measured result and must be None unless tx_shape == 'settled'.
        """
        if not self._enabled:
            return
        self._tx_buf[tx_id] = (
            tx_id, op, contract_key, contract_short,
            start_ns, end_ns, tx_shape, outcome, duration_ms, event_count
        )

    def insert_get_terminal(self, timestamp_ns, tx_id, peer_id, contract_key,
                            outcome, is_sub_op, attempts, hop_count, elapsed_ms):
        """Buffer a client-facing GET outcome for the get_terminals table."""
        if not self._enabled:
            return
        if (isinstance(timestamp_ns, bool) or not isinstance(timestamp_ns, int)
                or timestamp_ns < 0 or timestamp_ns > _MAX_SQLITE_INT64):
            return
        safe_attempts = (
            attempts
            if (isinstance(attempts, int) and not isinstance(attempts, bool)
                and 0 <= attempts <= _MAX_SQLITE_INT64)
            else None
        )
        safe_hop_count = (
            hop_count
            if (isinstance(hop_count, int) and not isinstance(hop_count, bool)
                and 0 <= hop_count <= _MAX_SQLITE_INT64)
            else None
        )
        safe_ck = (
            contract_key
            if (isinstance(contract_key, str) and 0 < len(contract_key) <= MAX_CONTRACT_KEY_LEN)
            else None
        )
        self._getterm_buf.append((
            timestamp_ns, tx_id, peer_id, safe_ck, outcome,
            1 if is_sub_op else 0, safe_attempts, safe_hop_count, elapsed_ms,
        ))
        # Track multi-week durability only for direct, network-routed client GETs
        # with valid bounded timestamps (local hits cannot fail; sub-ops are
        # internal repair/renewal traffic; future-skewed timestamps would poison
        # recovery and pruning).
        now_ns = int(time.time() * 1_000_000_000)
        if (not is_sub_op and safe_ck is not None
                and safe_attempts is not None and safe_attempts >= 1
                and 0 < timestamp_ns <= now_ns + CONTRACT_REACHABILITY_MAX_FUTURE_SKEW_NS):
            if outcome == "success":
                self._reach_ok_buf.append((safe_ck, timestamp_ns))
            elif outcome == "not_found":
                self._reach_nf_buf.append((safe_ck, timestamp_ns, 1))
        if len(self._getterm_buf) >= self._FLUSH_SIZE:
            self._try_flush()

    def insert_tx_event(self, tx_id, timestamp_ns, event_type, peer_id):
        """Buffer a transaction event."""
        if not self._enabled:
            return
        self._txe_buf.append((tx_id, timestamp_ns, event_type, peer_id))

    def compute_flows_for_tx(self, tx_id, tx_events):
        """Compute peer-to-peer flows from a completed transaction's events, as
        ws_server holds them in memory. Events from before a restart, or from
        before the transaction was evicted there, yield no flows."""
        if not self._enabled:
            return
        try:
            events = sorted(
                ((e["timestamp"], e["event_type"], e["peer_id"]) for e in tx_events),
                key=lambda e: e[0])

            if len(events) < 2:
                return

            # Find consecutive events on different peers, capped to avoid
            # explosion from large broadcast transactions (100+ peers)
            MAX_FLOWS_PER_TX = 5
            flow_count = 0
            for j in range(1, len(events)):
                ts_prev, _et_prev, pid_prev = events[j - 1]
                ts_curr, et_curr, pid_curr = events[j]
                if pid_prev and pid_curr and pid_prev != pid_curr:
                    mid_ts = (ts_prev + ts_curr) // 2
                    self._flow_buf.append((mid_ts, pid_prev, pid_curr, et_curr, tx_id))
                    flow_count += 1
                    if flow_count >= MAX_FLOWS_PER_TX:
                        break
        except Exception as e:
            print(f"[db] compute_flows_for_tx error: {e}")

    def _buffers(self):
        return (self._event_buf, self._tx_buf, self._txe_buf, self._flow_buf,
                self._getterm_buf, self._reach_ok_buf, self._reach_nf_buf,
                self._stmt_buf)

    @property
    def durable(self):
        """True when no accepted row is still waiting to be written.

        The ingest position may only be saved while this holds: a restart
        resumes there and never re-reads what lies before it. Rows counted in
        `rows_dropped` do not hold it back, or one bad row would do so forever.
        """
        return self._enabled and not any(self._buffers())

    @property
    def backlogged(self):
        """True when a buffer is half full, so a fast reader should wait."""
        return any(len(b) * 2 >= MAX_BUFFERED_ROWS for b in self._buffers())

    def write_health(self):
        return {
            "db_write_ok": self._enabled and self._flush_failures == 0,
            "rows_buffered": sum(len(b) for b in self._buffers()),
            "rows_dropped": self._rows_dropped,
        }

    def _trim_buffers(self):
        """Drop the oldest rows of any buffer over MAX_BUFFERED_ROWS."""
        for buf in self._buffers():
            excess = len(buf) - MAX_BUFFERED_ROWS
            if excess <= 0:
                continue
            if isinstance(buf, dict):
                for key in list(islice(buf, excess)):
                    del buf[key]
            else:
                del buf[:excess]
            self._rows_dropped += excess

    def _try_flush(self):
        """Flush from the ingest path: never raises, and backs off after a
        failure, because each attempt can block for the whole busy_timeout."""
        if time.monotonic() < self._retry_at:
            self._trim_buffers()
            return
        try:
            self.flush()
        except Exception:
            pass  # logged by flush(); the rows stay buffered for the next try

    def flush(self):
        """Write all buffered rows in a single transaction.

        On failure the rows stay buffered and the error is raised.
        """
        if not any(self._buffers()):
            return
        try:
            refused = self._write_buffers()
        except Exception as e:
            delay = min(MAX_RETRY_DELAY_S, 2 ** min(self._flush_failures, 10))
            self._flush_failures += 1
            self._retry_at = time.monotonic() + delay
            self._trim_buffers()
            health = self.write_health()
            print(f"[db] flush failed ({self._flush_failures} in a row), "
                  f"retrying in {delay}s: {e!r}; "
                  f"{health['rows_buffered']:,} rows buffered, "
                  f"{health['rows_dropped']:,} dropped since start", flush=True)
            raise
        self._rows_dropped += refused
        if self._flush_failures:
            print(f"[db] flush succeeded after {self._flush_failures} failures; "
                  f"{self._rows_dropped:,} rows dropped since start", flush=True)
        self._flush_failures = 0
        self._retry_at = 0.0

    def _insert_rows(self, sql, rows):
        """Insert rows, skipping any that SQLite refuses for its content.

        Without this, one such row would fail its whole batch on every retry.
        Returns the number of rows skipped.
        """
        self.conn.execute("SAVEPOINT batch")
        refused = 0
        try:
            self.conn.executemany(sql, rows)
        except _ROW_ERRORS:
            self.conn.execute("ROLLBACK TO batch")
            for row in rows:
                try:
                    self.conn.execute(sql, row)
                except _ROW_ERRORS as e:
                    if not refused:
                        print(f"[db] skipping a row SQLite refuses: {e!r}", flush=True)
                    refused += 1
        self.conn.execute("RELEASE batch")
        return refused

    def _begin(self):
        if self.conn.in_transaction:
            # Left by a ROLLBACK that itself failed; BEGIN would fail forever.
            self.conn.execute("ROLLBACK")
        self.conn.execute("BEGIN")

    def _write_buffers(self):
        """Write and then clear the buffers. Returns the number of rows skipped."""
        refused = 0
        self._begin()
        try:
            if self._event_buf:
                refused += self._insert_rows(
                    "INSERT INTO events (timestamp_ns, event_type, peer_id, tx_id, contract_key, data) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    self._event_buf,
                )

            if self._tx_buf:
                refused += self._insert_rows(
                    "INSERT OR REPLACE INTO transactions "
                    "(tx_id, op, contract_key, contract_short, start_ns, end_ns, "
                    "tx_shape, outcome, duration_ms, event_count) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    list(self._tx_buf.values()),
                )

            if self._getterm_buf:
                refused += self._insert_rows(
                    "INSERT INTO get_terminals (timestamp_ns, tx_id, peer_id, "
                    "contract_key, outcome, is_sub_op, attempts, hop_count, elapsed_ms) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    self._getterm_buf,
                )

            if self._reach_ok_buf:
                self.conn.executemany(
                    "INSERT INTO contract_reachability "
                    "(contract_key, first_ok_ns, last_ok_ns, ok_count) "
                    "VALUES (?, ?, ?, 1) "
                    "ON CONFLICT(contract_key) DO UPDATE SET "
                    "first_ok_ns = MIN(first_ok_ns, excluded.first_ok_ns), "
                    "first_nf_after_ok_ns = CASE "
                    "  WHEN excluded.last_ok_ns >= COALESCE(last_nf_after_ok_ns, 0) THEN NULL "
                    "  WHEN first_nf_after_ok_ns IS NOT NULL "
                    "       AND excluded.last_ok_ns >= first_nf_after_ok_ns THEN NULL "
                    "  ELSE first_nf_after_ok_ns "
                    "END, "
                    "last_nf_after_ok_ns = CASE "
                    "  WHEN excluded.last_ok_ns >= COALESCE(last_nf_after_ok_ns, 0) THEN NULL "
                    "  ELSE last_nf_after_ok_ns "
                    "END, "
                    "nf_after_ok_count = CASE "
                    "  WHEN excluded.last_ok_ns >= COALESCE(last_nf_after_ok_ns, 0) THEN 0 "
                    "  ELSE nf_after_ok_count "
                    "END, "
                    "last_ok_ns = MAX(last_ok_ns, excluded.last_ok_ns), "
                    "ok_count = ok_count + 1",
                    [(ck, ts, ts) for ck, ts in self._reach_ok_buf],
                )

            # Classify any cached unmatched NFs against the FINAL post-batch
            # last_ok_ns in SQLite so multiple delayed OKs in one batch can
            # never misclassify a compressed [min, max] range.
            replayed_nf_items = []
            replayed_unmatched_keys = []
            if self._reach_ok_buf and self._recent_unmatched_nf:
                now_ns_flush = int(time.time() * 1_000_000_000)
                seen_ok_keys = set()
                for ck, _ in self._reach_ok_buf:
                    if ck in seen_ok_keys:
                        continue
                    seen_ok_keys.add(ck)
                    pending = self._recent_unmatched_nf.get(ck)
                    if pending is None:
                        continue
                    replayed_unmatched_keys.append(ck)
                    min_nf_ts, max_nf_ts, seen_at, nf_cnt = pending
                    if now_ns_flush - seen_at > UNMATCHED_NF_TTL_NS:
                        continue
                    ok_row = self.conn.execute(
                        "SELECT last_ok_ns FROM contract_reachability WHERE contract_key = ?",
                        (ck,),
                    ).fetchone()
                    if ok_row is None:
                        continue
                    final_ok_ns = ok_row[0]
                    if max_nf_ts <= final_ok_ns:
                        continue
                    if min_nf_ts > final_ok_ns:
                        replayed_nf_items.append((ck, min_nf_ts, 1))
                        if max_nf_ts != min_nf_ts:
                            replayed_nf_items.append((ck, max_nf_ts, 1))
                    elif nf_cnt <= 2:
                        # No intermediate timestamps were compressed between min and max.
                        replayed_nf_items.append((ck, max_nf_ts, 1))
                    else:
                        # Straddling range with compressed intermediates: preserve
                        # missing_now via max_nf_ts, leave first_nf unknown (NULL).
                        replayed_nf_items.append((ck, max_nf_ts, 0))

            unmatched_in_batch = []
            all_nf_items = (
                list(self._reach_nf_buf) + replayed_nf_items
                if replayed_nf_items else self._reach_nf_buf
            )
            if all_nf_items:
                for ck, ts, known_first in all_nf_items:
                    cur = self.conn.execute(
                        "UPDATE contract_reachability SET "
                        "first_nf_after_ok_ns = CASE "
                        "  WHEN ? = 0 THEN NULL "
                        "  WHEN last_nf_after_ok_ns IS NULL THEN ? "
                        "  WHEN first_nf_after_ok_ns IS NULL THEN NULL "
                        "  ELSE MIN(first_nf_after_ok_ns, ?) "
                        "END, "
                        "last_nf_after_ok_ns = MAX(COALESCE(last_nf_after_ok_ns, 0), ?), "
                        "nf_after_ok_count = nf_after_ok_count + 1 "
                        "WHERE contract_key = ? AND ? > last_ok_ns",
                        (known_first, ts, ts, ts, ck, ts),
                    )
                    if cur.rowcount == 0:
                        unmatched_in_batch.append((ck, ts))

            if self._txe_buf:
                refused += self._insert_rows(
                    "INSERT INTO tx_events (tx_id, timestamp_ns, event_type, peer_id) "
                    "VALUES (?, ?, ?, ?)",
                    self._txe_buf,
                )

            if self._flow_buf:
                refused += self._insert_rows(
                    "INSERT INTO flows (timestamp_ns, from_peer, to_peer, event_type, tx_id) "
                    "VALUES (?, ?, ?, ?, ?)",
                    self._flow_buf,
                )

            for sql, params in self._stmt_buf:
                refused += self._insert_rows(sql, [params])

            self.conn.execute("COMMIT")
            # Pop replayed unmatched keys and record newly unmatched NFs ONLY
            # after COMMIT succeeds so rollbacks never lose cached state.
            for ck in replayed_unmatched_keys:
                self._recent_unmatched_nf.pop(ck, None)
            if unmatched_in_batch:
                now_ns = int(time.time() * 1_000_000_000)
                for ck, ts in unmatched_in_batch:
                    entry = self._recent_unmatched_nf.pop(ck, None)
                    if entry is not None and now_ns - entry[2] <= UNMATCHED_NF_TTL_NS:
                        self._recent_unmatched_nf[ck] = [
                            min(entry[0], ts), max(entry[1], ts), now_ns, entry[3] + 1,
                        ]
                    else:
                        if len(self._recent_unmatched_nf) >= MAX_UNMATCHED_NF_ENTRIES:
                            self._recent_unmatched_nf.pop(
                                next(iter(self._recent_unmatched_nf))
                            )
                        self._recent_unmatched_nf[ck] = [ts, ts, now_ns, 1]
            # Clear buffers only after COMMIT succeeds so a rolled-back batch is not lost.
            for buf in self._buffers():
                buf.clear()
            return refused
        except Exception:
            try:
                self.conn.execute("ROLLBACK")
            except Exception:
                pass
            raise

    # ---- Read path ----

    def get_recent_events(self, limit=20000):
        """Get the most recent events as dicts."""
        cur = self.conn.execute(
            "SELECT data FROM events WHERE timestamp_ns <= ? "
            "ORDER BY timestamp_ns DESC LIMIT ?",
            (future_limit_ns(), limit),
        )
        rows = cur.fetchall()
        # Reverse so oldest-first (clients expect chronological order)
        return [orjson.loads(row[0]) for row in reversed(rows)]

    def get_sampled_events(self, limit=10000):
        """Get events sampled evenly across the full time range.
        Returns up to `limit` events spread across all available history,
        ensuring good timeline coverage rather than just the last few seconds."""
        start_ns, end_ns = self.get_time_range()
        if not start_ns or not end_ns or start_ns >= end_ns:
            return self.get_recent_events(limit)

        # get_time_range() already excludes rows dated past future_limit_ns().
        total = self.event_count()
        if total <= limit:
            cur = self.conn.execute(
                "SELECT data FROM events WHERE timestamp_ns <= ? ORDER BY timestamp_ns",
                (future_limit_ns(),),
            )
            return [orjson.loads(row[0]) for row in cur.fetchall()]

        # Time-grid seek sampling (two-phase for the large events table):
        # Phase 1: for each of `limit` evenly-spaced target timestamps, index-seek
        # to the nearest event and collect rowids (index-only scan, no data column).
        # Phase 2: batch-fetch full rows by sorted primary key for sequential I/O.
        # Previous bucketing (LIMIT N per bucket) clustered events at bucket starts.
        range_ns = end_ns - start_ns
        step_ns = max(1, range_ns // limit)
        rowids = []
        seen = set()
        for i in range(limit):
            target_ns = start_ns + i * step_ns + step_ns // 2
            row = self.conn.execute(
                "SELECT id FROM events WHERE timestamp_ns >= ? "
                "ORDER BY timestamp_ns LIMIT 1",
                (target_ns,),
            ).fetchone()
            if row and row[0] not in seen:
                rowids.append(row[0])
                seen.add(row[0])

        if not rowids:
            return []

        rowids.sort()
        results = []
        for i in range(0, len(rowids), 500):
            chunk = rowids[i:i + 500]
            ph = ",".join("?" * len(chunk))
            cur = self.conn.execute(
                f"SELECT data FROM events WHERE id IN ({ph}) ORDER BY timestamp_ns",
                chunk,
            )
            for row in cur.fetchall():
                results.append(orjson.loads(row[0]))
        return results

    def get_time_range(self):
        """Get (min_timestamp, max_timestamp) from events table.
        Uses two ORDER BY LIMIT 1 queries that leverage idx_events_ts index."""
        limit = future_limit_ns()
        row = self.conn.execute(
            "SELECT timestamp_ns FROM events WHERE timestamp_ns <= ? "
            "ORDER BY timestamp_ns ASC LIMIT 1",
            (limit,),
        ).fetchone()
        min_ts = row[0] if row else 0
        row = self.conn.execute(
            "SELECT timestamp_ns FROM events WHERE timestamp_ns <= ? "
            "ORDER BY timestamp_ns DESC LIMIT 1",
            (limit,),
        ).fetchone()
        max_ts = row[0] if row else 0
        return (min_ts, max_ts)

    def get_recent_transactions(self, limit=2000, ops=None):
        """Get recent transactions with their events.
        Uses a single JOIN query instead of N+1 individual queries."""
        if ops:
            placeholders = ",".join("?" for _ in ops)
            cur = self.conn.execute(
                f"SELECT t.tx_id, t.op, t.contract_key, t.contract_short, t.start_ns, "
                f"t.end_ns, t.tx_shape, t.duration_ms, t.event_count, t.outcome "
                f"FROM transactions t WHERE t.op IN ({placeholders}) "
                f"AND t.start_ns <= ? ORDER BY t.start_ns DESC LIMIT ?",
                (*ops, future_limit_ns(), limit),
            )
        else:
            cur = self.conn.execute(
                "SELECT tx_id, op, contract_key, contract_short, start_ns, end_ns, "
                "tx_shape, duration_ms, event_count, outcome "
                "FROM transactions WHERE start_ns <= ? "
                "ORDER BY start_ns DESC LIMIT ?",
                (future_limit_ns(), limit),
            )
        tx_rows = cur.fetchall()
        if not tx_rows:
            return []

        # Collect all tx_ids and fetch their events in one query
        tx_ids = [row[0] for row in tx_rows]
        placeholders = ",".join("?" for _ in tx_ids)
        ecur = self.conn.execute(
            f"SELECT tx_id, timestamp_ns, event_type, peer_id FROM tx_events "
            f"WHERE tx_id IN ({placeholders}) ORDER BY timestamp_ns",
            tx_ids,
        )
        # Group events by tx_id
        tx_events = {}
        for e in ecur.fetchall():
            tx_events.setdefault(e[0], []).append(
                {"timestamp": e[1], "event_type": e[2], "peer_id": e[3]}
            )

        result = []
        for row in reversed(tx_rows):  # oldest-first
            tx_id = row[0]
            events = tx_events.get(tx_id, [])
            result.append({
                "tx_id": tx_id,
                "op": row[1],
                "contract": row[3],  # short form
                "contract_full": row[2],
                "start_ns": row[4],
                "end_ns": row[5] or row[4],
                "duration_ms": row[7],
                "tx_shape": row[6],
                "outcome": row[9],
                "event_count": len(events),
                "events": events,
            })
        return result

    # `attempts` classification, shared by the SQL below and by ws_server's live
    # path so a restart cannot reclassify history. See ROUTE_CLASS_SQL.
    ROUTE_LOCAL = "local"      # attempts == 0: answered from the local store
    ROUTE_NETWORK = "network"  # attempts >= 1: at least one GET was sent
    ROUTE_UNKNOWN = "unknown"  # attempts absent: which one is unmeasured

    # attempts is the core's own split (GetEvent::ClientTerminal): "`1` means the
    # first peer answered; `0` is the convention for a LOCAL-cache hit that never
    # routed to the network ... letting analysts split 'all client GET successes'
    # (attempts >= 0) from 'network GET findability' (attempts >= 1)".
    #
    # WHY NOT hop_count. freenet-core itself stopped splitting on `attempts` in
    # #4852 P2: `summarize_client_get_outcomes` (core `tracing.rs`) now splits on
    # `hop_count >= 1`, because a loopback `LocalCompletion` bumps `requests_sent`
    # (so attempts >= 1) with no network round-trip and would be over-counted as a
    # network success. The doc comment quoted above predates that and was never
    # updated, so it still recommends the split core abandoned. Both facts are
    # real. We still use `attempts` here, for two measured reasons:
    #
    #   1. hop_count is not populated in this telemetry. Over ~24h of direct
    #      GETs: 224,736 NULL, 242 zero, 2 non-zero. Splitting on `hop_count >= 1`
    #      would report 2 network GETs out of 225k. It is unusable as a splitter,
    #      whatever its semantics.
    #   2. The loopback contamination that motivated core's switch is absent from
    #      this data, and latency proves it. A LocalCompletion has no network
    #      round-trip, so it must be ~0 ms. The populations separate with an EMPTY
    #      band between them: attempts=0 tops out at 15 ms (213,461 of 213,744
    #      under 1 ms), and attempts>=1 successes start at 60 ms — zero rows below
    #      50 ms, zero rows in between. If loopbacks were landing in attempts>=1
    #      they would show up as ~0 ms successes there. There are none.
    #
    # That same separation also rules out a version-skew reading: a release that
    # emitted attempts=0 for a GET that really routed would appear as a slow
    # attempts=0 row, and there are none.
    #
    # If hop_count ever starts being populated, prefer it — it is the more direct
    # signal and core's reasoning is sound. Re-check the latency separation first.
    ROUTE_CLASS_SQL = (
        "CASE WHEN attempts IS NULL THEN 'unknown' "
        "WHEN attempts = 0 THEN 'local' ELSE 'network' END"
    )

    @staticmethod
    def route_class(attempts):
        """Classify one terminal's `attempts` the way ROUTE_CLASS_SQL does.

        The live counter path and the post-restart rebuild MUST agree, so both
        go through this rather than each writing its own comparison.
        """
        if attempts is None:
            return TelemetryDB.ROUTE_UNKNOWN
        return TelemetryDB.ROUTE_LOCAL if attempts == 0 else TelemetryDB.ROUTE_NETWORK

    def get_terminal_buckets(self, since_ns, bucket_ns, until_ns=None):
        """Aggregate client-facing GET outcomes into time buckets.

        Returns rows of
        (bucket_ts, outcome, is_sub_op, route_class, count, mean elapsed_ms).

        `route_class` splits local-store hits from network-routed GETs and is
        NOT optional detail: a local hit never leaves the machine and therefore
        cannot fail, so blending the two produces a success rate whose
        denominator is ~95% cases with no failure mode. Through 2026-08-08 that
        blend read ~95% while network-routed GET success was 8.5%.

        The mean elapsed_ms is not currently consumed — get_terminal reports
        elapsed_ms=0 on ~99.5% of successful direct GETs, so latency comes from
        the get_request -> get_success delta instead.
        Reads the small get_terminals projection rather than the events table,
        which has no event_type index and is hundreds of GB.

        `until_ns`, when given, excludes rows with a bogus future timestamp
        (e.g. sim/CI telemetry hitting this same prod endpoint) — one such
        row is enough to stretch the metrics chart's time axis across months.
        """
        select = (
            f"SELECT (timestamp_ns / {int(bucket_ns)}) * {int(bucket_ns)} AS bucket, "
            f"outcome, is_sub_op, {self.ROUTE_CLASS_SQL} AS route_class, "
            "COUNT(*), AVG(elapsed_ms) FROM get_terminals "
        )
        group = " GROUP BY bucket, outcome, is_sub_op, route_class ORDER BY bucket"
        if until_ns is None:
            return self.conn.execute(
                select + "WHERE timestamp_ns > ?" + group, (since_ns,),
            ).fetchall()
        return self.conn.execute(
            select + "WHERE timestamp_ns > ? AND timestamp_ns <= ?" + group,
            (since_ns, until_ns),
        ).fetchall()

    def get_events_for_range(self, start_ns, end_ns, contract_key=None, peer_id=None):
        """Get events for particle animation, with per-type budgets.
        Returns a mix of 'hop' particles (peer-to-peer travel) and 'pulse'
        particles (single-peer glow). Uses tx_events for hop reconstruction."""
        if not self.conn:
            return []

        range_ns = end_ns - start_ns
        if range_ns <= 0:
            return []

        # Per-type budgets — proportional to visual importance, not raw count
        TYPE_BUDGETS = {
            'connect': {
                'types': ('connected',),
                'limit': 2000,
            },
            'get': {
                'types': ('get_request', 'get_success', 'get_not_found', 'get_failure'),
                'limit': 5000,
            },
            'subscribe': {
                'types': ('subscribe_request', 'subscribe_success', 'subscribe_not_found'),
                'limit': 5000,
            },
            'update': {
                'types': ('update_request', 'update_success', 'update_failure'),
                'limit': 5000,
            },
            'broadcast': {
                'types': ('update_broadcast_received', 'update_broadcast_applied',
                          'broadcast_emitted', 'update_broadcast_emitted', 'broadcast_applied'),
                'limit': 3000,
            },
            'put': {
                'types': ('put_request', 'put_success'),
                'limit': 2000,
            },
        }

        # Collect events from tx_events with per-type budgets
        # Format: (timestamp_ns, event_type, peer_id, tx_id, from_peer_or_None, to_peer_or_None)
        all_events = []

        for group_name, group in TYPE_BUDGETS.items():
            # Skip connect when filtering by contract — connect events don't have contract keys
            if group_name == 'connect' and contract_key:
                continue

            types = group['types']
            budget = group['limit']
            ph = ",".join("?" * len(types))

            # For broadcast events, query events table to get from_peer/to_peer from data JSON
            use_events_table = (group_name == 'broadcast')
            # When filtering by contract/peer, skip bucketing — result set is naturally
            # small, so one query per event-type group is faster than 50 bucketed queries
            # (which each scan the type-ts index even for buckets with no matches).
            filtered = bool(contract_key or peer_id)

            if use_events_table:
                # Query events table with data JSON for broadcast src/dest
                base_sql = (f"SELECT timestamp_ns, event_type, peer_id, tx_id, data "
                            f"FROM events WHERE event_type IN ({ph}) "
                            f"AND timestamp_ns BETWEEN ? AND ?")
                base_params = list(types) + [start_ns, end_ns]
                if contract_key:
                    base_sql += " AND contract_key = ?"
                    base_params.append(contract_key)
                elif peer_id:
                    base_sql += " AND peer_id = ?"
                    base_params.append(peer_id)

                def _append_broadcast_row(row):
                    from_peer, to_peer = None, None
                    if row[4]:
                        try:
                            d = orjson.loads(row[4])
                            fp = d.get("from_peer")
                            tp = d.get("to_peer")
                            pid = d.get("peer_id")
                            if fp and tp:
                                from_peer, to_peer = fp, tp
                            elif tp and pid and tp != pid:
                                from_peer, to_peer = tp, pid
                        except Exception:
                            pass
                    all_events.append((row[0], row[1], row[2], row[3], from_peer, to_peer))

                def _collect_broadcast(cur):
                    for row in cur.fetchall():
                        _append_broadcast_row(row)

                if filtered:
                    # Fetch up to 4x budget then sample uniformly across time
                    # so particles span the full range instead of clustering.
                    hard_cap = budget * 4
                    sql = base_sql + f" ORDER BY timestamp_ns LIMIT {hard_cap}"
                    rows = self.conn.execute(sql, base_params).fetchall()
                    if len(rows) > budget:
                        step = len(rows) / budget
                        rows = [rows[int(i * step)] for i in range(budget)]
                    for row in rows:
                        _append_broadcast_row(row)
                else:
                    # Time-grid seek sampling: one index-seek per target timestamp.
                    # Gives truly uniform distribution (no bucket-start clustering).
                    seek_sql = (f"SELECT timestamp_ns, event_type, peer_id, tx_id, data "
                                f"FROM events WHERE event_type IN ({ph}) "
                                f"AND timestamp_ns >= ? ORDER BY timestamp_ns LIMIT 1")
                    step_ns = max(1, range_ns // budget)
                    seen_keys = set()
                    for i in range(budget):
                        target = start_ns + i * step_ns + step_ns // 2
                        row = self.conn.execute(
                            seek_sql, (*types, target)
                        ).fetchone()
                        if not row or row[0] > end_ns:
                            continue
                        key = (row[0], row[2])
                        if key in seen_keys:
                            continue
                        seen_keys.add(key)
                        _append_broadcast_row(row)
                continue

            if filtered:
                # Single query per event-type group over the full range.
                # Fetch with a hard cap (4x budget) then sample uniformly across
                # time so particles are distributed across the timeline instead
                # of clustering at the start. The indexes make the full fetch
                # cheap even when we don't need all of it.
                hard_cap = budget * 4
                if contract_key:
                    sql = (f"SELECT te.timestamp_ns, te.event_type, te.peer_id, te.tx_id "
                           f"FROM tx_events te JOIN transactions t ON te.tx_id = t.tx_id "
                           f"WHERE te.event_type IN ({ph}) AND te.timestamp_ns BETWEEN ? AND ? "
                           f"AND t.contract_key = ? ORDER BY te.timestamp_ns LIMIT {hard_cap}")
                    params = list(types) + [start_ns, end_ns, contract_key]
                else:  # peer_id
                    sql = (f"SELECT timestamp_ns, event_type, peer_id, tx_id "
                           f"FROM tx_events WHERE event_type IN ({ph}) "
                           f"AND timestamp_ns BETWEEN ? AND ? AND peer_id = ? "
                           f"ORDER BY timestamp_ns LIMIT {hard_cap}")
                    params = list(types) + [start_ns, end_ns, peer_id]
                rows = self.conn.execute(sql, params).fetchall()
                # Uniform sample: if we got more than budget rows, pick every
                # Nth row so the remaining events span the full time range.
                if len(rows) > budget:
                    step = len(rows) / budget
                    rows = [rows[int(i * step)] for i in range(budget)]
                for row in rows:
                    all_events.append((row[0], row[1], row[2], row[3], None, None))
                continue

            # Unfiltered: time-grid seek sampling for uniform distribution.
            # One index-seek per target timestamp using idx_txe_type_ts.
            seek_sql = (f"SELECT timestamp_ns, event_type, peer_id, tx_id "
                        f"FROM tx_events WHERE event_type IN ({ph}) "
                        f"AND timestamp_ns >= ? ORDER BY timestamp_ns LIMIT 1")
            step_ns = max(1, range_ns // budget)
            seen_keys = set()
            for i in range(budget):
                target = start_ns + i * step_ns + step_ns // 2
                row = self.conn.execute(seek_sql, (*types, target)).fetchone()
                if not row or row[0] > end_ns:
                    continue
                key = (row[0], row[2])
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                all_events.append((row[0], row[1], row[2], row[3], None, None))

        if not all_events:
            return []

        # Batch lookup: tx_id → contract_key
        tx_ids = set(e[3] for e in all_events if e[3])
        tx_to_contract = {}
        if tx_ids:
            # Query in chunks to avoid too-large IN clause
            tx_list = list(tx_ids)
            for i in range(0, len(tx_list), 500):
                chunk = tx_list[i:i+500]
                ph_chunk = ",".join("?" * len(chunk))
                cur = self.conn.execute(
                    f"SELECT tx_id, contract_key FROM transactions WHERE tx_id IN ({ph_chunk}) AND contract_key IS NOT NULL",
                    chunk)
                for row in cur.fetchall():
                    tx_to_contract[row[0]] = row[1]

        # Group by tx_id for hop reconstruction
        by_tx = {}
        no_tx = []
        for event_tuple in all_events:
            ts, et, pid, txid = event_tuple[0], event_tuple[1], event_tuple[2], event_tuple[3]
            from_peer = event_tuple[4] if len(event_tuple) > 4 else None
            to_peer = event_tuple[5] if len(event_tuple) > 5 else None

            # If we have explicit from/to peers (broadcast events), emit hop directly
            if from_peer and to_peer and from_peer != to_peer:
                no_tx.append((ts, et, pid, txid, from_peer, to_peer))
            elif txid:
                if txid not in by_tx:
                    by_tx[txid] = []
                by_tx[txid].append((ts, et, pid))
            else:
                no_tx.append((ts, et, pid, txid, None, None))

        particles = []

        # Reconstruct hops from tx groups (consecutive events on different peers)
        MAX_HOPS_PER_TX = 8
        for txid, events in by_tx.items():
            events.sort(key=lambda e: e[0])
            hops_emitted = 0
            prev_pulse_peer = None
            ck = tx_to_contract.get(txid)

            for j in range(len(events)):
                ts, et, pid = events[j]
                if j > 0 and hops_emitted < MAX_HOPS_PER_TX:
                    ts_prev, _et_prev, pid_prev = events[j - 1]
                    if pid and pid_prev and pid != pid_prev:
                        p = {
                            "type": "hop",
                            "timestamp_ns": (ts_prev + ts) // 2,
                            "fromPeer": pid_prev,
                            "toPeer": pid,
                            "eventType": et,
                            "txId": txid,
                            "offsetMs": ((ts_prev + ts) // 2 - start_ns) / 1_000_000,
                        }
                        if ck:
                            p["contractKey"] = ck
                        particles.append(p)
                        hops_emitted += 1
                        prev_pulse_peer = pid
                        continue

                # Single-peer event or no hop detected — emit pulse
                if pid and pid != prev_pulse_peer:
                    p = {
                        "type": "pulse",
                        "timestamp_ns": ts,
                        "peer": pid,
                        "eventType": et,
                        "txId": txid,
                        "offsetMs": (ts - start_ns) / 1_000_000,
                    }
                    if ck:
                        p["contractKey"] = ck
                    particles.append(p)
                    prev_pulse_peer = pid

        # Events with explicit from/to or without tx_id
        for event_tuple in no_tx:
            ts, et, pid, txid = event_tuple[0], event_tuple[1], event_tuple[2], event_tuple[3]
            from_peer = event_tuple[4] if len(event_tuple) > 4 else None
            to_peer = event_tuple[5] if len(event_tuple) > 5 else None
            ck = tx_to_contract.get(txid) if txid else None

            if from_peer and to_peer and from_peer != to_peer:
                p = {
                    "type": "hop",
                    "timestamp_ns": ts,
                    "fromPeer": from_peer,
                    "toPeer": to_peer,
                    "eventType": et,
                    "txId": txid,
                    "offsetMs": (ts - start_ns) / 1_000_000,
                }
                if ck:
                    p["contractKey"] = ck
                particles.append(p)
            elif pid:
                p = {
                    "type": "pulse",
                    "timestamp_ns": ts,
                    "peer": pid,
                    "eventType": et,
                    "offsetMs": (ts - start_ns) / 1_000_000,
                }
                if ck:
                    p["contractKey"] = ck
                particles.append(p)

        return particles

    def get_flows_for_range(self, start_ns, end_ns, contract_key=None, peer_id=None, limit=None):
        """Get pre-computed flows for a time range.
        When filtered by contract or peer, returns all flows via single query.
        When unfiltered, samples across time buckets to limit volume."""
        is_filtered = bool(contract_key or peer_id)
        if limit is None:
            limit = 50000 if is_filtered else 10000

        range_ns = end_ns - start_ns
        if range_ns <= 0:
            return []

        # Only include interesting event types (positive filter uses idx_flows_type_ts efficiently)
        INTERESTING_TYPES = (
            'get_request', 'get_success', 'get_not_found', 'get_failure',
            'put_request', 'put_success',
            'subscribe_request', 'subscribe_success', 'subscribe_not_found',
            'update_request', 'update_success', 'update_failure',
            'update_broadcast_received', 'update_broadcast_applied',
            'broadcast_emitted', 'update_broadcast_emitted', 'broadcast_applied',
        )
        # Connect events get a separate small budget so they don't overwhelm
        CONNECT_TYPES = ('connected',)
        CONNECT_LIMIT = 500  # sparse sample of connect events
        interesting_filter = " AND event_type IN ({})".format(",".join("?" * len(INTERESTING_TYPES)))

        where = "timestamp_ns BETWEEN ? AND ?"
        params = [start_ns, end_ns]
        table = "flows"
        select_cols = "timestamp_ns, from_peer, to_peer, event_type, tx_id"

        if contract_key:
            table = "flows f JOIN transactions t ON f.tx_id = t.tx_id"
            select_cols = "f.timestamp_ns, f.from_peer, f.to_peer, f.event_type, f.tx_id"
            where = "f.timestamp_ns BETWEEN ? AND ? AND t.contract_key = ?"
            params = [start_ns, end_ns, contract_key]
            if peer_id:
                where += " AND (f.from_peer = ? OR f.to_peer = ?)"
                params.extend([peer_id, peer_id])
        elif peer_id:
            where += " AND (from_peer = ? OR to_peer = ?)"
            params.extend([peer_id, peer_id])

        def row_to_flow(row):
            return {
                "timestamp_ns": row[0],
                "fromPeer": row[1],
                "toPeer": row[2],
                "eventType": row[3],
                "txId": row[4],
                "offsetMs": (row[0] - start_ns) / 1_000_000,
            }

        if is_filtered:
            # Single query — relies on idx_tx_contract and idx_flows_tx indexes
            sql = f"SELECT {select_cols} FROM {table} WHERE {where} ORDER BY timestamp_ns LIMIT {limit}"
            cur = self.conn.execute(sql, params)
            return [row_to_flow(row) for row in cur.fetchall()]

        # Send ALL non-connect interesting flows (~53k, ~6MB) — no sampling.
        # Connect events get a sparse sample (500) since there are 30M+ of them.
        NON_CONNECT_TYPES = (
            'get_request', 'get_success', 'get_not_found', 'get_failure',
            'put_request', 'put_success',
            'subscribe_request', 'subscribe_success', 'subscribe_not_found',
            'update_request', 'update_success', 'update_failure',
            'update_broadcast_received', 'update_broadcast_applied',
            'broadcast_emitted', 'update_broadcast_emitted', 'broadcast_applied',
        )
        nc_filter = " AND event_type IN ({})".format(",".join("?" * len(NON_CONNECT_TYPES)))
        sql = f"SELECT {select_cols} FROM {table} WHERE {where}{nc_filter} ORDER BY timestamp_ns"
        cur = self.conn.execute(sql, params + list(NON_CONNECT_TYPES))
        all_flows = [row_to_flow(row) for row in cur.fetchall()]

        # Add sparse sample of connect events
        CONNECT_LIMIT = 500
        conn_filter = " AND event_type = 'connected'"
        num_buckets = 50
        bucket_ns = range_ns // num_buckets
        conn_per_bucket = max(1, CONNECT_LIMIT // num_buckets)
        conn_count = 0
        for b in range(num_buckets):
            bs = start_ns + b * bucket_ns
            be = bs + bucket_ns
            bp = list(params)
            bp[0] = bs
            bp[1] = be
            sql = f"SELECT {select_cols} FROM {table} WHERE {where}{conn_filter} ORDER BY timestamp_ns LIMIT {conn_per_bucket}"
            cur = self.conn.execute(sql, bp)
            for row in cur.fetchall():
                all_flows.append(row_to_flow(row))
                conn_count += 1
            if conn_count >= CONNECT_LIMIT:
                break

        return all_flows

    # ---- Contract reconstruction ----

    def get_active_contracts(self, since_ns=None):
        """Get contracts with recent activity for rebuilding in-memory state.
        Returns {contract_key: {subscribers: set(peer_id), peer_count: int}}
        from transactions and tx_events tables."""
        if not self.conn:
            return {}

        if since_ns is None:
            # Default: the 7 days before the newest plausible event
            row = self.conn.execute(
                "SELECT timestamp_ns FROM events WHERE timestamp_ns <= ? "
                "ORDER BY timestamp_ns DESC LIMIT 1",
                (future_limit_ns(),),
            ).fetchone()
            if not row:
                return {}
            since_ns = row[0] - 7 * 24 * 3600 * 1_000_000_000

        # Find contracts with recent transactions
        cur = self.conn.execute(
            "SELECT DISTINCT contract_key FROM transactions "
            "WHERE contract_key IS NOT NULL AND start_ns > ?",
            (since_ns,)
        )
        contract_keys = [row[0] for row in cur.fetchall()]
        if not contract_keys:
            return {}

        result = {}
        for ck in contract_keys:
            # Get distinct peer_ids involved with this contract
            cur = self.conn.execute(
                "SELECT DISTINCT te.peer_id FROM tx_events te "
                "JOIN transactions t ON te.tx_id = t.tx_id "
                "WHERE t.contract_key = ? AND te.timestamp_ns > ? "
                "AND te.peer_id IS NOT NULL",
                (ck, since_ns)
            )
            peers = set(row[0] for row in cur.fetchall() if row[0])
            if peers:
                result[ck] = {"subscribers": peers, "peer_count": len(peers)}

        return result

    # ---- Metadata ----

    def get_meta(self, key, default=None):
        cur = self.conn.execute("SELECT value FROM meta WHERE key = ?", (key,))
        row = cur.fetchone()
        return row[0] if row else default

    def set_meta(self, key, value):
        """Write metadata. Uses its own transaction to avoid interfering
        with any buffered write transaction."""
        self.conn.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
            (key, str(value)),
        )

    def set_metas(self, values):
        """Write several metadata values, all or none of them."""
        self._begin()
        try:
            for key, value in values.items():
                self.set_meta(key, value)
            self.conn.execute("COMMIT")
        except Exception:
            try:
                self.conn.execute("ROLLBACK")
            except Exception:
                pass
            raise

    def _write_now(self, sql, params):
        """Write one row at once, or keep it for the next flush if that fails."""
        self._stmt_buf.append((sql, params))
        self._try_flush()

    def set_meta_or_retry(self, key, value):
        """set_meta for a value taken from the log, which must not be lost."""
        self._write_now(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
            (key, str(value)),
        )

    # ---- Network checks (freenet-core #4665) ----
    #
    # Flushed at once: a few rows a night, so batching would only add a window in
    # which a restart loses a night's verdict.

    def insert_check_run(self, body):
        if not self._enabled:
            return
        try:
            self._write_now(
                "INSERT OR REPLACE INTO check_runs (run_id, scenario, vantage, "
                "timestamp_ns, duration_ms, verdict, ops_total, ops_failed, "
                "software_version, conditions) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    body.get("run_id"),
                    body.get("scenario", "unknown"),
                    body.get("vantage", "unknown"),
                    int(body.get("timestamp") or 0),
                    body.get("duration_ms"),
                    body.get("verdict", "unknown"),
                    body.get("ops_total"),
                    body.get("ops_failed"),
                    body.get("software_version"),
                    orjson.dumps(body.get("conditions") or {}).decode(),
                ),
            )
        except Exception as e:
            print(f"[db] insert_check_run error: {e}")

    def insert_check_op(self, body):
        if not self._enabled:
            return
        try:
            self._write_now(
                "INSERT INTO check_ops (run_id, scenario, vantage, timestamp_ns, op, "
                "dimension, dimension_secs, contract_key, ok, latency_ms, bytes, "
                "error, extra) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    body.get("run_id"),
                    body.get("scenario", "unknown"),
                    body.get("vantage", "unknown"),
                    int(body.get("timestamp") or 0),
                    body.get("op", "unknown"),
                    body.get("dimension"),
                    body.get("dimension_secs"),
                    body.get("contract_key"),
                    1 if body.get("ok") else 0,
                    body.get("latency_ms"),
                    body.get("bytes"),
                    body.get("error"),
                    orjson.dumps(body.get("extra")).decode() if body.get("extra") else None,
                ),
            )
        except Exception as e:
            print(f"[db] insert_check_op error: {e}")

    def get_check_state(self, run_limit=60):
        """Everything the checks panel needs, in one round trip.

        Scenarios and dimensions are discovered from the data, never enumerated:
        a new scenario must light up the panel with no dashboard change.
        """
        if not self._enabled or not self.conn:
            return {"runs": [], "ops": [], "scenarios": []}
        try:
            run_cols = ("run_id", "scenario", "vantage", "timestamp_ns", "duration_ms",
                        "verdict", "ops_total", "ops_failed", "software_version")
            runs = [
                dict(zip(run_cols, r))
                for r in self.conn.execute(
                    f"SELECT {', '.join(run_cols)} FROM check_runs "
                    "WHERE timestamp_ns <= ? ORDER BY timestamp_ns DESC LIMIT ?",
                    (future_limit_ns(), run_limit)
                )
            ]
            op_cols = ("run_id", "scenario", "vantage", "timestamp_ns", "op", "dimension",
                       "dimension_secs", "contract_key", "ok", "latency_ms", "bytes", "error")
            if runs:
                # Match on (scenario, run_id): run ids repeat across scenarios.
                pairs = [(r["scenario"], r["run_id"]) for r in runs]
                clause = " OR ".join(["(scenario = ? AND run_id = ?)"] * len(pairs))
                params = [v for pair in pairs for v in pair]
                ops = [
                    dict(zip(op_cols, r))
                    for r in self.conn.execute(
                        f"SELECT {', '.join(op_cols)} FROM check_ops "
                        f"WHERE {clause} ORDER BY timestamp_ns", params
                    )
                ]
            else:
                ops = []
            scenarios = [r[0] for r in self.conn.execute(
                "SELECT DISTINCT scenario FROM check_runs WHERE timestamp_ns <= ? "
                "ORDER BY scenario", (future_limit_ns(),))]
            return {"runs": runs, "ops": ops, "scenarios": scenarios}
        except Exception as e:
            print(f"[db] get_check_state error: {e}")
            return {"runs": [], "ops": [], "scenarios": []}

    def get_contract_durability_summary(self, now_ns=None, window_days=14,
                                        raise_on_error=False):
        """Summarize previously-found contracts that later returned not_found.

        Only counts contracts that had at least one direct, network-routed GET
        success within ``window_days``. A contract counts as ``missing_now``
        when its latest routed not_found is strictly newer than its latest
        routed success; ``missing_after_24h_idle`` is the subset where the
        first post-success not_found occurred at least 24 hours after the last
        recorded success.
        """
        empty = {
            "window_days": window_days,
            "tracked_contracts": 0,
            "missing_now": 0,
            "missing_after_24h_idle": 0,
            "recent_disappearances": [],
        }
        if not self._enabled or self.conn is None:
            return empty
        if now_ns is None:
            now_ns = int(time.time() * 1_000_000_000)
        since_ns = now_ns - int(window_days) * 24 * 60 * 60 * 1_000_000_000
        idle_24h_ns = 24 * 60 * 60 * 1_000_000_000
        try:
            row = self.conn.execute(
                "SELECT "
                "  COUNT(*), "
                "  SUM(CASE WHEN last_nf_after_ok_ns IS NOT NULL "
                "            AND last_nf_after_ok_ns > last_ok_ns THEN 1 ELSE 0 END), "
                "  SUM(CASE WHEN last_nf_after_ok_ns IS NOT NULL "
                "            AND last_nf_after_ok_ns > last_ok_ns "
                "            AND first_nf_after_ok_ns IS NOT NULL "
                "            AND (first_nf_after_ok_ns - last_ok_ns) >= ? THEN 1 ELSE 0 END) "
                "FROM contract_reachability "
                "WHERE last_ok_ns >= ?",
                (idle_24h_ns, since_ns),
            ).fetchone()
            recent_rows = self.conn.execute(
                "SELECT contract_key, last_ok_ns, first_nf_after_ok_ns, "
                "       last_nf_after_ok_ns, nf_after_ok_count "
                "FROM contract_reachability "
                "WHERE last_ok_ns >= ? "
                "  AND last_nf_after_ok_ns IS NOT NULL "
                "  AND last_nf_after_ok_ns > last_ok_ns "
                "ORDER BY last_nf_after_ok_ns DESC LIMIT 5",
                (since_ns,),
            ).fetchall()
            recent = [
                {
                    "contract_short": (ck[:12] + "...") if len(ck) > 12 else ck,
                    "last_ok_ns": last_ok,
                    "first_nf_ns": first_nf,
                    "last_nf_ns": last_nf,
                    "nf_count": nf_cnt,
                }
                for ck, last_ok, first_nf, last_nf, nf_cnt in recent_rows
            ]
            return {
                "window_days": window_days,
                "tracked_contracts": int(row[0] or 0) if row else 0,
                "missing_now": int(row[1] or 0) if row else 0,
                "missing_after_24h_idle": int(row[2] or 0) if row else 0,
                "recent_disappearances": recent,
            }
        except Exception as e:
            print(f"[db] get_contract_durability_summary error: {e}")
            if raise_on_error:
                raise
            return empty

    # ---- Maintenance ----

    def prune(self, retention_ns=DEFAULT_RETENTION_NS,
              time_budget_s=PRUNE_TIME_BUDGET_S):
        """Remove data older than the retention period, in bounded batches.

        Rows dated more than PRUNE_MAX_FUTURE_NS ahead are removed too: they
        come from senders with wrong clocks, and no age cutoff would reach them.

        Returns the number of rows deleted. Each batch is its own transaction,
        and the total work is capped by ``time_budget_s`` — whatever is left
        over is picked up by the next call. A large backlog (after cutting
        retention, or after an outage) therefore drains over many cycles
        instead of stalling ingest inside one multi-GB DELETE.
        """
        if not self._enabled:
            return 0
        now_ns = time.time_ns()
        cutoff = now_ns - retention_ns
        future = now_ns + PRUNE_MAX_FUTURE_NS
        deadline = time.monotonic() + time_budget_s
        total = 0
        hit_budget = False
        try:
            # check_runs/check_ops are deliberately absent: their retention is
            # measured in weeks, not hours (see SCHEMA_TABLES).
            while True:
                if time.monotonic() >= deadline:
                    hit_budget = True
                    break
                deleted = 0
                self._begin()
                try:
                    # events and flows carry an index on timestamp_ns, so their
                    # subquery seeks straight to the old rows and the outer
                    # DELETE removes them by primary key. get_terminals has no
                    # such index (see SCHEMA_INDEXES) so its probe scans; that
                    # is affordable only while retention keeps the table small,
                    # and it is the cost that grows if GET volume rises.
                    for table in ("events", "flows", "get_terminals"):
                        cur = self.conn.execute(
                            PRUNE_ROW_SQL.format(table=table),
                            (cutoff, future, PRUNE_ROW_BATCH),
                        )
                        deleted += cur.rowcount
                    # tx_events has no index on timestamp_ns alone (only
                    # composites led by event_type/peer_id), so pruning it by
                    # its own timestamp would table-scan. Select the expired
                    # transactions via idx_tx_start instead and delete their
                    # tx_events by tx_id via idx_txe_txid.
                    tx_ids = [
                        row[0]
                        for row in self.conn.execute(
                            PRUNE_TX_SQL, (cutoff, future, PRUNE_TX_BATCH),
                        )
                    ]
                    if tx_ids:
                        placeholders = ",".join("?" * len(tx_ids))
                        cur = self.conn.execute(
                            f"DELETE FROM tx_events WHERE tx_id IN ({placeholders})",
                            tx_ids,
                        )
                        deleted += cur.rowcount
                        cur = self.conn.execute(
                            f"DELETE FROM transactions WHERE tx_id IN ({placeholders})",
                            tx_ids,
                        )
                        deleted += cur.rowcount
                    self.conn.execute("COMMIT")
                except Exception:
                    try:
                        self.conn.execute("ROLLBACK")
                    except Exception:
                        pass
                    raise
                total += deleted
                if deleted == 0:
                    break  # nothing outside the window remains
            # Prune multi-week contract_reachability rows outside the 24h events
            # loop, respecting the same time_budget_s ceiling so prune() never
            # stalls the event loop when a backlog exists.
            reach_cutoff = (
                int(time.time() * 1_000_000_000)
                - CONTRACT_REACHABILITY_RETENTION_NS
            )
            while not hit_budget:
                if time.monotonic() >= deadline:
                    hit_budget = True
                    break
                reach_deleted = 0
                self._begin()
                try:
                    cur = self.conn.execute(
                        "DELETE FROM contract_reachability WHERE contract_key IN ("
                        "SELECT contract_key FROM contract_reachability "
                        "WHERE last_ok_ns < ? AND COALESCE(last_nf_after_ok_ns, 0) < ? "
                        "LIMIT ?)",
                        (reach_cutoff, reach_cutoff, PRUNE_ROW_BATCH),
                    )
                    reach_deleted += cur.rowcount
                    row_count = self.conn.execute(
                        "SELECT COUNT(*) FROM contract_reachability"
                    ).fetchone()[0]
                    if row_count > MAX_CONTRACT_REACHABILITY_ROWS:
                        excess = min(row_count - MAX_CONTRACT_REACHABILITY_ROWS, PRUNE_ROW_BATCH)
                        cur = self.conn.execute(
                            "DELETE FROM contract_reachability WHERE contract_key IN ("
                            "SELECT contract_key FROM contract_reachability "
                            "ORDER BY last_ok_ns ASC LIMIT ?)",
                            (excess,),
                        )
                        reach_deleted += cur.rowcount
                    self.conn.execute("COMMIT")
                except Exception:
                    try:
                        self.conn.execute("ROLLBACK")
                    except Exception:
                        pass
                    raise
                total += reach_deleted
                if reach_deleted == 0:
                    break
            # Checkpoint and truncate the WAL so the pages freed by the DELETEs
            # above are reclaimed and the WAL file cannot grow without bound.
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except Exception as e:
            print(f"[db] prune error: {e}")
        if hit_budget:
            print(f"[db] prune: deleted {total:,} rows, backlog remains "
                  f"(hit {time_budget_s:.0f}s budget)", flush=True)
        return total

    def optimize(self):
        """Run PRAGMA optimize for query planner."""
        try:
            self.conn.execute("PRAGMA optimize")
        except Exception:
            pass

    def event_count(self):
        """Approximate event count using SQLite's internal page stats.
        Falls back to exact count for small tables."""
        try:
            # Use max rowid as approximation (fast, O(1) on index)
            cur = self.conn.execute("SELECT MAX(id) FROM events")
            row = cur.fetchone()
            return row[0] or 0
        except Exception:
            return 0

    def flow_count(self):
        try:
            cur = self.conn.execute("SELECT MAX(id) FROM flows")
            row = cur.fetchone()
            return row[0] or 0
        except Exception:
            return 0
