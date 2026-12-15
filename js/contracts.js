/**
 * Contracts module for Freenet Dashboard
 * Handles contract selection, display, and state management
 */

import { state } from './state.js';
import { hashToColor, formatRelativeTime, getContractActivity, emptyStateIcon } from './utils.js';

/**
 * Render a small SVG sparkline showing propagation timeline.
 * Timeline shows how peers accumulated over time for the current state.
 * @param {Array} timeline - Array of {t: offset_ms, peers: count}
 * @param {number} maxPeers - Maximum peer count for scaling
 * @returns {string} - SVG HTML string
 */
function renderPropagationSparkline(timeline, maxPeers) {
    if (!timeline || timeline.length === 0) return '';

    const width = 50;
    const height = 14;
    const padding = 1;

    const maxT = Math.max(timeline[timeline.length - 1].t, 1);
    const maxP = Math.max(maxPeers, 1);

    // Build step function points
    const points = timeline.map(pt => {
        const x = padding + (pt.t / maxT) * (width - 2 * padding);
        const y = height - padding - (pt.peers / maxP) * (height - 2 * padding);
        return { x, y };
    });

    // Build path for step function
    let pathD = `M ${points[0].x},${points[0].y}`;
    for (let i = 1; i < points.length; i++) {
        pathD += ` H ${points[i].x} V ${points[i].y}`;
    }
    // Extend to right edge
    const lastX = width - padding;
    pathD += ` H ${lastX}`;

    // Fill path (close to bottom)
    const fillPath = pathD + ` V ${height - padding} H ${padding} Z`;

    return `
        <svg class="sparkline-svg" viewBox="0 0 ${width} ${height}" preserveAspectRatio="none">
            <path d="${fillPath}" class="sparkline-fill"/>
            <path d="${pathD}" class="sparkline-line"/>
        </svg>
    `;
}

/**
 * Select a contract to filter events and show subscription tree
 * @param {string} contractKey - Contract key to select
 * @param {Function} updateView - Callback to refresh view
 * @param {Function} updateURL - Callback to update URL state
 */
export function selectContract(contractKey, updateView, updateURL) {
    // Toggle selection
    if (state.selectedContract === contractKey) {
        state.selectedContract = null;
    } else {
        state.selectedContract = contractKey;
    }

    renderContractsList();

    // Import updateFilterBar dynamically to avoid circular dependency
    const filterChips = document.getElementById('filter-chips');
    const noFilters = document.getElementById('no-filters');
    const clearAllBtn = document.getElementById('clear-all-btn');

    let chips = [];
    if (state.selectedPeerId) {
        chips.push(`<span class="filter-chip peer">Peer: ${state.selectedPeerId.substring(0, 12)}...<button class="filter-chip-close" onclick="clearPeerFilter()">×</button></span>`);
    }
    if (state.selectedTxId) {
        chips.push(`<span class="filter-chip tx">Tx: ${state.selectedTxId.substring(0, 8)}...<button class="filter-chip-close" onclick="clearTxFilter()">×</button></span>`);
    }
    if (state.selectedContract && state.contractData[state.selectedContract]) {
        const shortKey = state.contractData[state.selectedContract].short_key;
        chips.push(`<span class="filter-chip contract">Contract: ${shortKey}<button class="filter-chip-close" onclick="clearContractFilter()">×</button></span>`);
    }
    filterChips.innerHTML = chips.join('');
    const hasFilters = chips.length > 0 || state.filterText;
    noFilters.style.display = hasFilters ? 'none' : 'inline';
    clearAllBtn.style.display = hasFilters ? 'inline-block' : 'none';

    updateView();
    updateURL();
}

/**
 * Render the contracts list in the contracts tab
 */
export function renderContractsList() {
    const list = document.getElementById('contracts-list');
    const allContracts = Object.keys(state.contractData);

    // Filter by search text
    let filteredContracts = allContracts;
    if (state.contractSearchText) {
        const searchLower = state.contractSearchText.toLowerCase();
        filteredContracts = allContracts.filter(key =>
            key.toLowerCase().startsWith(searchLower)
        );
    }

    // Update tab count
    const countLabel = document.getElementById('contract-tab-count');
    if (filteredContracts.length === allContracts.length) {
        countLabel.textContent = allContracts.length;
    } else {
        countLabel.textContent = `${filteredContracts.length}/${allContracts.length}`;
    }

    if (filteredContracts.length === 0) {
        list.innerHTML = `
            <div class="empty-state">
                ${emptyStateIcon('<path d="M12 3l8 4.5v9L12 21l-8-4.5v-9L12 3z"/><path d="M12 12l8-4.5M12 12v9M12 12L4 7.5"/>')}
                <div>${state.contractSearchText ? 'No matching contracts' : 'No contracts tracked'}</div>
            </div>
        `;
        return;
    }

    // Sort contracts: active (has propagation or recent updates) first, then by subscriber count
    const sortedContracts = filteredContracts.sort((a, b) => {
        const aProp = state.propagationData[a];
        const bProp = state.propagationData[b];
        const aActivity = getContractActivity(a, state.allEvents);
        const bActivity = getContractActivity(b, state.allEvents);

        // Primary: has recent update activity (updates/hr > 0)
        const aActive = aActivity.recentUpdates > 0 ? 1 : 0;
        const bActive = bActivity.recentUpdates > 0 ? 1 : 0;
        if (bActive !== aActive) return bActive - aActive;

        // Secondary: propagation peer count (more peers = more interesting)
        const aPropPeers = aProp?.peer_count || 0;
        const bPropPeers = bProp?.peer_count || 0;
        if (bPropPeers !== aPropPeers) return bPropPeers - aPropPeers;

        // Tertiary: subscriber count
        const aCount = state.contractData[a]?.subscribers?.length || 0;
        const bCount = state.contractData[b]?.subscribers?.length || 0;
        return bCount - aCount;
    });

    list.innerHTML = sortedContracts.map(key => {
        const data = state.contractData[key];
        const isSelected = state.selectedContract === key;
        const peerStates = data.peer_states || [];

        // Get state info from contractStates
        const states = state.contractStates[key] || {};
        const peerStateHashes = Object.entries(states);

        // All unique hashes (for display)
        const allUniqueHashes = new Set(peerStateHashes.map(([_, s]) => s.hash));

        // For divergence WARNING: only consider it a real issue if active peers disagree
        // Filter out stale states (older than 10 minutes) - these are likely from offline peers
        const nowNs = Date.now() * 1_000_000;
        const staleThresholdNs = 10 * 60 * 1_000_000_000; // 10 minutes in nanoseconds
        const activePeerStates = peerStateHashes.filter(([_, s]) =>
            (nowNs - s.timestamp) < staleThresholdNs
        );
        const activeUniqueHashes = new Set(activePeerStates.map(([_, s]) => s.hash));
        const isDiverged = activeUniqueHashes.size > 1;

        // Use active hashes for both display and warning
        const uniqueHashes = activeUniqueHashes;
        const latestHash = peerStateHashes.length > 0
            ? peerStateHashes.sort((a, b) => b[1].timestamp - a[1].timestamp)[0][1].hash
            : null;

        // Count seeding peers
        const seedingPeers = peerStates.filter(p => p.is_seeding).length;

        // Get activity stats
        const activity = getContractActivity(key, state.allEvents);

        // Build stats display
        let statsRow1 = [];
        let statsRow2 = [];

        // Propagation sparkline (rendered separately on the right)
        // Get peer count from contract states
        const peerCount = Object.keys(states).length;

        let sparklineHtml = '';
        const prop = state.propagationData[key];
        if (prop && prop.timeline && prop.timeline.length > 0) {
            const sparkline = renderPropagationSparkline(prop.timeline, prop.peer_count);
            const propagationMs = prop.propagation_ms;
            const propagationSec = propagationMs / 1000;
            const propagationStr = propagationSec < 0.1
                ? `${propagationMs}ms`
                : propagationSec < 60
                    ? `${propagationSec.toFixed(1)}sec`
                    : propagationSec < 3600
                        ? `${(propagationSec / 60).toFixed(1)}min`
                        : `${(propagationSec / 3600).toFixed(1)}hr`;
            const timeAgo = formatRelativeTime(prop.first_seen);
            const txInfo = prop.tx_id ? `Tx: ${prop.tx_id.substring(0, 12)}...` : `State: ${prop.hash.substring(0, 16)}`;
            sparklineHtml = `
                <div class="propagation-sparkline-container" title="${txInfo}&#10;Changed: ${timeAgo}&#10;Reached ${prop.peer_count} reporting nodes in ${propagationStr}">
                    <span class="propagation-sparkline">${sparkline}</span>
                    <span class="propagation-stats">${propagationStr}</span>
                </div>
            `;
        }

        // Row 1: Peer count, sync status, and state hash
        // Show "X of Y peers" where X = peers with state hash, Y = total subscribers
        const subscribers = data.subscribers || [];
        const subscriberCount = subscribers.length;
        if (peerCount > 0 || subscriberCount > 0) {
            if (peerCount > 0 && subscriberCount > 0 && peerCount !== subscriberCount) {
                statsRow1.push(`<span class="peer-count" title="${peerCount} reporting nodes have sent state, ${subscriberCount} subscribers seen">${peerCount}/${subscriberCount} nodes</span>`);
            } else {
                const displayCount = peerCount || subscriberCount;
                statsRow1.push(`<span class="peer-count" title="${displayCount} reporting nodes have this contract">${displayCount} nodes</span>`);
            }
        }

        if (peerStateHashes.length > 0) {
            if (isDiverged) {
                const swatches = [...uniqueHashes].slice(0, 6).map(hash => {
                    const color = hashToColor(hash);
                    return `<span class="state-swatch" style="background:${color.fill}" title="${hash.substring(0,8)}"></span>`;
                }).join('');
                const extra = uniqueHashes.size > 6 ? `+${uniqueHashes.size - 6}` : '';
                statsRow1.push(`<span class="sync-indicator diverged" title="Reporting nodes have different states, which may mean a sync problem">&#9888; ${uniqueHashes.size} states ${swatches}${extra}</span>`);
            } else {
                statsRow1.push(`<span class="sync-indicator synced" title="All reporting nodes have the same state">&#10003; Synced</span>`);
            }
            if (latestHash) {
                const shortHash = latestHash.substring(0, 6);
                statsRow1.push(`<span class="state-hash" title="Full state hash: ${latestHash}">[${shortHash}]</span>`);
            }
        }

        // Row 2: Network stats
        const totalSubscribed = peerStates.length;

        if (totalSubscribed > 0) {
            const subTooltip = `${totalSubscribed} reporting node${totalSubscribed > 1 ? 's' : ''} subscribed to this contract`;
            statsRow2.push(`<span class="contract-stat" title="${subTooltip}"><span class="contract-stat-icon subscribe">&#9733;</span> ${totalSubscribed} subscribed</span>`);
        }

        if (seedingPeers > 0) {
            const tooltip = seedingPeers === 1
                ? 'Reporting node hosting original contract data'
                : `${seedingPeers} reporting nodes hosting original contract data`;
            statsRow2.push(`<span class="contract-stat" title="${tooltip}"><span class="contract-stat-icon seeding">&#9679;</span> ${seedingPeers} seeder${seedingPeers > 1 ? 's' : ''}</span>`);
        }

        // Activity stats
        if (activity.recentUpdates > 0) {
            const lastUpdateStr = formatRelativeTime(activity.lastUpdate);
            statsRow2.push(`<span class="contract-stat activity" title="Updates received in the last hour">${activity.recentUpdates} updates/hr</span>`);
            if (lastUpdateStr) {
                statsRow2.push(`<span class="contract-stat last-update" title="Last update received">${lastUpdateStr}</span>`);
            }
        }

        // State size (from telemetry state_size field)
        if (data.state_size != null) {
            const sizeBytes = data.state_size;
            let sizeStr;
            if (sizeBytes < 1024) {
                sizeStr = `${sizeBytes} B`;
            } else if (sizeBytes < 1024 * 1024) {
                sizeStr = `${(sizeBytes / 1024).toFixed(1)} KB`;
            } else {
                sizeStr = `${(sizeBytes / (1024 * 1024)).toFixed(1)} MB`;
            }
            statsRow2.push(`<span class="contract-stat" title="Contract state size: ${sizeBytes.toLocaleString()} bytes">${sizeStr}</span>`);
        }

        const allStats = statsRow1.concat(statsRow2);

        return `
            <div class="contract-item ${isSelected ? 'selected' : ''}" onclick="selectContract('${key}')">
                <div class="contract-item-main">
                    <div class="contract-key">${data.short_key}</div>
                    <div class="contract-stats">${allStats.join('') || '<span style="color:var(--fn-muted)">No activity</span>'}</div>
                </div>
                ${sparklineHtml}
            </div>
        `;
    }).join('');
}

/**
 * Show transaction detail popup
 * @param {Object} tx - Transaction object
 * @param {Function} updateView - Callback to refresh view
 * @param {Function} updateURL - Callback to update URL state
 */
export function showTransactionDetail(tx, updateView, updateURL) {
    // Toggle: clicking same transaction clears the filter
    if (state.selectedTxId === tx.tx_id) {
        state.selectedTxId = null;
        state.selectedTransaction = null;
        state.highlightedPeers.clear();
    } else {
        state.selectedTransaction = tx;
        state.selectedTxId = tx.tx_id;
        // Highlight all peers involved
        state.highlightedPeers.clear();
        const events = tx.events || [];
        events.forEach(evt => {
            if (evt.peer_id) state.highlightedPeers.add(evt.peer_id);
            if (evt.from_peer) state.highlightedPeers.add(evt.from_peer);
            if (evt.to_peer) state.highlightedPeers.add(evt.to_peer);
        });
    }

    // Update filter bar
    const filterChips = document.getElementById('filter-chips');
    const noFilters = document.getElementById('no-filters');
    const clearAllBtn = document.getElementById('clear-all-btn');

    let chips = [];
    if (state.selectedPeerId) {
        chips.push(`<span class="filter-chip peer">Peer: ${state.selectedPeerId.substring(0, 12)}...<button class="filter-chip-close" onclick="clearPeerFilter()">×</button></span>`);
    }
    if (state.selectedTxId) {
        chips.push(`<span class="filter-chip tx">Tx: ${state.selectedTxId.substring(0, 8)}...<button class="filter-chip-close" onclick="clearTxFilter()">×</button></span>`);
    }
    if (state.selectedContract && state.contractData[state.selectedContract]) {
        const shortKey = state.contractData[state.selectedContract].short_key;
        chips.push(`<span class="filter-chip contract">Contract: ${shortKey}<button class="filter-chip-close" onclick="clearContractFilter()">×</button></span>`);
    }
    filterChips.innerHTML = chips.join('');
    const hasFilters = chips.length > 0 || state.filterText;
    noFilters.style.display = hasFilters ? 'none' : 'inline';
    clearAllBtn.style.display = hasFilters ? 'inline-block' : 'none';

    updateView();
    updateURL();
}

/**
 * Close transaction detail
 * @param {Function} updateView - Callback to refresh view
 */
export function closeTransactionDetail(updateView) {
    state.selectedTransaction = null;
    state.selectedTxId = null;
    document.getElementById('tx-detail-container').classList.remove('visible');

    // Update filter bar
    const filterChips = document.getElementById('filter-chips');
    const noFilters = document.getElementById('no-filters');
    const clearAllBtn = document.getElementById('clear-all-btn');

    let chips = [];
    if (state.selectedPeerId) {
        chips.push(`<span class="filter-chip peer">Peer: ${state.selectedPeerId.substring(0, 12)}...<button class="filter-chip-close" onclick="clearPeerFilter()">×</button></span>`);
    }
    if (state.selectedContract && state.contractData[state.selectedContract]) {
        const shortKey = state.contractData[state.selectedContract].short_key;
        chips.push(`<span class="filter-chip contract">Contract: ${shortKey}<button class="filter-chip-close" onclick="clearContractFilter()">×</button></span>`);
    }
    filterChips.innerHTML = chips.join('');
    const hasFilters = chips.length > 0 || state.filterText;
    noFilters.style.display = hasFilters ? 'none' : 'inline';
    clearAllBtn.style.display = hasFilters ? 'inline-block' : 'none';

    updateView();
}

/**
 * Update contract dropdown (deprecated - kept for compatibility)
 */
export function updateContractDropdown() {
    // No-op: kept for compatibility with websocket callback
}
