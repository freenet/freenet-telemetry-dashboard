/**
 * Freenet Dashboard - Main Application Entry Point
 * Imports all modules and initializes the application
 */

// Import modules
import { state, SVG_SIZE, SVG_WIDTH, CENTER, RADIUS } from './state.js';
import { getEventClass, getEventLabel, formatTime, prefersReducedMotion } from './utils.js';
import { updateRingSVG, startReplay, stopReplay, isReplaying, isReplayPaused, adjustReplaySpeed, setReplaySpeed, getReplaySpeed, getRealtimeSpeed, toggleReplayPause } from './topology.js';
import {
    renderTimeline, renderRuler,
    updatePlayhead, setupTimeline,
    addEventMarker, renderExponentialTimeline
} from './timeline.js';
import {
    selectEvent, selectPeer, togglePeerFilter, toggleTxFilter,
    updateFilterBar, clearPeerFilter,
    clearTxFilter, clearContractFilter, clearAllFilters as eventsClearAllFilters,
    updateURL, loadFromURL, markURLLoaded,
    isURLLoaded, trackTransactionFromEvent
} from './events.js';
import {
    selectContract as contractsSelectContract, renderContractsList,
    showTransactionDetail, closeTransactionDetail,
    updateContractDropdown
} from './contracts.js';
import {
    connect, showPeerNamingPrompt, closePeerNamingPrompt, queryFlows
} from './websocket.js';
import { initTransferChart, addTransferEvents, addTransferEvent, renderTransferChart, renderTransferChartIfNeeded } from './transfers.js';
import { updateContractTree, getTreeStats, resetContractTree, triggerTreeMessageAnim, buildTree } from './contract-tree.js';
import { initMetricsChart, updateMetricsChart, destroyMetricsChart } from './metrics.js';
import { initVersionsChart, updateVersionsChart, destroyVersionsChart } from './versions.js';
import { initOsPanel, updateOsPanel, destroyOsPanel } from './os.js';
import { initResourcesPanel, updateResourcesPanel, destroyResourcesPanel } from './resources.js';
import { initChecksPanel, destroyChecksPanel } from './checks.js';

// ============================================================================
// Main Application Functions
// ============================================================================

// rAF-based throttle: updateView runs at most once per animation frame
let _updateViewScheduled = false;

// Cached peers map for particle spawning (updated each render)
let _cachedPeers = new Map();

function scheduleUpdateView() {
    if (_updateViewScheduled) return;
    _updateViewScheduled = true;
    requestAnimationFrame(() => {
        _updateViewScheduled = false;
        _updateViewImpl();
    });
}

/**
 * Main view update function - coordinates all UI updates
 */
function _updateViewImpl() {
    let peers = new Map();
    let connections = new Set();

    // Always use live state data
    if (state.initialStatePeers.length > 0) {
        for (const p of state.initialStatePeers) {
            peers.set(p.id, {
                location: p.location,
                ip_hash: p.ip_hash,
                peer_id: p.peer_id
            });
        }
        for (const conn of state.initialStateConnections) {
            const key = [conn[0], conn[1]].sort().join('|');
            connections.add(key);
        }
    }

    // Get subscriber peer IDs for highlighting
    let subscriberPeerIds = new Set();
    if (state.selectedContract && state.contractData[state.selectedContract]) {
        const subData = state.contractData[state.selectedContract];
        if (subData.subscribers) {
            subData.subscribers.forEach(id => subscriberPeerIds.add(id));
        }
        if (subData.peer_states) {
            // Build O(1) lookup map: peer_id → topoId (avoids O(n²) nested loop)
            const peerIdToTopoId = new Map();
            for (const [topoId, topoPeer] of peers) {
                if (topoPeer.peer_id) peerIdToTopoId.set(topoPeer.peer_id, topoId);
            }
            subData.peer_states.forEach(ps => {
                const topoId = peerIdToTopoId.get(ps.peer_id);
                if (topoId) subscriberPeerIds.add(topoId);
            });
        }
    }

    // Cache peers for particle spawning
    _cachedPeers = peers;

    // Always show ring; tree overlay renders on ring canvas when contract selected
    const ringContainer = document.getElementById('ring-container');
    const treeContainer = document.getElementById('tree-container');
    const ringLegend = document.getElementById('ring-legend');
    const treeLegend = document.getElementById('tree-legend');
    const topoPanelTitle = document.querySelector('.panel-title');
    const overlayIds = ['dist-chart-container', 'transfer-chart-container', 'transfer-backdrop', 'transfer-tooltip'];

    // Always show ring, always hide old tree container
    ringContainer.style.display = '';
    treeContainer.style.display = 'none';
    if (treeLegend) treeLegend.style.display = 'none';

    let treeData = null;
    if (state.selectedContract && state.contractData[state.selectedContract]) {
        // Build tree data for radial overlay on ring
        treeData = buildTree(state.selectedContract, peers, connections);
        // Use treeData.allNodes as subscriber set so highlighted peers match tree edges exactly
        subscriberPeerIds = treeData.allNodes;
        const shortKey = state.contractData[state.selectedContract].short_key || state.selectedContract.substring(0, 12);
        if (topoPanelTitle) topoPanelTitle.textContent = 'Contract Topology: ' + shortKey;
        // Hide distance/transfer overlays when showing contract topology
        overlayIds.forEach(id => { const el = document.getElementById(id); if (el) el.style.display = 'none'; });
        if (ringLegend) ringLegend.style.display = 'flex';
    } else {
        if (topoPanelTitle) topoPanelTitle.textContent = 'Network Topology';
        overlayIds.forEach(id => { const el = document.getElementById(id); if (el) el.style.display = ''; });
        renderTransferChartIfNeeded();
        if (ringLegend) ringLegend.style.display = 'flex';
        resetContractTree();
    }

    updateRingSVG(peers, connections, subscriberPeerIds, {
        selectPeer: (peerId) => { selectPeer(peerId, updateView, updateURL); refreshReplay(); },
        selectContract: (contractKey) => { selectContract(contractKey); },
        showPeerNamingPrompt: () => { showPeerNamingPrompt(); },
    }, treeData);

    // Update stats
    document.getElementById('peer-count').textContent = peers.size;
    document.getElementById('connection-count').textContent = connections.size;

    // Update topology subtitle
    const topoSubtitle = document.querySelector('.panel-subtitle');
    if (topoSubtitle) {
        if (state.selectedContract && state.contractData[state.selectedContract]) {
            const treeStats = getTreeStats(state.selectedContract, peers, connections);
            if (treeStats.nodeCount === 0) {
                topoSubtitle.textContent = 'No subscription tree data for this contract.';
            } else if (treeStats.isFlat) {
                topoSubtitle.textContent = `${treeStats.nodeCount} reporting nodes with state (no tree structure available)`;
            } else {
                let parts = [`${treeStats.nodeCount} nodes`, `depth ${treeStats.depth}`];
                if (treeStats.segments > 1) parts.push(`${treeStats.segments} segments (disconnected)`);
                topoSubtitle.textContent = parts.join(' \u00b7 ');
            }
        } else {
            topoSubtitle.textContent = 'Reporting nodes arranged by their network location (0.0-1.0). Click one to filter events.';
        }
    }

    // Update event count
    document.getElementById('event-count').textContent = state.allEvents.length;

    // Update playhead displays + render canvas timeline
    updatePlayhead();

    // Update contracts list
    renderContractsList();
}

// updateView: throttled version used by all callbacks and event handlers
const updateView = scheduleUpdateView;

/**
 * Select a contract
 */
function selectContract(contractKey) {
    contractsSelectContract(contractKey, updateView, updateURL);
    refreshReplay(); // re-collect flows with new contract filter
}

/**
 * Clear all filters
 */
function clearAllFilters() {
    eventsClearAllFilters(updateView, updateURL);
    refreshReplay();
}

/**
 * Handle event click (from timeline canvas)
 */
function handleEventClick(event) {
    selectEvent(event, updateView);
}

/**
 * Handle timeline event hover — visualize on ring or contract tree.
 */
function handleEventHover(event) {
    state.hoveredEvent = event;

    if (event && state.selectedContract && event.contract_full === state.selectedContract) {
        // Trigger tree message animation if event relates to selected contract
        const fromPeer = event.from_peer || event.peer_id;
        const toPeer = event.to_peer;
        if (fromPeer && toPeer && fromPeer !== toPeer) {
            triggerTreeMessageAnim(fromPeer, toPeer, event.event_type);
        }
    }

    // Ring redraw happens via updateView since hoveredEvent is in state
    updateView();
}

let replayDesired = false;
let initialReplayHandled = false;
let customReplayRange = false;

function hasCustomReplayScope() {
    return Boolean(state.selectedContract || state.selectedPeerId || customReplayRange);
}

function syncReplayButtonUI() {
    const btn = document.getElementById('replay-pause-btn');
    if (!btn) return;
    const playing = isReplaying() && !isReplayPaused();
    const lbl = btn.querySelector('.replay-pause-label');
    if (lbl) lbl.textContent = playing ? 'pause' : 'play';
    btn.classList.toggle('active', !playing);
    btn.setAttribute('aria-pressed', String(!playing));
}

function handleToggleReplay() {
    if (!isReplaying()) {
        if (state.timeRange.start === 0) return;
        replayDesired = true;
        state.replayPaused = false;
        if (!state.replayRange || !hasCustomReplayScope()) {
            startFullReplay();
        } else {
            refreshReplay();
        }
        syncReplayButtonUI();
        renderExponentialTimeline();
        return;
    }
    const paused = toggleReplayPause();
    state.replayPaused = paused;
    syncReplayButtonUI();
    renderExponentialTimeline();
}

/**
 * Start replay for the full timeline range.
 */
function startFullReplay() {
    if (state.timeRange.start === 0) return;
    replayDesired = true;
    state.replayPaused = false;
    customReplayRange = false;
    const range = { startNs: state.timeRange.start, endNs: state.timeRange.end };
    state.replayRange = range;

    // Use pre-computed server flows if available (instant, no round-trip) when unfiltered
    if (!state.selectedContract && !state.selectedPeerId
        && state.serverFlows && state.serverFlows.length > 0 && _cachedPeers.size > 0) {
        startReplay(state.serverFlows, _cachedPeers);
        syncReplayButtonUI();
        return;
    }
    refreshReplay();
}

/**
 * Request flows from the server for the current replay range and filters.
 * Server queries SQLite with full fidelity when filtered, sampled when not.
 */
function refreshReplay() {
    if (!state.replayRange || _cachedPeers.size === 0) return;
    // Immediately clear old particles so stale animation doesn't linger
    // while waiting for the server to respond with new filtered flows.
    stopReplay();
    if (!replayDesired || state.replayPaused) {
        syncReplayButtonUI();
        return;
    }
    syncReplayButtonUI();
    queryFlows(
        state.replayRange.startNs,
        state.replayRange.endNs,
        state.selectedContract,
        state.selectedPeerId
    );
}

/**
 * Handle replay range selection from timeline drag.
 * null = reset to full range (not stop).
 */
function handleReplayRange(range) {
    replayDesired = true;
    state.replayPaused = false;
    if (!range) {
        customReplayRange = false;
        startFullReplay();
        return;
    }
    if (_cachedPeers.size === 0) return;
    customReplayRange = true;
    state.replayRange = range;
    refreshReplay();
}

// ============================================================================
// Global Window Bindings (for onclick handlers in HTML)
// ============================================================================

window.selectContract = selectContract;
window.clearAllFilters = clearAllFilters;

/**
 * Switch between Contracts and Performance tabs in the right panel
 */
function switchRightTab(tab) {
    // A page loaded before the OS tab existed has no panel for it; land on Contracts
    // and say so in the state and URL, rather than showing one tab and recording another.
    if (tab === 'os' && !(document.getElementById('os-panel-content') && document.getElementById('tab-os'))) {
        tab = 'contracts';
    }
    state.rightPanelTab = tab;
    const contractsContent = document.getElementById('contracts-panel-content');
    const performanceContent = document.getElementById('performance-panel-content');
    const versionsContent = document.getElementById('versions-panel-content');
    const osContent = document.getElementById('os-panel-content');
    const resourcesContent = document.getElementById('resources-panel-content');
    const checksContent = document.getElementById('checks-panel-content');
    const tabContracts = document.getElementById('tab-contracts');
    const tabPerformance = document.getElementById('tab-performance');
    const tabVersions = document.getElementById('tab-versions');
    const tabOs = document.getElementById('tab-os');
    const tabResources = document.getElementById('tab-resources');
    const tabChecks = document.getElementById('tab-checks');

    // Hide all
    contractsContent.style.display = 'none';
    performanceContent.style.display = 'none';
    versionsContent.style.display = 'none';
    if (osContent) osContent.style.display = 'none';
    resourcesContent.style.display = 'none';
    if (checksContent) checksContent.style.display = 'none';
    tabContracts.classList.remove('active');
    tabPerformance.classList.remove('active');
    tabVersions.classList.remove('active');
    if (tabOs) tabOs.classList.remove('active');
    tabResources.classList.remove('active');
    if (tabChecks) tabChecks.classList.remove('active');
    tabContracts.setAttribute('aria-selected', 'false');
    tabPerformance.setAttribute('aria-selected', 'false');
    tabVersions.setAttribute('aria-selected', 'false');
    if (tabOs) tabOs.setAttribute('aria-selected', 'false');
    tabResources.setAttribute('aria-selected', 'false');
    if (tabChecks) tabChecks.setAttribute('aria-selected', 'false');
    tabContracts.setAttribute('tabindex', '-1');
    tabPerformance.setAttribute('tabindex', '-1');
    tabVersions.setAttribute('tabindex', '-1');
    if (tabOs) tabOs.setAttribute('tabindex', '-1');
    tabResources.setAttribute('tabindex', '-1');
    if (tabChecks) tabChecks.setAttribute('tabindex', '-1');
    destroyMetricsChart();
    destroyVersionsChart();
    destroyOsPanel();
    destroyResourcesPanel();
    destroyChecksPanel();

    if (tab === 'performance') {
        performanceContent.style.display = 'flex';
        tabPerformance.classList.add('active');
        tabPerformance.setAttribute('aria-selected', 'true');
        tabPerformance.setAttribute('tabindex', '0');
        const container = document.getElementById('metrics-chart-container');
        initMetricsChart(container);
    } else if (tab === 'versions') {
        versionsContent.style.display = 'flex';
        tabVersions.classList.add('active');
        tabVersions.setAttribute('aria-selected', 'true');
        tabVersions.setAttribute('tabindex', '0');
        const container = document.getElementById('versions-chart-container');
        initVersionsChart(container);
    } else if (tab === 'os') {
        osContent.style.display = 'flex';
        tabOs.classList.add('active');
        tabOs.setAttribute('aria-selected', 'true');
        tabOs.setAttribute('tabindex', '0');
        initOsPanel(document.getElementById('os-container'));
    } else if (tab === 'resources') {
        resourcesContent.style.display = 'flex';
        tabResources.classList.add('active');
        tabResources.setAttribute('aria-selected', 'true');
        tabResources.setAttribute('tabindex', '0');
        const container = document.getElementById('resources-container');
        initResourcesPanel(container);
    } else if (tab === 'checks' && checksContent && tabChecks) {
        checksContent.style.display = 'flex';
        tabChecks.classList.add('active');
        tabChecks.setAttribute('aria-selected', 'true');
        tabChecks.setAttribute('tabindex', '0');
        initChecksPanel(document.getElementById('checks-container'));
    } else {
        contractsContent.style.display = '';
        tabContracts.classList.add('active');
        tabContracts.setAttribute('aria-selected', 'true');
        tabContracts.setAttribute('tabindex', '0');
    }
    updateURL();
}
window.switchRightTab = switchRightTab;
window.togglePeerFilter = (peerId) => togglePeerFilter(peerId, updateView, updateURL);
window.toggleTxFilter = (txId) => toggleTxFilter(txId, updateView, updateURL);
window.clearPeerFilter = () => clearPeerFilter(updateView, updateURL);
window.clearTxFilter = () => clearTxFilter(updateView, updateURL);
window.clearContractFilter = () => clearContractFilter(updateView, updateURL);
window.closeTransactionDetail = () => closeTransactionDetail(updateView);
window.showTransactionDetail = (tx) => showTransactionDetail(tx, updateView, updateURL);

// Find My Peer: select the user's own peer and show the button
function findMyPeer() {
    if (state.youArePeer && state.yourPeerId) {
        selectPeer(state.yourPeerId, updateView, updateURL);
        refreshReplay();
    }
}
window.findMyPeer = findMyPeer;

// Show the Find My Peer button when we know the user is a peer
function showFindMyPeerButton() {
    const btn = document.getElementById("find-my-peer-btn");
    if (btn && state.youArePeer) {
        btn.style.display = "flex";
    }
}

// ============================================================================
// Initialization
// ============================================================================


// Setup timeline interactions (canvas hover/click, keyboard shortcuts)
setupTimeline({
    updateView: updateView,
    renderContractsList: renderContractsList,
    selectEvent: handleEventClick,
    onEventHover: handleEventHover,
    onReplayRange: handleReplayRange,
    onStopReplay: () => {
        replayDesired = false;
        customReplayRange = false;
        stopReplay();
        state.replayPaused = false;
        syncReplayButtonUI();
    },
    onTogglePause: handleToggleReplay,
    onSpeedChange: (factor) => {
        adjustReplaySpeed(factor);
        updateSpeedUI();
    }
});

// Connect to WebSocket
connect({
    updateView: updateView,
    renderTimeline: renderTimeline,
    renderRuler: renderRuler,
    showPeerNamingPrompt: () => showPeerNamingPrompt(),
    updateContractDropdown: updateContractDropdown,
    trackTransactionFromEvent: trackTransactionFromEvent,
    addEventMarker: addEventMarker,
    loadFromURL: () => {
        if (!isURLLoaded()) {
            loadFromURL(updateView);
        }
        // Show the Find My Peer button if user is a peer
        showFindMyPeerButton();
        // Auto-start full-range replay once on initial load unless user prefers reduced motion
        if (!initialReplayHandled) {
            initialReplayHandled = true;
            if (prefersReducedMotion()) {
                replayDesired = false;
                customReplayRange = false;
                if (state.timeRange.start > 0 && !state.replayRange) {
                    state.replayRange = { startNs: state.timeRange.start, endNs: state.timeRange.end };
                }
                state.replayPaused = true;
                syncReplayButtonUI();
            } else {
                startFullReplay();
            }
        }
    },
    onMetricsData: () => {
        if (state.rightPanelTab === 'performance') {
            updateMetricsChart();
        }
        if (state.rightPanelTab === 'versions') {
            updateVersionsChart();
        }
    },
    onLifecycleData: () => {
        if (state.rightPanelTab === 'os') {
            updateOsPanel();
        }
    },
    onFlowsResult: (data) => {
        if (!replayDesired || state.replayPaused) {
            syncReplayButtonUI();
            return;
        }
        // Server-side pre-computed flows — replace client-side flows if we have peers
        if (data.flows && data.flows.length > 0 && _cachedPeers.size > 0) {
            startReplay(data.flows, _cachedPeers);
        }
        syncReplayButtonUI();
    }
});

// Initialize transfer chart
initTransferChart();

// Replay controls
function updateSpeedUI() {
    const speed = getReplaySpeed();
    state.replaySpeed = speed;
    const label = document.getElementById('replay-speed-label');
    if (label) {
        // Show as multiplier, or "1:1" if at realtime
        const rt = getRealtimeSpeed();
        if (Math.abs(speed - rt) / rt < 0.05) {
            label.textContent = '1:1';
        } else if (speed >= 1) {
            label.textContent = speed.toFixed(1) + '×';
        } else {
            label.textContent = speed.toFixed(2) + '×';
        }
    }
    // Highlight realtime button when active
    const rtBtn = document.getElementById('replay-realtime-btn');
    if (rtBtn) {
        const rt = getRealtimeSpeed();
        rtBtn.classList.toggle('active', Math.abs(speed - rt) / rt < 0.05);
    }
}

const pauseBtn = document.getElementById('replay-pause-btn');
if (pauseBtn) {
    pauseBtn.addEventListener('click', handleToggleReplay);
}
syncReplayButtonUI();

const slowerBtn = document.getElementById('replay-slower-btn');
if (slowerBtn) {
    slowerBtn.addEventListener('click', () => {
        adjustReplaySpeed(0.5);
        updateSpeedUI();
    });
}

const fasterBtn = document.getElementById('replay-faster-btn');
if (fasterBtn) {
    fasterBtn.addEventListener('click', () => {
        adjustReplaySpeed(2);
        updateSpeedUI();
    });
}

const realtimeBtn = document.getElementById('replay-realtime-btn');
if (realtimeBtn) {
    realtimeBtn.addEventListener('click', () => {
        setReplaySpeed(getRealtimeSpeed());
        updateSpeedUI();
    });
}

// ============================================================================
// Message type legend toggles (compact chips in panel header)
// ============================================================================

function reapplyMessageFilter() {
    if (!replayDesired) return;
    const wasPaused = state.replayPaused;
    if (hasCustomReplayScope()) {
        if (wasPaused) {
            stopReplay();
            state.replayPaused = true;
            syncReplayButtonUI();
        } else {
            refreshReplay();
        }
        return;
    }
    if (state.serverFlows && state.serverFlows.length > 0 && _cachedPeers.size > 0) {
        startReplay(state.serverFlows, _cachedPeers);
        if (wasPaused && isReplaying()) {
            toggleReplayPause();
        }
        state.replayPaused = wasPaused;
        syncReplayButtonUI();
    }
}

document.querySelectorAll('.msg-type-chip').forEach(chip => {
    chip.addEventListener('click', () => {
        const type = chip.dataset.type;
        const isActive = chip.classList.toggle('active');
        chip.setAttribute('aria-pressed', String(isActive));
        state.messageTypeSampleRate[type] = isActive ? 1.0 : 0;
        reapplyMessageFilter();
    });
});

// WAI-ARIA keyboard navigation for right-panel tablist (ArrowLeft / ArrowRight / Home / End)
const tabList = document.querySelector('.panel-tabs[role="tablist"]');
if (tabList) {
    const tabMap = {
        'tab-contracts': 'contracts',
        'tab-performance': 'performance',
        'tab-versions': 'versions',
        'tab-os': 'os',
        'tab-resources': 'resources',
        'tab-checks': 'checks',
    };
    tabList.addEventListener('keydown', (e) => {
        const tabs = [...tabList.querySelectorAll('[role="tab"]')];
        const idx = tabs.indexOf(document.activeElement);
        if (idx === -1) return;
        let nextIdx = -1;
        if (e.key === 'ArrowRight') nextIdx = (idx + 1) % tabs.length;
        else if (e.key === 'ArrowLeft') nextIdx = (idx - 1 + tabs.length) % tabs.length;
        else if (e.key === 'Home') nextIdx = 0;
        else if (e.key === 'End') nextIdx = tabs.length - 1;
        if (nextIdx !== -1) {
            e.preventDefault();
            const nextTab = tabs[nextIdx];
            nextTab.focus();
            const name = tabMap[nextTab.id];
            if (name) switchRightTab(name);
        }
    });
}

// Re-render ring and tree views when theme changes
if (typeof window !== 'undefined') {
    window.addEventListener('themechange', () => {
        updateView();
    });
}

// Checks is the panel open by default; a ?tab= in the URL replaces it.
if (state.rightPanelTab === 'checks') {
    initChecksPanel(document.getElementById('checks-container'));
}

console.log('Freenet Dashboard initialized (modular)');
