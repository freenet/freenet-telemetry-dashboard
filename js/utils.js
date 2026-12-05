/**
 * Utility functions for the Freenet Dashboard
 * Pure functions with no external dependencies
 */

// Theme and motion helpers (safe in Node test environments without DOM)
export function isLightMode() {
    if (typeof document === 'undefined') return true;
    const attr = document.documentElement.getAttribute('data-theme');
    if (attr === 'light') return true;
    if (attr === 'dark') return false;
    if (typeof window !== 'undefined' && window.matchMedia) {
        return !window.matchMedia('(prefers-color-scheme: dark)').matches;
    }
    return true;
}

export function prefersReducedMotion() {
    return typeof window !== 'undefined'
        && typeof window.matchMedia === 'function'
        && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
}

export function withAlpha(color, alpha) {
    const a = Number.isFinite(alpha) ? Math.max(0, Math.min(1, alpha)) : 1;
    if (typeof color !== 'string' || !color.trim()) {
        return isLightMode() ? `rgba(36, 95, 115, ${a})` : `rgba(144, 199, 210, ${a})`;
    }
    const c = color.trim();

    // Hex: #RGB, #RGBA, #RRGGBB, #RRGGBBAA
    const hexMatch = c.match(/^#([0-9a-f]{3}|[0-9a-f]{4}|[0-9a-f]{6}|[0-9a-f]{8})$/i);
    if (hexMatch) {
        let hex = hexMatch[1];
        if (hex.length === 3 || hex.length === 4) {
            hex = hex[0] + hex[0] + hex[1] + hex[1] + hex[2] + hex[2];
        }
        const r = parseInt(hex.slice(0, 2), 16);
        const g = parseInt(hex.slice(2, 4), 16);
        const b = parseInt(hex.slice(4, 6), 16);
        return `rgba(${r}, ${g}, ${b}, ${a})`;
    }

    // rgb()/rgba() in comma or CSS Color 4 space-separated syntax
    const rgbMatch = c.match(
        /^rgba?\(\s*([\d.]+%?)\s*[,\s]\s*([\d.]+%?)\s*[,\s]\s*([\d.]+%?)(?:\s*[,/]\s*[\d.]+%?)?\s*\)$/i
    );
    if (rgbMatch) {
        return `rgba(${rgbMatch[1]}, ${rgbMatch[2]}, ${rgbMatch[3]}, ${a})`;
    }

    // hsl()/hsla() in comma or CSS Color 4 space-separated syntax
    const hslMatch = c.match(
        /^hsla?\(\s*([\d.]+(?:deg|rad|grad|turn)?)\s*[,\s]\s*([\d.]+%)\s*[,\s]\s*([\d.]+%)(?:\s*[,/]\s*[\d.]+%?)?\s*\)$/i
    );
    if (hslMatch) {
        return `hsla(${hslMatch[1]}, ${hslMatch[2]}, ${hslMatch[3]}, ${a})`;
    }

    return isLightMode() ? `rgba(36, 95, 115, ${a})` : `rgba(144, 199, 210, ${a})`;
}

export function getThemePalette() {
    const light = isLightMode();
    const fallback = light ? {
        canvas: '#F7F8F6',
        surface: '#FFFFFF',
        subtle: '#EEF3F1',
        raised: '#FFFFFF',
        text: '#173442',
        muted: '#49616C',
        border: '#D0DCDB',
        controlBorder: '#778F96',
        accent: '#245F73',
        focus: '#246D94',
        success: '#356347',
        warning: '#805719',
        danger: '#A03242',
        route: '#357E8A',
        node: '#30586B',
        connect: '#357E8A',
        put: '#805719',
        get: '#356347',
        update: '#465785',
        subscribe: '#8C3D52',
        error: '#A03242',
        gateway: '#8F5812',
        you: '#2F6950',
    } : {
        canvas: '#101E27',
        surface: '#172A34',
        subtle: '#1C333D',
        raised: '#203842',
        text: '#E7EFEE',
        muted: '#AABFC5',
        border: '#344E58',
        controlBorder: '#72929A',
        accent: '#90C7D2',
        focus: '#92D1E6',
        success: '#A5C99C',
        warning: '#E5C184',
        danger: '#F3A8AB',
        route: '#82B0AF',
        node: '#A9C6D0',
        connect: '#82B0AF',
        put: '#E5C184',
        get: '#A5C99C',
        update: '#AEBEE0',
        subscribe: '#E8A6B8',
        error: '#F3A8AB',
        gateway: '#DFC28E',
        you: '#A5C99C',
    };

    if (typeof document === 'undefined' || typeof getComputedStyle !== 'function') {
        return fallback;
    }
    const style = getComputedStyle(document.documentElement);
    const read = (prop, fb) => {
        const val = style.getPropertyValue(prop).trim();
        return val || fb;
    };

    return {
        canvas: read('--fn-canvas', fallback.canvas),
        surface: read('--fn-surface', fallback.surface),
        subtle: read('--fn-subtle', fallback.subtle),
        raised: read('--fn-raised', fallback.raised),
        text: read('--fn-text', fallback.text),
        muted: read('--fn-muted', fallback.muted),
        border: read('--fn-border', fallback.border),
        controlBorder: read('--fn-control-border', fallback.controlBorder),
        accent: read('--fn-accent', fallback.accent),
        focus: read('--fn-focus', fallback.focus),
        success: read('--fn-success', fallback.success),
        warning: read('--fn-warning', fallback.warning),
        danger: read('--fn-danger', fallback.danger),
        route: read('--fn-route', fallback.route),
        node: read('--fn-node', fallback.node),
        connect: read('--color-connect', fallback.connect),
        put: read('--color-put', fallback.put),
        get: read('--color-get', fallback.get),
        update: read('--color-update', fallback.update),
        subscribe: read('--color-subscribe', fallback.subscribe),
        error: read('--color-error', fallback.error),
        gateway: read('--color-gateway', fallback.gateway),
        you: read('--color-you', fallback.you),
    };
}

export function emptyStateIcon(svgPaths) {
    return `<svg class="empty-state-icon" width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${svgPaths}</svg>`;
}

// Event type classification
export function getEventClass(eventType) {
    if (!eventType) return 'other';
    if (eventType.includes('connect') || eventType === 'start_connection' || eventType === 'finished') return 'connect';
    if (eventType.includes('put')) return 'put';
    if (eventType.includes('get')) return 'get';
    if (eventType.includes('update') || eventType.includes('broadcast')) return 'update';
    if (eventType.includes('subscrib')) return 'subscribe';
    if (eventType.includes('transfer')) return 'transfer';
    return 'other';
}

// User-friendly labels for event types
export function getEventLabel(eventType) {
    const labels = {
        'start_connection': 'connecting',
        'connected': 'connected',
        'connect_rejected': 'conn reject',
        'finished': 'conn done',
        'put_request': 'put req',
        'put_success': 'put ok',
        'get_request': 'get req',
        'get_success': 'get ok',
        'get_not_found': 'get 404',
        'get_failure': 'get fail',
        'update_request': 'update req',
        'update_success': 'update ok',
        'update_failure': 'update fail',
        'subscribe_request': 'sub req',
        'subscribe_success': 'sub ok',
        'subscribe_not_found': 'sub 404',
        'subscribed': 'subscribed',
        'broadcast_emitted': 'broadcast',
        'broadcast_applied': 'applied',
    };
    return labels[eventType] || eventType;
}

// Convert state hash to deterministic HSL color
export function hashToColor(hash) {
    if (!hash) return null;
    const hue = parseInt(hash.substring(0, 6), 16) % 360;
    return {
        fill: `hsl(${hue}, 55%, 48%)`,
    };
}

// Base58 decoding (Bitcoin style)
const BASE58_ALPHABET = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';

export function decodeBase58(str) {
    const bytes = [];
    for (let i = 0; i < str.length; i++) {
        const c = str[i];
        const charIndex = BASE58_ALPHABET.indexOf(c);
        if (charIndex === -1) continue;

        let carry = charIndex;
        for (let j = 0; j < bytes.length; j++) {
            carry += bytes[j] * 58;
            bytes[j] = carry & 0xff;
            carry >>= 8;
        }
        while (carry > 0) {
            bytes.push(carry & 0xff);
            carry >>= 8;
        }
    }
    for (let i = 0; i < str.length && str[i] === '1'; i++) {
        bytes.push(0);
    }
    return bytes.reverse();
}

// Convert contract key to ring location (matches Rust implementation)
export function contractKeyToLocation(contractKey) {
    if (!contractKey) return null;
    const bytes = decodeBase58(contractKey);
    if (bytes.length === 0) return null;

    let value = 0.0;
    let divisor = 256.0;
    for (const byte of bytes) {
        value += byte / divisor;
        divisor *= 256.0;
    }
    return Math.min(Math.max(value, 0.0), 1.0);
}

// Time formatting
export function formatRelativeTime(tsNano) {
    if (!tsNano) return null;
    const now = Date.now();
    const then = tsNano / 1_000_000;
    const diffMs = now - then;

    if (diffMs < 60000) return 'just now';
    if (diffMs < 3600000) return Math.floor(diffMs / 60000) + 'm ago';
    if (diffMs < 86400000) return Math.floor(diffMs / 3600000) + 'h ago';
    return Math.floor(diffMs / 86400000) + 'd ago';
}

export function formatTime(tsNano) {
    return new Date(tsNano / 1_000_000).toLocaleTimeString();
}

export function formatDate(tsNano) {
    return new Date(tsNano / 1_000_000).toLocaleDateString(undefined, {
        month: 'short', day: 'numeric'
    });
}

export function formatLatency(ms) {
    if (ms === null || ms === undefined) return '-';
    if (ms < 1000) return Math.round(ms) + 'ms';
    return (ms / 1000).toFixed(1) + 's';
}

// Rate classification for success rates
export function getRateClass(rate) {
    if (rate === null || rate === undefined) return '';
    if (rate >= 90) return 'good';
    if (rate >= 50) return 'warn';
    return 'bad';
}

// Contract activity index: Map<contractKey, {lastUpdate, totalUpdates, timestamps: number[]}>
// Populated incrementally to avoid O(contracts * events) scanning on every render.
const activityIndex = new Map();

/**
 * Index a single event for the contract activity cache.
 * Call this whenever an event is added to state.allEvents.
 * @param {Object} event - The event object
 */
export function indexEventForActivity(event) {
    if (event.event_type !== 'update_success' && event.event_type !== 'put_success') return;
    const key = event.contract_full;
    if (!key) return;

    let entry = activityIndex.get(key);
    if (!entry) {
        entry = { lastUpdate: null, totalUpdates: 0, timestamps: [] };
        activityIndex.set(key, entry);
    }
    entry.totalUpdates++;
    entry.timestamps.push(event.timestamp);
    if (entry.lastUpdate === null || event.timestamp > entry.lastUpdate) {
        entry.lastUpdate = event.timestamp;
    }
}

/**
 * Clear the activity index. Call when events are pruned/trimmed
 * (e.g., when allEvents is reset or old events are spliced out).
 */
export function clearActivityIndex() {
    activityIndex.clear();
}

/**
 * Rebuild the activity index from a full array of events.
 * Use after bulk-loading history.
 * @param {Array} allEvents - All events to index
 */
export function rebuildActivityIndex(allEvents) {
    activityIndex.clear();
    for (const event of allEvents) {
        indexEventForActivity(event);
    }
}

// Calculate contract activity stats from the pre-built index
export function getContractActivity(contractKey, _allEvents) {
    const entry = activityIndex.get(contractKey);
    if (!entry || entry.totalUpdates === 0) {
        return { lastUpdate: null, totalUpdates: 0, recentUpdates: 0 };
    }

    // Count recent updates (within 1 hour)
    const oneHourAgo = Date.now() * 1_000_000 - (60 * 60 * 1000 * 1_000_000);
    let recentUpdates = 0;
    // Timestamps are in insertion order (roughly chronological), scan from end
    for (let i = entry.timestamps.length - 1; i >= 0; i--) {
        if (entry.timestamps[i] > oneHourAgo) {
            recentUpdates++;
        } else {
            break;
        }
    }

    return { lastUpdate: entry.lastUpdate, totalUpdates: entry.totalUpdates, recentUpdates };
}
