/**
 * Operating-system distribution.
 *
 * Counts peers from the startup snapshot already sent in `peer_lifecycle`.
 * Each peer reports Rust's OS name plus a version string: Linux pretty name,
 * macOS product version, or the Windows `ver` line. Peers on the ring with
 * no correlated startup report are left out of the counts.
 */

import { MIN_SAMPLES } from './optin.js';
import { state } from './state.js';
import { emptyStateIcon } from './utils.js';

let container = null;

const FAMILY_ORDER = ['linux', 'windows', 'macos', 'android'];

const FAMILY_COLOR = {
    linux: 'var(--fn-success)',
    windows: 'var(--fn-accent)',
    macos: 'var(--fn-muted)',
    android: 'var(--color-update)',
    other: 'var(--fn-warning)',
};

const FAMILY_LABEL = {
    linux: 'Linux',
    windows: 'Windows',
    macos: 'macOS',
    android: 'Android',
};

function escapeHtml(s) {
    return String(s ?? '').replace(/[&<>"']/g, c => (
        { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]
    ));
}

// Other values Rust's std::env::consts::OS can report, spelled the way people write them.
const OTHER_LABEL = {
    freebsd: 'FreeBSD',
    openbsd: 'OpenBSD',
    netbsd: 'NetBSD',
    dragonfly: 'DragonFly BSD',
    ios: 'iOS',
    solaris: 'Solaris',
    illumos: 'illumos',
};

// The four main families keep their own key. Anything else is keyed by its own
// name, so FreeBSD and OpenBSD peers are two families rather than one.
function familyOf(os) {
    const key = String(os || '').toLowerCase();
    if (FAMILY_ORDER.includes(key)) return key;
    return key ? `other:${key}` : 'other';
}

function familyLabel(key, rawOs) {
    if (FAMILY_LABEL[key]) return FAMILY_LABEL[key];
    const name = key.startsWith('other:') ? key.slice('other:'.length) : '';
    // Own properties only: the name comes from the peer, and a plain lookup of
    // "constructor" or "__proto__" would hand back Object's own members.
    if (Object.hasOwn(OTHER_LABEL, name)) return OTHER_LABEL[name];
    return rawOs ? String(rawOs) : 'Other';
}

// "Debian GNU/Linux 13 (trixie)" -> "Debian GNU/Linux 13". A string scan rather
// than a regex: os_version comes from the peer, and an unanchored
// /\s*\([^)]*\)\s*$/ backtracks quadratically on long input.
function stripTrailingParenthetical(s) {
    const trimmed = s.trimEnd();
    if (!trimmed.endsWith(')')) return trimmed;
    const open = trimmed.lastIndexOf('(');
    // Only a single well-formed group: "Foo (a (b))" or "Foo (a) bar)" stay as reported.
    if (open < 0 || trimmed.slice(open + 1, -1).includes(')')) return trimmed;
    return trimmed.slice(0, open).trimEnd();
}

/**
 * Collapse noisy version strings into a release a person can scan.
 * Windows builds become Windows 11 / 10 / Server; Linux pretty names
 * drop the edition in parentheses and keep distro + major version.
 */
export function releaseLabel(os, osVersion) {
    const raw = String(osVersion || '').trim();
    const family = familyOf(os);

    if (family === 'windows') {
        const match = raw.match(/(\d+)\.(\d+)\.(\d+)/);
        if (!match) return 'version unknown';
        const build = parseInt(match[3], 10);
        if (build === 20348) return 'Windows Server 2022';
        if (build >= 22000) return 'Windows 11';
        if (build >= 10240) return 'Windows 10';
        return 'Windows';
    }

    if (family === 'macos') {
        const match = raw.match(/macOS\s+(\d+)/i);
        return match ? `macOS ${match[1]}` : (raw || 'macOS');
    }

    if (family === 'android') return 'Android';

    if (family === 'linux') {
        if (!raw) return 'Linux';
        const rules = [
            [/^Debian GNU\/Linux (\d+)/, 'Debian $1'],
            [/^Ubuntu (\d+\.\d+)/, 'Ubuntu $1'],
            [/^Linux Mint (\d+)/, 'Linux Mint $1'],
            [/^Fedora Linux (\d+)/, 'Fedora $1'],
            [/^Nobara Linux (\d+)/, 'Nobara $1'],
            [/^Pop!_OS (\d+\.\d+)/, 'Pop!_OS $1'],
            [/^NixOS (\d+\.\d+)/, 'NixOS $1'],
            [/^Alpine Linux v?(\d+\.\d+)/, 'Alpine $1'],
            [/^Zorin OS (\d+(?:\.\d+)?)/, 'Zorin OS $1'],
        ];
        for (const [pattern, template] of rules) {
            const match = raw.match(pattern);
            if (match) return template.replace('$1', match[1]);
        }
        // A name that is nothing but a parenthetical would otherwise become a blank row.
        return stripTrailingParenthetical(raw) || raw;
    }

    return raw || familyLabel(family, os);
}

function percent(count, total) {
    if (!total) return '0%';
    const pct = (count / total) * 100;
    if (pct > 0 && pct < 1) return '<1%';
    return `${Math.round(pct)}%`;
}

function emptyStateHTML() {
    return `
        <div class="empty-state">
            ${emptyStateIcon('<rect x="3" y="4" width="18" height="12" rx="2"/><path d="M8 20h8M12 16v4"/>')}
            <div>No operating-system data yet</div>
            <div style="color:var(--fn-muted);font-size:0.85em;margin-top:4px">
                OS appears when a peer sends its startup report
            </div>
        </div>`;
}

function aggregate() {
    const records = state.peerLifecycle?.peers || [];
    const families = new Map();

    for (const peer of records) {
        if (!peer.os || peer.os === 'unknown') continue;
        const key = familyOf(peer.os);
        let family = families.get(key);
        if (!family) {
            family = {
                key,
                label: familyLabel(key, peer.os),
                count: 0,
                releases: new Map(),
                arch: new Map(),
            };
            families.set(key, family);
        }
        family.count += 1;
        const release = releaseLabel(peer.os, peer.os_version);
        family.releases.set(release, (family.releases.get(release) || 0) + 1);
        const arch = peer.arch && peer.arch !== 'unknown' ? peer.arch : null;
        if (arch) family.arch.set(arch, (family.arch.get(arch) || 0) + 1);
    }

    const ordered = [...families.values()].sort((a, b) => {
        if (b.count !== a.count) return b.count - a.count;
        return a.label.localeCompare(b.label);
    });

    const arch = new Map();
    let reported = 0;
    for (const family of ordered) {
        reported += family.count;
        for (const [name, count] of family.arch) {
            arch.set(name, (arch.get(name) || 0) + count);
        }
    }

    return {
        families: ordered,
        arch: [...arch.entries()].sort((a, b) => b[1] - a[1]),
        reported,
        ring: state.initialStatePeers?.length || 0,
    };
}

function releaseRows(family) {
    const rows = [...family.releases.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
    const peak = rows.length ? rows[0][1] : 1;
    return rows.map(([label, count]) => {
        const width = Math.max(2, Math.round((count / peak) * 100));
        return `
            <div class="os-release">
                <span class="os-release-name">${escapeHtml(label)}</span>
                <span class="os-release-track"><span class="os-release-fill" style="width:${width}%"></span></span>
                <span class="os-release-count">${count}</span>
            </div>`;
    }).join('');
}

function render() {
    if (!container) return;

    const data = aggregate();
    if (data.reported === 0) {
        container.innerHTML = emptyStateHTML();
        return;
    }

    let html = `<div class="os-summary">${data.reported} reporting node${data.reported === 1 ? '' : 's'} told us their OS</div>`;
    if (data.ring > 0) {
        html += `<div class="os-note">From startup reports in this snapshot. ${data.ring} reporting nodes are on the ring; a node with no correlated startup report is not counted.</div>`;
    }

    html += `<div class="os-families">`;
    for (const family of data.families) {
        const color = FAMILY_COLOR[family.key] || FAMILY_COLOR.other;  // every other:* family shares one colour
        const width = Math.max(2, Math.round((family.count / data.reported) * 100));
        html += `
            <section class="os-family">
                <div class="os-family-head">
                    <span class="os-swatch" style="background:${color}"></span>
                    <span class="os-family-name">${escapeHtml(family.label)}</span>
                    <span class="os-family-count">${family.count}</span>
                    <span class="os-family-pct">${data.reported >= MIN_SAMPLES ? percent(family.count, data.reported) : ''}</span>
                </div>
                <div class="os-bar" role="img" aria-label="${escapeHtml(family.label)} ${family.count}">
                    <div class="os-bar-fill" style="width:${width}%;background:${color}"></div>
                </div>
                <div class="os-releases">${releaseRows(family)}</div>
            </section>`;
    }
    html += `</div>`;

    if (data.arch.length > 0) {
        const archTotal = data.arch.reduce((sum, [, count]) => sum + count, 0);
        html += `<div class="os-arch"><div class="os-arch-title">Architecture</div>`;
        for (const [name, count] of data.arch) {
            const width = Math.max(2, Math.round((count / archTotal) * 100));
            html += `
                <div class="os-arch-row">
                    <span class="os-arch-name">${escapeHtml(name)}</span>
                    <span class="os-release-track"><span class="os-release-fill os-arch-fill" style="width:${width}%"></span></span>
                    <span class="os-release-count">${count}</span>
                    <span class="os-family-pct">${archTotal >= MIN_SAMPLES ? percent(count, archTotal) : ''}</span>
                </div>`;
        }
        html += `</div>`;
    }

    container.innerHTML = html;
}

export function initOsPanel(el) {
    container = el;
    render();
}

export function destroyOsPanel() {
    container = null;
}

export function updateOsPanel() {
    if (container) render();
}
