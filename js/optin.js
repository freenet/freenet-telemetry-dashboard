/**
 * What the reader needs to know now that sharing telemetry is a choice
 * (freenet-core#6516): the notice, the date marker on time series, and joins
 * through our gateways by version.
 */

import { state } from './state.js';

/** Fewer results than this and a percentage says more than the data does. */
export const MIN_SAMPLES = 5;

function dayText(ns) {
    return new Date(ns / 1e6).toLocaleDateString('en-US', {
        month: 'long', day: 'numeric', year: 'numeric', timeZone: 'America/Chicago',
    });
}

export function noticeText(sinceNs) {
    const lead = 'This page shows the Freenet nodes that send us data, not the whole network. ';
    const change = sinceNs
        ? `Since ${dayText(sinceNs)}, a node running version 0.2.178 or later sends data only if its owner turns sharing on. Counts fall as nodes update. `
        : 'From version 0.2.178, a node will send data only if its owner turns sharing on, so the counts here will fall. ';
    return lead + change + 'The fall is not an outage.';
}

export function renderNotice() {
    const el = document.getElementById('sample-notice');
    if (el) el.textContent = noticeText(state.optInSinceNs);
}

export function renderGatewayJoins() {
    const el = document.getElementById('gateway-joins');
    const data = state.gatewayJoins;
    if (!el || !data) return;
    el.replaceChildren();
    const add = (parent, tag, cls, text) => {
        const node = parent.appendChild(document.createElement(tag));
        if (cls) node.className = cls;
        if (text != null) node.textContent = text;
        return node;
    };
    add(el, 'div', 'joins-title', 'Joins through our gateways, last 7 days');
    add(el, 'div', 'sample-note', 'Our gateways count every node that joins through them, '
        + 'whether or not it shares data. These are joins, not different nodes: a node that '
        + 'restarts or reconnects is counted again. "<5" means fewer than five.'
        + (data.since_ns ? ` Counting since ${dayText(data.since_ns)}.` : ''));
    if (!data.rows.length) {
        add(el, 'div', 'sample-note', 'No gateway reports yet.');
        return;
    }
    const names = { older: 'older versions', newer: 'newer versions', unknown: 'version unknown' };
    const table = add(el, 'table', 'joins-table');
    const head = add(table, 'tr');
    add(head, 'th', null, 'Version');
    add(head, 'th', null, 'Joins');
    for (const row of data.rows) {
        const tr = add(table, 'tr');
        add(tr, 'td', null, names[row.version] || row.version);
        add(tr, 'td', null, row.joins);
    }
}

/** Chart.js plugin: a dashed line where sharing became optional. */
export const flipMarker = {
    id: 'flipMarker',
    afterDatasetsDraw(chart) {
        const since = state.optInSinceNs;
        const labels = chart.data.labels;
        if (!since || !labels?.length) return;
        const ms = since / 1e6;
        const i = labels.findIndex(d => d.getTime() >= ms);
        // Before the window, or after it: nothing to mark.
        if (i < 0 || (i === 0 && labels[0].getTime() > ms + 24 * 3600 * 1000)) return;
        const scale = chart.scales.x;
        const x = scale.getPixelForValue(scale.type === 'category' ? i : labels[i].getTime());
        const { top, bottom, right } = chart.chartArea;
        const ctx = chart.ctx;
        const color = getComputedStyle(document.documentElement).getPropertyValue('--fn-warning').trim() || '#b8860b';
        const text = 'Sharing became optional';
        ctx.save();
        ctx.strokeStyle = color;
        ctx.fillStyle = color;
        ctx.setLineDash([4, 4]);
        ctx.beginPath();
        ctx.moveTo(x, top);
        ctx.lineTo(x, bottom);
        ctx.stroke();
        ctx.font = "11px 'IBM Plex Mono', monospace";
        const fits = x + 6 + ctx.measureText(text).width < right;
        ctx.textAlign = fits ? 'left' : 'right';
        ctx.fillText(text, fits ? x + 6 : x - 6, top + 11);
        ctx.restore();
    },
};
