"""The notice wording and where the date marker is drawn."""
import os
import shutil
import subprocess

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
pytestmark = pytest.mark.skipif(shutil.which("node") is None,
                                reason="node is required to import js/optin.js")

SCRIPT = """
import assert from 'node:assert';
import { state } from './js/state.js';
import { noticeText, flipMarker } from './js/optin.js';
globalThis.document = { documentElement: {} };
globalThis.getComputedStyle = () => ({ getPropertyValue: () => '' });
for (const t of [noticeText(null), noticeText(1797768000e9)]) {
    assert(!/anonym|\u2014/i.test(t));
}
assert(noticeText(null).includes('will send data only'));
assert(noticeText(1797768000e9).includes('Since December 20, 2026'));
const day = 86400e3, start = 1797768000e3;
function draw(sinceMs) {
    let drawn = 0;
    state.optInSinceNs = sinceMs * 1e6;
    const ctx = new Proxy({ measureText: () => ({ width: 10 }) },
        { get: (o, k) => o[k] || (k === 'fillText' ? () => drawn++ : () => {}) });
    flipMarker.afterDatasetsDraw({
        data: { labels: [new Date(start), new Date(start + day)] }, ctx,
        scales: { x: { type: 'time', getPixelForValue: () => 5 } },
        chartArea: { top: 0, bottom: 10, right: 100 },
    });
    return drawn;
}
assert.equal(draw(start + day / 2), 1);
assert.equal(draw(start - 1), 0);
assert.equal(draw(start + 2 * day), 0);
"""


def test_notice_and_marker():
    proc = subprocess.run(["node", "--input-type=module", "-e", SCRIPT], cwd=REPO,
                          capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, proc.stderr
