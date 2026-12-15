"""Regression tests for Freenet design language adoption on the dashboard.

Pins:
- Zero third-party font or brand-logo runtime requests in index.html and css/.
- Local vendored brand mark, font binaries, licenses, and importmap targets exist.
- js/utils.js theme/alpha helpers handle hex, rgb/rgba, hsl/hsla, and invalid inputs.
- Modified JS modules can be imported in Node.js without throwing ReferenceError on window.
"""
import json
import os
import re
import shutil
import subprocess

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NODE = shutil.which("node")


def read_repo(relpath):
    with open(os.path.join(REPO, relpath), "r", encoding="utf-8") as f:
        return f.read()


def test_no_remote_fonts_or_remote_logo():
    html = read_repo("index.html")
    assert "fonts.googleapis.com" not in html
    assert "fonts.gstatic.com" not in html
    assert "freenet.org/freenet_logo.svg" not in html

    css_dir = os.path.join(REPO, "css")
    for name in os.listdir(css_dir):
        if not name.endswith(".css"):
            continue
        text = read_repo(os.path.join("css", name))
        assert "fonts.googleapis.com" not in text, name
        assert "fonts.gstatic.com" not in text, name
        assert "backdrop-filter" not in text, name


def test_vendored_assets_and_importmap_targets_exist():
    html = read_repo("index.html")
    assert 'src="assets/freenet-logo.svg"' in html
    assert os.path.isfile(os.path.join(REPO, "assets", "freenet-logo.svg"))

    fonts_css = read_repo("css/fonts.css")
    font_urls = re.findall(r'url\(["\']?([^"\')]+)["\']?\)', fonts_css)
    assert font_urls, "expected @font-face url() entries in css/fonts.css"
    for rel in font_urls:
        resolved = os.path.normpath(os.path.join(REPO, "css", rel))
        assert os.path.isfile(resolved), f"missing font binary: {rel}"

    for lic in ("OFL-Inter.txt", "OFL-IBMPlexMono.txt"):
        assert os.path.isfile(os.path.join(REPO, "fonts", lic))

    # Every importmap entry must point to a real JS file with a cache-busting query
    m = re.search(
        r'<script\s+type="importmap">\s*(\{.*?\})\s*</script>',
        html,
        flags=re.DOTALL,
    )
    assert m, "expected <script type='importmap'> in index.html"
    importmap = json.loads(m.group(1))
    imports = importmap["imports"]
    js_files = sorted(f for f in os.listdir(os.path.join(REPO, "js")) if f.endswith(".js"))
    for name in js_files:
        spec = f"./js/{name}"
        assert spec in imports, f"js/{name} missing from index.html importmap"
    for spec, target in imports.items():
        path_only, sep, query = target.partition("?")
        assert sep == "?" and query.startswith("v="), f"unversioned importmap target: {target}"
        assert os.path.isfile(os.path.join(REPO, path_only)), f"missing target for {spec}: {target}"


@pytest.mark.skipif(NODE is None and not os.environ.get("CI"),
                    reason="node is required to test JS modules")
def test_utils_theme_and_alpha_helpers():
    script = """
import assert from 'node:assert/strict';
import {
    isLightMode,
    prefersReducedMotion,
    withAlpha,
    getThemePalette,
    emptyStateIcon,
} from './js/utils.js';

assert.equal(isLightMode(), true);
assert.equal(prefersReducedMotion(), false);

// Hex 3/4/6/8 digits
assert.equal(withAlpha('#123', 0.5), 'rgba(17, 34, 51, 0.5)');
assert.equal(withAlpha('#123f', 0.25), 'rgba(17, 34, 51, 0.25)');
assert.equal(withAlpha('#245F73', 0.4), 'rgba(36, 95, 115, 0.4)');
assert.equal(withAlpha('#245F7380', 0.2), 'rgba(36, 95, 115, 0.2)');

// rgb/rgba comma and CSS Color 4 space syntax
assert.equal(withAlpha('rgb(10, 20, 30)', 0.5), 'rgba(10, 20, 30, 0.5)');
assert.equal(withAlpha('rgba(10, 20, 30, 0.9)', 0.1), 'rgba(10, 20, 30, 0.1)');
assert.equal(withAlpha('rgb(10 20 30 / 0.8)', 0.3), 'rgba(10, 20, 30, 0.3)');

// hsl/hsla comma and space syntax
assert.equal(withAlpha('hsl(180, 40%, 50%)', 0.2), 'hsla(180, 40%, 50%, 0.2)');
assert.equal(withAlpha('hsl(180 40% 50% / 0.9)', 0.2), 'hsla(180, 40%, 50%, 0.2)');

// Malformed or non-string inputs never produce NaN or throw
assert.equal(withAlpha('#zzzzzz', 0.5).includes('NaN'), false);
assert.equal(withAlpha(null, 0.5), 'rgba(36, 95, 115, 0.5)');
assert.equal(withAlpha(123, 0.5), 'rgba(36, 95, 115, 0.5)');

// Alpha clamping and non-finite fallback
assert.equal(withAlpha('#245F73', -0.5), 'rgba(36, 95, 115, 0)');
assert.equal(withAlpha('#245F73', 2.5), 'rgba(36, 95, 115, 1)');
assert.equal(withAlpha('#245F73', Number.NaN), 'rgba(36, 95, 115, 1)');

const pal = getThemePalette();
assert.equal(pal.canvas, '#F7F8F6');
assert.equal(pal.text, '#173442');

const svg = emptyStateIcon('<circle cx="12" cy="12" r="9"/>');
assert.ok(svg.includes('class="empty-state-icon"'));
assert.ok(svg.includes('aria-hidden="true"'));
"""
    proc = subprocess.run(
        [NODE, "--input-type=module", "-e", script],
        cwd=REPO, capture_output=True, text=True, check=False, timeout=30,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.skipif(NODE is None and not os.environ.get("CI"),
                    reason="node is required to test JS module imports")
def test_theme_modules_import_safely_in_node():
    # Ensure module-level themechange listeners do not throw when window is undefined.
    script = """
for (const mod of [
    './js/utils.js',
    './js/optin.js',
    './js/os.js',
    './js/resources.js',
    './js/timeline.js',
    './js/transfers.js',
    './js/metrics.js',
    './js/versions.js',
    './js/topology.js',
    './js/contract-tree.js',
]) {
    await import(mod);
}
"""
    proc = subprocess.run(
        [NODE, "--input-type=module", "-e", script],
        cwd=REPO, capture_output=True, text=True, check=False, timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
