// Verify native Chromium WebSockets after HTTP/3 discovery via Alt-Svc.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomUUID, X509Certificate } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const [originArg, udpPort, leafPath] = process.argv.slice(2);
assert.ok(originArg && /^\d+$/.test(udpPort), 'Usage: websocket_browser.mjs <https-origin> <udp-port> [pilot-leaf.pem]');
const { origin, protocol, host } = new URL(originArg);
assert.equal(protocol, 'https:');
const chromePath = process.env.CHROME_BIN ?? (process.platform === 'darwin'
    ? '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'
    : 'google-chrome');
let pilotOptions = [];
if (leafPath) {
    assert.equal(new URL(origin).hostname, 'localhost');
    const leaf = new X509Certificate(await readFile(leafPath));
    const spki = createHash('sha256').update(leaf.publicKey.export({ type: 'spki', format: 'der' })).digest('base64');
    pilotOptions = [
        '--no-proxy-server', '--enable-quic', '--enable-features=EnableWebsocketsOverHttp3',
        '--host-resolver-rules=MAP localhost 127.0.0.1, MAP * ~NOTFOUND',
        // Chromium permits a private QUIC root for localhost. Port 1 is unused.
        '--origin-to-force-quic-on=localhost:1',
        '--ignore-certificate-errors-spki-list=' + spki,
    ];
}
const profile = await mkdtemp(join(tmpdir(), 'ocip-chrome-'));
const netLog = join(profile, 'net-log.json');
const chrome = spawn(chromePath, [
    '--headless', '--no-first-run', '--no-default-browser-check',
    '--disable-background-networking', '--log-net-log=' + netLog, ...pilotOptions,
    '--remote-debugging-port=0', '--user-data-dir=' + profile,
    'about:blank',
], { stdio: ['ignore', 'ignore', 'pipe'] });
let diagnostics = '';
chrome.stderr.on('data', chunk => { diagnostics = (diagnostics + chunk).slice(-4000); });
let launchError;
chrome.on('error', error => { launchError = error; });

async function waitFor(get, label, timeout = 10000) {
    const deadline = Date.now() + timeout;
    do {
        const value = await get();
        if (value) return value;
        await delay(80);
    } while (Date.now() < deadline);
    throw new Error(label);
}

async function verifyInPage(runId) {
    function session(label, action) {
        document.cookie = 'ocip_browser=' + runId + '-' + label + '; Path=/; Secure; SameSite=Strict';
        const url = new URL('/ws', location.href);
        url.protocol = 'wss:';
        return new Promise((resolve, reject) => {
            const ws = new WebSocket(url);
            ws.binaryType = 'arraybuffer';
            const received = [];
            const timer = setTimeout(() => {
                ws.close();
                reject(new Error(label + ' timed out'));
            }, 7000);
            ws.onopen = () => ws.send(action);
            ws.onmessage = event => {
                const value = typeof event.data === 'string' ? event.data : [...new Uint8Array(event.data)];
                received.push(value);
                if (label.startsWith('clean') || label.startsWith('audit')) ws.close(1000);
            };
            ws.onclose = event => {
                clearTimeout(timer);
                resolve({ label, code: event.code, received });
            };
        });
    }

    const cases = [];
    cases.push(await session('clean-text', 'browser echo'));
    cases.push(await session('clean-binary', new Uint8Array([0, 255, 42])));
    cases.push(await session('upload-text', 'blockedéupload'));
    cases.push(await session('upload-binary', new TextEncoder().encode('blockedéupload')));
    cases.push(await session('download-text', 'origin-emit-blocked'));
    cases.push(await session('download-binary', 'origin-emit-blocked-binary'));
    for (const label of ['clean-text', 'clean-binary', 'upload-text', 'upload-binary']) {
        cases.push(await session('audit-' + label, 'audit:ocip_browser=' + runId + '-' + label));
    }
    return cases;
}

let socket;
let sessionCount;
try {
    const port = await waitFor(async () => {
        if (launchError) throw launchError;
        try {
            return (await readFile(join(profile, 'DevToolsActivePort'), 'utf8')).split('\n')[0];
        } catch (error) {
            if (error.code !== 'ENOENT') throw error;
        }
    }, 'Chrome did not start: ' + diagnostics);
    const debug = 'http://127.0.0.1:' + port;
    const version = await (await fetch(debug + '/json/version')).json();
    const target = (await (await fetch(debug + '/json/list')).json()).find(tab => tab.type === 'page');
    socket = new WebSocket(target.webSocketDebuggerUrl);
    await Promise.race([once(socket, 'open'), delay(5000).then(() => { throw new Error('DevTools connection timed out'); })]);
    let id = 0;
    const pending = new Map();
    const responses = [];
    const receivedFrames = [];
    const handshakes = [];
    socket.onmessage = event => {
        const msg = JSON.parse(event.data);
        pending.get(msg.id)?.(msg);
        if (msg.method === 'Network.responseReceived') responses.push(msg.params.response);
        if (msg.method === 'Network.webSocketHandshakeResponseReceived') handshakes.push(msg.params);
        if (msg.method === 'Network.webSocketFrameReceived') receivedFrames.push(msg.params);
    };
    function cdp(method, params = {}) {
        return new Promise((resolve, reject) => {
            const callId = ++id;
            const timeout = setTimeout(() => {
                pending.delete(callId);
                reject(new Error(method + ' timed out'));
            }, 90000);
            pending.set(callId, response => {
                clearTimeout(timeout);
                pending.delete(callId);
                if (response.error) reject(new Error(JSON.stringify(response.error)));
                else resolve(response.result);
            });
            socket.send(JSON.stringify({ id: callId, method, params }));
        });
    }
    async function evaluate(expression) {
        const result = await cdp('Runtime.evaluate', { expression, awaitPromise: true, returnByValue: true });
        if (result.exceptionDetails) throw new Error(result.exceptionDetails.exception.description);
        return result.result.value;
    }

    await cdp('Network.enable');
    await cdp('Page.enable');
    const navigation = await cdp('Page.navigate', { url: origin + '/' });
    assert.equal(navigation.errorText, undefined, diagnostics);
    const initial = await waitFor(() => responses.find(r => r.url === origin + '/'), 'missing initial HTTPS response');
    assert.equal(initial.protocol, 'h2');
    if (!leafPath) assert.equal(initial.securityState, 'secure');
    assert.equal(initial.headers['alt-svc'], 'h3=":' + udpPort + '"; ma=300');
    await waitFor(() => evaluate('document.readyState === "complete" && location.protocol === "https:"'), 'pilot page did not load');
    const http3 = await waitFor(async () => {
        const path = '/?warm=' + randomUUID();
        const protocol = await evaluate(`(async () => {
            const response = await fetch(${JSON.stringify(path)}, { cache: 'no-store' });
            await response.text();
            return performance.getEntriesByName(response.url).at(-1)?.nextHopProtocol;
        })()`);
        return protocol === 'h3';
    }, 'Chrome did not switch from h2 to h3 after Alt-Svc', 15000);
    assert.ok(http3);
    console.log('Verified ' + version.Browser + ' discovered h3 via Alt-Svc on an initial h2 response');

    const cases = await evaluate('(' + verifyInPage.toString() + ')(' + JSON.stringify(randomUUID()) + ')');
    assert.deepEqual(cases.slice(0, 2).map(c => [c.code, c.received]), [[1000, ['browser echo']], [1000, [[0, 255, 42]]]]);
    assert.deepEqual(cases.slice(2, 6).map(c => [c.code, c.received]), Array.from({ length: 4 }, () => [1008, []]));
    assert.deepEqual(cases.slice(6).map(c => [c.code, c.received]), [[1000, ['1']], [1000, ['1']], [1000, ['0']], [1000, ['0']]]);
    assert.equal(handshakes.length, cases.length);
    for (const { response } of handshakes) assert.equal(response.status, 200);
    for (const { requestId } of handshakes.slice(2, 6)) {
        assert.equal(receivedFrames.filter(frame => frame.requestId === requestId &&
            [0, 1, 2].includes(frame.response.opcode)).length, 0);
    }
    sessionCount = cases.length;
} finally {
    socket?.close();
    if (chrome.pid && chrome.exitCode === null && !chrome.signalCode) {
        const exited = once(chrome, 'exit');
        chrome.kill();
        await exited;
    }
    try {
        if (sessionCount) {
            const { constants, events } = JSON.parse(await readFile(netLog, 'utf8'));
            const streamEvents = events.filter(event => event.type === constants.logEventTypes.HTTP3_HEADERS_SENT);
            const expectedHeaders = [':method: CONNECT', ':authority: ' + host, ':path: /ws', ':protocol: websocket'];
            const extendedConnects = streamEvents.filter(event =>
                expectedHeaders.every(header => event.params.headers.includes(header)));
            assert.equal(extendedConnects.length, sessionCount, 'Chrome did not send every WebSocket CONNECT over HTTP/3');
            console.log('Verified ' + sessionCount + ' HTTP/3 WebSocket sessions, clean text/binary replies and both block directions');
        }
    } finally {
        await rm(profile, { recursive: true, force: true });
    }
}
