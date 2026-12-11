"""Headless Singapore Cloud Runner for Xiaomi Bootloader Unlock."""

from __future__ import annotations

import os
import re
import secrets
import socket
import threading
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import ntplib
import urllib3
from flask import Flask, jsonify, request

API_BASE = 'https://sgp-api.buy.mi.com/bbs/api/global'
BEIJING = timezone(timedelta(hours=8))
SPIN_SECONDS = 0.03

app = Flask(__name__)
http = urllib3.PoolManager(maxsize=8, retries=False, timeout=urllib3.Timeout(connect=2.5, read=8))

STATE = {
    'status': 'idle',
    'armed': False,
    'target_beijing': None,
    'ping_ms': None,
    'logs': [],
}
CANCEL_EVENT = threading.Event()
LOCK = threading.Lock()


def log(msg: str):
    stamp = datetime.now(BEIJING).strftime('%H:%M:%S.%f')[:-3] + ' CST'
    line = f'[{stamp}] {msg}'
    print(line, flush=True)
    with LOCK:
        STATE['logs'].append(line)
        STATE['logs'] = STATE['logs'][-60:]


def measure_ping_ms(samples=5):
    host = urlparse(API_BASE).hostname
    rtts = []
    try:
        addr = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)[0]
    except OSError:
        return None
    for _ in range(samples):
        t0 = time.monotonic()
        try:
            with socket.socket(addr[0], addr[1], addr[2]) as s:
                s.settimeout(1.0)
                s.connect(addr[4])
            rtts.append((time.monotonic() - t0) * 1000.0)
        except OSError:
            continue
    if not rtts:
        return None
    rtts.sort()
    return round(rtts[len(rtts) // 2], 1)


def sync_ntp():
    client = ntplib.NTPClient()
    samples = []
    for server in ('time.google.com', 'time.cloudflare.com', 'pool.ntp.org'):
        try:
            resp = client.request(server, version=3, timeout=1.5)
            wall, anchor = time.time(), time.monotonic()
            if 0 <= resp.delay <= 1.0:
                samples.append((wall + resp.offset, anchor, resp.delay))
        except Exception:
            continue
    if not samples:
        raise RuntimeError('NTP sync failed')
    common = time.monotonic()
    best_ts, _ = min(((utc + common - anchor, delay) for utc, anchor, delay in samples), key=lambda x: x[1])
    return best_ts, common


def headers_for(token: str, device_id: str, post=False):
    h = {
        'Cookie': f'new_bbs_serviceToken={token};versionCode=500411;versionName=5.4.11;deviceId={device_id};',
        'Accept': 'application/json',
        'User-Agent': 'okhttp/4.12.0',
    }
    if post:
        h['Content-Type'] = 'application/json; charset=utf-8'
    return h


def check_status(token: str, device_id: str):
    resp = None
    try:
        resp = http.request('GET', API_BASE + '/user/bl-switch/state', headers=headers_for(token, device_id))
        return resp.status, resp.data.decode('utf-8', errors='replace')
    except Exception as exc:
        return 0, str(exc)
    finally:
        if resp:
            resp.release_conn()


def fire_apply(token: str, device_id: str):
    resp = None
    try:
        resp = http.request(
            'POST',
            API_BASE + '/apply/bl-auth',
            headers=headers_for(token, device_id, post=True),
            body=b'{"is_retry":true}',
        )
        return resp.status, resp.data.decode('utf-8', errors='replace')
    except Exception as exc:
        return 0, f'Timeout/Error: {exc}'
    finally:
        if resp:
            resp.release_conn()


def wait_until(target_ts: float, ref_ts: float, ref_mono: float):
    while not CANCEL_EVENT.is_set():
        now = ref_ts + (time.monotonic() - ref_mono)
        rem = target_ts - now
        if rem <= 0:
            return True
        if rem > SPIN_SECONDS:
            CANCEL_EVENT.wait(min(rem - SPIN_SECONDS, 1.0))
    return False


def scheduler_worker(token: str, shots: int, lead_ms: float, spacing_ms: float):
    device_id = secrets.token_hex(20).upper()
    try:
        log('Syncing NTP atomic clock...')
        ref_ts, ref_mono = sync_ntp()
        now_dt = datetime.fromtimestamp(ref_ts, BEIJING)
        target_dt = (now_dt + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        target_ts = target_dt.timestamp()

        with LOCK:
            STATE['armed'] = True
            STATE['status'] = 'armed'
            STATE['target_beijing'] = target_dt.strftime('%Y-%m-%d 00:00:00 CST')

        log(f'Armed for {STATE["target_beijing"]} | Shots={shots} | Lead={lead_ms}ms')

        # 90s before midnight: re-sync NTP
        if not wait_until(target_ts - 90, ref_ts, ref_mono):
            log('Cancelled.')
            return
        log('Re-syncing NTP clock (T-90s)...')
        ref_ts, ref_mono = sync_ntp()

        # 15s before midnight: preflight status & socket warm
        if not wait_until(target_ts - 15, ref_ts, ref_mono):
            log('Cancelled.')
            return
        code, body = check_status(token, device_id)
        log(f'Preflight T-15s (HTTP {code}): {body[:180]}')

        fire_ts = target_ts - (lead_ms / 1000.0)

        # 2.5s before fire: final TLS keep-alive pulse
        if wait_until(fire_ts - 2.5, ref_ts, ref_mono):
            log('Final TLS keep-alive pulse (T-2.5s)...')
            for _ in range(shots):
                threading.Thread(target=check_status, args=(token, device_id), daemon=True).start()

        def shoot(idx: int):
            log(f'Firing shot {idx}/{shots}...')
            sc, sbody = fire_apply(token, device_id)
            log(f'Shot {idx} result (HTTP {sc}): {sbody[:220]}')

        threads = []
        for i in range(shots):
            if not wait_until(fire_ts + (i * spacing_ms / 1000.0), ref_ts, ref_mono):
                return
            t = threading.Thread(target=shoot, args=(i + 1,), daemon=True)
            t.start()
            threads.append(t)

        for t in threads:
            t.join(timeout=10.0)
        log('Burst complete.')
    except Exception as exc:
        log(f'Worker error: {exc}')
    finally:
        with LOCK:
            STATE['armed'] = False
            STATE['status'] = 'finished'


@app.route('/')
def index():
    ping = measure_ping_ms(3)
    with LOCK:
        STATE['ping_ms'] = ping
    return jsonify({
        'service': 'Xiaomi Unlock SG Runner (TikTok: pengiiii4326)',
        'sg_ping_ms': ping,
        'state': STATE,
        'endpoints': {
            'arm': '/arm?shots=1&lead_ms=5',
            'cancel': '/cancel',
            'status': '/status',
        },
    })


@app.route('/arm')
def arm():
    token = os.environ.get('MI_TOKEN', '').strip()
    if not token:
        return jsonify({'error': 'MI_TOKEN environment variable is missing'}), 400
    with LOCK:
        if STATE['armed']:
            return jsonify({'message': 'Already armed', 'state': STATE})
    shots = max(1, min(int(request.args.get('shots', 1)), 3))
    lead_ms = max(0.0, min(float(request.args.get('lead_ms', 5.0)), 300.0))
    spacing_ms = max(50.0, min(float(request.args.get('spacing_ms', 120.0)), 500.0))
    CANCEL_EVENT.clear()
    threading.Thread(target=scheduler_worker, args=(token, shots, lead_ms, spacing_ms), daemon=True).start()
    return jsonify({'message': f'Armed {shots} shot(s) with {lead_ms}ms lead'})


@app.route('/cancel')
def cancel():
    CANCEL_EVENT.set()
    with LOCK:
        STATE['armed'] = False
        STATE['status'] = 'cancelled'
    return jsonify({'message': 'Cancelled'})


@app.route('/status')
def status():
    return jsonify(STATE)


if __name__ == '__main__':
    port = int(os.environ.get('PORT', 10000))
    app.run(host='0.0.0.0', port=port)