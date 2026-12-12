"""Flask server: stable world identity across restarts, explicit password-protected wipe."""
import hashlib
import hmac
import json
import os
import secrets
import tempfile
import threading
import time
from pathlib import Path
from flask import Flask, jsonify, request, send_from_directory

app = Flask(__name__)
lock = threading.Lock()
state_path = Path(os.environ.get('WORLD_STATE_PATH') or Path(app.root_path) / '.world-state.json')
configured_path = bool(os.environ.get('WORLD_STATE_PATH'))


def default_world():
    # This identifier must not change on deploy or password changes.
    digest = hashlib.sha256(os.environ.get('WORLD_ID', 'DealBot-island-world-v1').encode()).hexdigest()
    return {'seed': int(digest[:12], 16) % 1000000, 'version': digest[12:28], 'wipe_at': 0}


def persist(value):
    state_path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix='.world-', suffix='.tmp', dir=state_path.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as out:
            json.dump(value, out, separators=(',', ':'))
            out.flush()
            os.fsync(out.fileno())
        os.replace(name, state_path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def load_world():
    try:
        with state_path.open(encoding='utf-8') as source:
            value = json.load(source)
    except FileNotFoundError:
        value = default_world()
        try:
            persist(value)
        except OSError:
            if configured_path:
                raise
            app.logger.warning('World file unavailable; browser-local restart protection remains active')
        return value
    if not (isinstance(value, dict) and type(value.get('seed')) is int
            and 0 <= value['seed'] < 1000000 and isinstance(value.get('version'), str)
            and value['version'] and type(value.get('wipe_at')) is int and value['wipe_at'] >= 0):
        raise RuntimeError('Invalid world-state file; restore it rather than resetting the world')
    return value


world = load_world()
last_wipe = float('-inf')


@app.get('/')
def index():
    return send_from_directory(app.root_path, 'index.html')


def world_response():
    response = jsonify(world.copy())
    response.headers['Cache-Control'] = 'no-store'
    return response


@app.get('/api/world')
def state():
    with lock:
        return world_response()


@app.post('/api/wipe')
def wipe():
    global last_wipe, world
    password = os.environ.get('WIPE_PASSWORD', '')
    payload = request.get_json(silent=True)
    supplied = str(payload.get('password', '')) if isinstance(payload, dict) else ''
    with lock:
        if time.monotonic() - last_wipe < 3:
            return jsonify(error='Подождите 3 секунды'), 429
        last_wipe = time.monotonic()
        if not password or not hmac.compare_digest(password.encode(), supplied.encode()):
            return jsonify(error='Неверный пароль'), 403
        new_seed = secrets.randbelow(1000000)
        while new_seed == world['seed']:
            new_seed = secrets.randbelow(1000000)
        updated = {'seed': new_seed, 'version': secrets.token_hex(8),
                   'wipe_at': max(time.time_ns() // 1_000_000, world['wipe_at'] + 1)}
        try:
            persist(updated)
        except OSError:
            if configured_path:
                app.logger.exception('Unable to persist wipe')
                return jsonify(error='Не удалось сохранить новый мир; вайп отменён'), 503
            app.logger.warning('Wipe stored in memory; browser-local restart protection remains active')
        world = updated
        return world_response()


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=int(os.environ.get('PORT', 10000)))
