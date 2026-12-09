import os, secrets, threading, time, hmac
from flask import Flask, jsonify, request, send_from_directory
app = Flask(__name__)
lock = threading.Lock()
world = {'seed': secrets.randbelow(1000000), 'version': secrets.token_hex(8)}
last_wipe = 0
@app.get('/')
def index():
    return send_from_directory(app.root_path, 'index.html')
@app.get('/api/world')
def state():
    with lock: return jsonify(world.copy())
@app.post('/api/wipe')
def wipe():
    global last_wipe
    password = os.environ.get('WIPE_PASSWORD', '')
    supplied = str((request.get_json(silent=True) or {}).get('password', ''))
    with lock:
        if time.monotonic() - last_wipe < 3: return jsonify(error='Подождите 3 секунды'), 429
        last_wipe = time.monotonic()
        if not password or not hmac.compare_digest(password.encode(), supplied.encode()): return jsonify(error='Неверный пароль'), 403
        world.update(seed=secrets.randbelow(1000000), version=secrets.token_hex(8))
        return jsonify(world.copy())
if __name__ == '__main__':
    app.run(host='0.0.0.0', port=int(os.environ.get('PORT', 10000)))
