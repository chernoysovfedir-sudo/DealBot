import os
from pathlib import Path
from flask import Flask, send_from_directory, jsonify

BASE = Path(__file__).resolve().parent
app = Flask(__name__, static_folder=None)

@app.get('/')
def index():
    response = send_from_directory(BASE, 'index.html')
    response.headers['Cache-Control'] = 'no-cache'
    return response

@app.get('/health')
def health():
    return jsonify(status='ok', version='1.0')

if __name__ == '__main__':
    app.run(
        host='0.0.0.0',
        port=int(os.environ.get('PORT', '10000'))
    )
