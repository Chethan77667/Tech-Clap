from flask import Flask, Response, send_file, send_from_directory, stream_with_context, make_response
import requests

# This Flask app serves index.html and proxies Server-Sent Events from detect.py
# Ensure detect.py is running, which starts an SSE server at http://127.0.0.1:8000/events

app = Flask(__name__, static_folder=None)


@app.route('/')
def root():
    return send_file('index.html')
@app.route('/static/<path:filename>')
def static_files(filename: str):
    # Serve files from local 'static' directory for audio assets
    return send_from_directory('static', filename)



@app.route('/health')
def health():
    try:
        r = requests.get('http://127.0.0.1:8000/health', timeout=1.5)
        ok = (r.status_code == 200 and r.text.strip() == 'ok')
    except Exception:
        ok = False
    status = 200 if ok else 503
    return make_response(('ok' if ok else 'down', status, {
        'Access-Control-Allow-Origin': '*',
        'Cache-Control': 'no-cache'
    }))


@app.route('/events')
def events():
    def generator():
        with requests.get('http://127.0.0.1:8000/events', stream=True) as r:
            r.raise_for_status()
            for line in r.iter_lines(decode_unicode=True):
                if line is None:
                    continue
                yield f"{line}\n"
    headers = {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        'Connection': 'keep-alive',
        'Access-Control-Allow-Origin': '*'
    }
    return Response(stream_with_context(generator()), headers=headers)


if __name__ == '__main__':
    # Run Flask on default port 5000
    app.run(host='127.0.0.1', port=5000, debug=False, threaded=True)


