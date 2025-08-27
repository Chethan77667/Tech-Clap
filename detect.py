from clapDetector import ClapDetector, printDeviceInfo
import time
import msvcrt  # for key press detection on Windows
import threading
import queue
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socket
import sys

printDeviceInfo()

thresholdBias = 4000
lowcut = 200
highcut = 3200

# 🔧 Instant mode: fixed thresholds, no averaging
clapDetector = ClapDetector(
    inputDevice=1,
    logLevel=30,
    bufferLength=512,
    initialVolumeThreshold=0,    # no waiting for baseline
    debounceTimeFactor=0.05,     # quick reaction
    volumeAverageFactor=1.0      # no averaging, instant detection
)
clapDetector.initAudio()

print("⚡ Instant mode active. Start clapping! (Press 'q' to stop)")

# =========================
# SSE CLAP BROADCAST SERVER
# =========================

CLIENTS_LOCK = threading.Lock()
CLIENTS = set()


class SSEClient:
    def __init__(self):
        self.queue = queue.Queue()
        self.alive = True


class SSEHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        # Reduce console noise; comment this out to debug HTTP logs
        return

    def _send_sse_headers(self):
        self.send_response(HTTPStatus.OK)
        self.send_header('Content-Type', 'text/event-stream')
        self.send_header('Cache-Control', 'no-cache')
        self.send_header('Connection', 'keep-alive')
        self.send_header('Access-Control-Allow-Origin', '*')
        self.end_headers()

    def do_GET(self):
        if self.path == '/health':
            self.send_response(HTTPStatus.OK)
            self.send_header('Access-Control-Allow-Origin', '*')
            self.send_header('Content-Type', 'text/plain; charset=utf-8')
            self.end_headers()
            self.wfile.write(b"ok")
            return
        if self.path != '/events':
            self.send_response(HTTPStatus.NOT_FOUND)
            self.end_headers()
            return

        self._send_sse_headers()

        client = SSEClient()
        with CLIENTS_LOCK:
            CLIENTS.add(client)

        try:
            # Initial hello to establish stream in some proxies
            self.wfile.write(b": connected\n\n")
            self.wfile.flush()

            while client.alive:
                try:
                    msg = client.queue.get(timeout=15.0)
                except queue.Empty:
                    # Heartbeat to keep connection alive
                    self.wfile.write(b": keep-alive\n\n")
                    self.wfile.flush()
                    continue

                if msg == 'clap':
                    self.wfile.write(b"event: clap\n")
                    self.wfile.write(b"data: 1\n\n")
                    self.wfile.flush()
                else:
                    # Generic message
                    payload = (f"data: {msg}\n\n").encode('utf-8')
                    self.wfile.write(payload)
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            client.alive = False
            with CLIENTS_LOCK:
                if client in CLIENTS:
                    CLIENTS.remove(client)


def start_sse_server(host: str = '127.0.0.1', port: int = 8000):
    try:
        server = ThreadingHTTPServer((host, port), SSEHandler)
    except OSError as e:
        print(f"⚠️  Could not start SSE server on {host}:{port} ({e}). Continuing without web broadcasting.")
        return None

    def _serve():
        printable_host = 'localhost' if host in ('127.0.0.1', '0.0.0.0') else host
        print(f"🌐 SSE server running at http://{printable_host}:{port}/events (CORS enabled)")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass

    t = threading.Thread(target=_serve, daemon=True)
    t.start()
    return server


def broadcast_clap():
    with CLIENTS_LOCK:
        targets = list(CLIENTS)
    for client in targets:
        try:
            client.queue.put_nowait('clap')
        except Exception:
            client.alive = False

clap_count = 0
last_clap_time = 0
min_interval = 0.05  # prevent double-counting same clap

# Start SSE server
sse_server = start_sse_server()

try:
    while True:
        audioData = clapDetector.getAudio()

        clapDetector.currentSampleTime = clapDetector.convertToCircularTime(
            clapDetector.currentSampleTime + clapDetector.bufferLength
        )

        if clapDetector.isClap(
            clapDetector.currentSampleTime,
            thresholdBias=thresholdBias,
            lowcut=lowcut,
            highcut=highcut
        ):
            now = time.time()
            if now - last_clap_time >= min_interval:
                clap_count += 1
                print("👏", end=" ", flush=True)
                broadcast_clap()
                last_clap_time = now

        # Press 'q' to quit
        if msvcrt.kbhit():
            key = msvcrt.getch()
            if key and key.lower() == b'q':
                print("\n👋 Exiting on user request.")
                break

        time.sleep(0.001)

except KeyboardInterrupt:
    print("\nExited gracefully")
finally:
    clapDetector.stop()
