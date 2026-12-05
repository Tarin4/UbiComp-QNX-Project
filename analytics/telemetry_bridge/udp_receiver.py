import socket
import json
from datetime import datetime

HOST = "192.168.56.1"
PORT = 5005

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind((HOST, PORT))

print(f"[UDP] Listening on {HOST}:{PORT}")
print("[UDP] Waiting for QNX telemetry...")

try:
    while True:
        data, addr = sock.recvfrom(4096)

        try:
            telemetry = json.loads(data.decode("utf-8"))
            print(f"\n[{datetime.now()}] Received from {addr}")
            print(json.dumps(telemetry, indent=4))
        except (ValueError, UnicodeError):
            print("[ERROR] Invalid JSON packet")

except KeyboardInterrupt:
    print("\n[UDP] Receiver stopped")
finally:
    sock.close()
