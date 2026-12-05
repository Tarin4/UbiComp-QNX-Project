import os
import sys
import json
import time
import socket
import argparse
from datetime import datetime

# Optional Google GenAI SDK (pip install google-genai)
try:
    from google import genai
    HAS_GENAI_SDK = True
except ImportError:
    HAS_GENAI_SDK = False

UDP_LISTEN_IP = "0.0.0.0"
UDP_LISTEN_PORT = 5005

# Thresholds matching actuator_safety.c and Morchid et al. (IEEE Access, 2025)
MOISTURE_DRY_THRESHOLD = 30
MOISTURE_WET_THRESHOLD = 65
TANK_CRITICAL_LOW = 10


def build_prompt(telemetry: dict) -> str:
    """Formats live QNX RTOS telemetry into a concise agronomy & safety prompt."""
    pump_str = "ON" if telemetry.get("pump_status", 0) == 1 else "OFF"
    emerg_str = "ACTIVE" if telemetry.get("emergency_status", 0) == 1 else "NORMAL"

    return (
        "You are an AI Smart Irrigation & Embedded Safety Advisor monitoring a QNX RTOS controller.\n"
        "Analyze the following real-time sensor and actuator packet and give a 2-sentence actionable assessment:\n"
        f"- Soil Moisture: {telemetry.get('soil_moisture')}% (Dry threshold < {MOISTURE_DRY_THRESHOLD}%, Optimal >= {MOISTURE_WET_THRESHOLD}%)\n"
        f"- Ambient Temperature: {telemetry.get('temperature')} C\n"
        f"- Relative Humidity: {telemetry.get('humidity')}%\n"
        f"- Water Tank Level: {telemetry.get('water_level')}% (Critical shutoff < {TANK_CRITICAL_LOW}%)\n"
        f"- Water Pump State: {pump_str}\n"
        f"- Emergency Safety Status: {emerg_str}\n"
        "Explain whether the current pump action is safe and recommend any water-conservation or maintenance step."
    )


def generate_fallback_advisory(telemetry: dict) -> str:
    """Deterministic expert fallback if running offline without a Gemini API key."""
    moisture = telemetry.get("soil_moisture", 50)
    temp = telemetry.get("temperature", 28)
    tank = telemetry.get("water_level", 80)
    pump = telemetry.get("pump_status", 0)
    emerg = telemetry.get("emergency_status", 0)

    if emerg == 1 or tank < TANK_CRITICAL_LOW:
        return (
            f"[SAFETY OVERRIDE] Critical tank level ({tank}%) or watchdog fault triggered emergency PUMP_OFF "
            f"to prevent dry-run motor damage. Refill the reservoir above {TANK_CRITICAL_LOW}% before resuming automated irrigation."
        )
    if moisture < MOISTURE_DRY_THRESHOLD:
        evap_note = "high evapotranspiration expected" if temp >= 32 else "moderate evaporation rate"
        return (
            f"[IRRIGATION ACTIVE] Soil moisture dropped to {moisture}% ({evap_note} at {temp}C); "
            f"QNX actuator engaged PUMP_ON and will automatically shut off once moisture reaches {MOISTURE_WET_THRESHOLD}%."
        )
    if moisture >= MOISTURE_WET_THRESHOLD:
        return (
            f"[WATER CONSERVATION] Soil moisture is optimal at {moisture}% with pump safely {'OFF' if pump == 0 else 'CLOSING'}. "
            f"Holding irrigation prevents over-saturation and conserves tank reserves ({tank}% remaining)."
        )
    return (
        f"[NOMINAL MONITORING] Soil moisture ({moisture}%), temperature ({temp}C), and tank level ({tank}%) "
        f"are within normal operating bounds. System remains in low-power monitoring mode."
    )


def analyze_telemetry(telemetry: dict, client=None) -> str:
    """Calls Gemini LLM if configured, otherwise uses the deterministic fallback."""
    if client is not None:
        try:
            response = client.models.generate_content(
                model="gemini-2.5-flash",
                contents=build_prompt(telemetry),
            )
            if response and response.text:
                return response.text.strip()
        except Exception as exc:
            return f"{generate_fallback_advisory(telemetry)} (API fallback: {exc})"

    return generate_fallback_advisory(telemetry)


def run_demo_mode(client=None):
    """Simulates realistic QNX telemetry packets for standalone testing and screenshots."""
    sample_packets = [
        {"sequence": 101, "soil_moisture": 54, "temperature": 27, "humidity": 68, "water_level": 82, "pump_status": 0, "emergency_status": 0},
        {"sequence": 102, "soil_moisture": 24, "temperature": 34, "humidity": 45, "water_level": 78, "pump_status": 1, "emergency_status": 0},
        {"sequence": 103, "soil_moisture": 67, "temperature": 31, "humidity": 52, "water_level": 64, "pump_status": 0, "emergency_status": 0},
        {"sequence": 104, "soil_moisture": 22, "temperature": 35, "humidity": 40, "water_level": 8,  "pump_status": 0, "emergency_status": 1},
    ]

    print("=== GenAI Smart Irrigation Advisor (Standalone Demo Mode) ===\n")
    for pkt in sample_packets:
        ts = datetime.now().strftime("%H:%M:%S")
        print(f"[{ts}] Packet #{pkt['sequence']} | Moisture: {pkt['soil_moisture']}% | Temp: {pkt['temperature']}C | Tank: {pkt['water_level']}% | Pump: {pkt['pump_status']}")
        advisory = analyze_telemetry(pkt, client)
        print(f"  -> GenAI Advisory: {advisory}\n")
        time.sleep(1.5)


def run_udp_listener(port: int, client=None):
    """Listens for live JSON telemetry packets forwarded by Tarin's QNX bridge."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((UDP_LISTEN_IP, port))
    print(f"=== GenAI Smart Irrigation Advisor Listening on UDP {UDP_LISTEN_IP}:{port} ===")

    while True:
        data, addr = sock.recvfrom(2048)
        try:
            telemetry = json.loads(data.decode("utf-8"))
            ts = datetime.now().strftime("%H:%M:%S")
            print(f"\n[{ts}] Telemetry from {addr[0]}: {telemetry}")
            advisory = analyze_telemetry(telemetry, client)
            print(f"  -> GenAI Advisory: {advisory}")
        except json.JSONDecodeError:
            print(f"[WARN] Received non-JSON packet from {addr}: {data}")


def main():
    parser = argparse.ArgumentParser(description="Host-Side GenAI Smart Irrigation Advisor")
    parser.add_argument("--demo", action="store_true", help="Run built-in telemetry simulation without QNX UDP stream")
    parser.add_argument("--port", type=int, default=UDP_LISTEN_PORT, help="UDP port to listen on (default: 5005)")
    args = parser.parse_args()

    api_key = os.environ.get("GEMINI_API_KEY")
    client = None
    if HAS_GENAI_SDK and api_key:
        client = genai.Client(api_key=api_key)
        print("[INIT] Connected to Gemini API (gemini-2.5-flash).")
    else:
        print("[INIT] Running with local deterministic agronomy fallback (set GEMINI_API_KEY for live LLM).")

    if args.demo:
        run_demo_mode(client)
    else:
        run_udp_listener(args.port, client)


if __name__ == "__main__":
    main()