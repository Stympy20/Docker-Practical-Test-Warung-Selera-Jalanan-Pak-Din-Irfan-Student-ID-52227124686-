
import json
import time
from pathlib import Path

import paho.mqtt.client as mqtt

# ==========================================
# WARUNG SELERA JALANAN - WOKWI MQTT BRIDGE
# ==========================================

PUBLIC_HOST = "broker.hivemq.com"
PUBLIC_PORT = 1883

LOCAL_HOST = "127.0.0.1"
LOCAL_PORT = 1883

STUDENT_ID = "52227124686"
FRIDGE_ID = "fridge-01"

PUBLIC_TOPIC = f"wokwi/{STUDENT_ID}/fridge/{FRIDGE_ID}/telemetry"
LOCAL_TOPIC = f"stall/{STUDENT_ID}/fridge/{FRIDGE_ID}/telemetry"
ALERT_TOPIC = f"stall/{STUDENT_ID}/fridge/{FRIDGE_ID}/alert"

FREEZER_THRESHOLD = -18.0
CONSECUTIVE_READINGS_REQUIRED = 3

high_temperature_count = 0
alert_sent = False

local_client = None
public_client = None


# ==========================================
# LOAD .ENV
# ==========================================

def load_env_file():
    env_path = Path(__file__).parent / ".env"

    if not env_path.exists():
        raise FileNotFoundError("Project .env file not found.")

    values = {}

    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()

        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")

    return values


env = load_env_file()

MQTT_USER = env.get("MQTT_USER")
MQTT_PASS = env.get("MQTT_PASS")

if not MQTT_USER or not MQTT_PASS:
    raise ValueError("MQTT credentials missing from .env")


# ==========================================
# CONNECTION CALLBACKS
# ==========================================

def on_local_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("[LOCAL] Connected to Mosquitto.", flush=True)
    else:
        print(f"[LOCAL] Connection failed: {reason_code}", flush=True)


def on_public_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("[PUBLIC] Connected to HiveMQ.", flush=True)

        result, mid = client.subscribe(PUBLIC_TOPIC, qos=1)

        if result == mqtt.MQTT_ERR_SUCCESS:
            print(f"[PUBLIC] Subscribed: {PUBLIC_TOPIC}", flush=True)
        else:
            print(f"[PUBLIC] Subscription failed: {result}", flush=True)

    else:
        print(f"[PUBLIC] Connection failed: {reason_code}", flush=True)


def on_subscribe(client, userdata, mid, reason_code_list, properties):
    print(
        f"[PUBLIC] Subscription acknowledged: {reason_code_list}",
        flush=True
    )


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    print(f"[MQTT] Disconnected: {reason_code}", flush=True)


def on_local_publish(client, userdata, mid, reason_code, properties):
    print(
        f"[LOCAL] Publish completed. MID={mid}, Reason={reason_code}",
        flush=True
    )


# ==========================================
# LOCAL PUBLISH
# ==========================================

def publish_local(topic, payload):
    try:
        if not local_client or not local_client.is_connected():
            print("[LOCAL ERROR] Mosquitto is not connected.", flush=True)
            return False

        message = json.dumps(payload)

        print(f"[LOCAL DEBUG] Topic: {topic}", flush=True)
        print(f"[LOCAL DEBUG] Payload: {message}", flush=True)

        result = local_client.publish(
            topic,
            message,
            qos=1,
            retain=True
        )

        print(f"[LOCAL DEBUG] Return code: {result.rc}", flush=True)
        print(f"[LOCAL DEBUG] Message ID: {result.mid}", flush=True)

        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            print("[LOCAL ERROR] Publish request rejected.", flush=True)
            return False

        result.wait_for_publish(timeout=5)

        if not result.is_published():
            print(
                "[LOCAL ERROR] Publish timed out. "
                "PUBACK not confirmed.",
                flush=True
            )
            return False

        print("[LOCAL SUCCESS] QoS 1 publication completed.", flush=True)
        return True

    except Exception as error:
        print(f"[LOCAL ERROR] {error}", flush=True)
        return False


# ==========================================
# RECEIVE WOKWI DATA
# ==========================================

def on_public_message(client, userdata, message):
    global high_temperature_count, alert_sent

    try:
        print(
            f"\n[PUBLIC] Message received: {message.topic}",
            flush=True
        )

        payload = json.loads(message.payload.decode("utf-8"))

        if not isinstance(payload, dict):
            raise ValueError("Payload must be a JSON object.")

        temperature = float(payload["tempC"])
        humidity = float(payload.get("humidity", 0))
        fridge_id = str(payload.get("fridgeId", FRIDGE_ID))

        telemetry = {
            "fridgeId": fridge_id,
            "tempC": temperature,
            "humidity": humidity,
            "doorOpen": bool(payload.get("doorOpen", False)),
            "timestamp": str(
                payload.get("timestamp", time.time())
            )
        }

        print(
            f"[WOKWI] Temperature: {temperature:.1f} C | "
            f"Humidity: {humidity:.1f} %",
            flush=True
        )

        # Forward telemetry to local Mosquitto
        if not publish_local(LOCAL_TOPIC, telemetry):
            print("[ERROR] Local telemetry forwarding failed.", flush=True)
            return

        print(
            f"[LOCAL] TELEMETRY FORWARDED: {temperature:.1f} C",
            flush=True
        )

        # ==================================
        # FREEZER ALERT
        # ==================================

        if temperature > FREEZER_THRESHOLD:
            high_temperature_count += 1
        else:
            high_temperature_count = 0
            alert_sent = False

        print(
            f"[ALERT CHECK] Consecutive high readings: "
            f"{high_temperature_count}/{CONSECUTIVE_READINGS_REQUIRED}",
            flush=True
        )

        if (
            high_temperature_count >= CONSECUTIVE_READINGS_REQUIRED
            and not alert_sent
        ):

            alert = {
                "fridgeId": fridge_id,
                "temperature": temperature,
                "threshold": FREEZER_THRESHOLD,
                "message": (
                    "FREEZER ALERT: Temperature is warmer than "
                    "-18 C for 3 consecutive readings."
                ),
                "timestamp": telemetry["timestamp"]
            }

            if publish_local(ALERT_TOPIC, alert):
                print("[LOCAL] FREEZER ALERT PUBLISHED.", flush=True)
                alert_sent = True
            else:
                print("[ERROR] Alert publishing failed.", flush=True)

    except (json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
        print(f"[INVALID MESSAGE] {error}", flush=True)

    except Exception as error:
        print(f"[BRIDGE ERROR] {error}", flush=True)


# ==========================================
# MAIN
# ==========================================

try:
    print("=" * 55)
    print("WARUNG SELERA JALANAN")
    print("WOKWI FREEZER MQTT BRIDGE")
    print("=" * 55)

    print(f"Public topic: {PUBLIC_TOPIC}")
    print(f"Local topic:  {LOCAL_TOPIC}")
    print(f"Alert topic:  {ALERT_TOPIC}")
    print(f"Threshold: {FREEZER_THRESHOLD} C")
    print()

    # ======================================
    # LOCAL MOSQUITTO CLIENT
    # ======================================

    local_client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"wokwi-local-bridge-{STUDENT_ID}"
    )

    local_client.username_pw_set(MQTT_USER, MQTT_PASS)
    local_client.on_connect = on_local_connect
    local_client.on_disconnect = on_disconnect
    local_client.on_publish = on_local_publish

    print("[LOCAL] Connecting...", flush=True)

    local_client.connect(LOCAL_HOST, LOCAL_PORT, 60)
    local_client.loop_start()

    deadline = time.time() + 10

    while not local_client.is_connected():
        if time.time() > deadline:
            raise TimeoutError("Local Mosquitto connection timed out.")

        time.sleep(0.2)

    # ======================================
    # PUBLIC HIVEMQ CLIENT
    # ======================================

    public_client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"wokwi-public-bridge-{STUDENT_ID}"
    )

    public_client.on_connect = on_public_connect
    public_client.on_disconnect = on_disconnect
    public_client.on_message = on_public_message
    public_client.on_subscribe = on_subscribe

    print("[PUBLIC] Connecting...", flush=True)

    public_client.connect(PUBLIC_HOST, PUBLIC_PORT, 60)
    public_client.loop_start()

    deadline = time.time() + 15

    while not public_client.is_connected():
        if time.time() > deadline:
            raise TimeoutError("Public MQTT connection timed out.")

        time.sleep(0.2)

    print()
    print("BRIDGE READY - WAITING FOR WOKWI DATA")
    print("Press CTRL+C to stop.")

    while True:
        time.sleep(1)

except KeyboardInterrupt:
    print("\nStopping bridge...", flush=True)

finally:
    if public_client is not None:
        public_client.loop_stop()
        public_client.disconnect()

    if local_client is not None:
        local_client.loop_stop()
        local_client.disconnect()

    print("Bridge stopped.", flush=True)
