
import os
import json
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt


# MQTT configuration
MQTT_HOST = os.getenv("MQTT_HOST", "broker")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER", "stalluser")
MQTT_PASS = os.getenv("MQTT_PASS", "")
TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "stall/52227124686")

# Fridge configuration
FRIDGE_ID = os.getenv("FRIDGE_ID", "fridge-01")
PUBLISH_INTERVAL = int(os.getenv("PUBLISH_INTERVAL_S", "5"))
ALERT_THRESHOLD = float(os.getenv("ALERT_THRESHOLD_C", "5.0"))

TELEMETRY_TOPIC = f"{TOPIC_PREFIX}/fridge/{FRIDGE_ID}/telemetry"
ALERT_TOPIC = f"{TOPIC_PREFIX}/fridge/{FRIDGE_ID}/alert"

# Simulated temperature readings
TEMPERATURES = [3.8, 4.1, 5.2, 5.4, 5.6, 4.2]

consecutive_high_readings = 0
reading_index = 0


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("Connected to MQTT broker successfully.")
    else:
        print(f"MQTT connection failed: {reason_code}")


client = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
    client_id=f"{FRIDGE_ID}-simulator"
)

if MQTT_USER and MQTT_PASS:
    client.username_pw_set(MQTT_USER, MQTT_PASS)

client.on_connect = on_connect


print("Starting fridge temperature simulator...")
print(f"Broker: {MQTT_HOST}:{MQTT_PORT}")
print(f"Telemetry topic: {TELEMETRY_TOPIC}")
print(f"Alert threshold: {ALERT_THRESHOLD} C")
print(f"Publishing every {PUBLISH_INTERVAL} seconds.")


while True:
    try:
        if not client.is_connected():
            print("Connecting to MQTT broker...")
            client.connect(MQTT_HOST, MQTT_PORT, 60)
            client.loop_start()

            while not client.is_connected():
                time.sleep(1)

        temperature = TEMPERATURES[reading_index % len(TEMPERATURES)]
        reading_index += 1

        if temperature > ALERT_THRESHOLD:
            consecutive_high_readings += 1
        else:
            consecutive_high_readings = 0

        telemetry = {
            "fridgeId": FRIDGE_ID,
            "tempC": temperature,
            "doorOpen": False,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        client.publish(
            TELEMETRY_TOPIC,
            json.dumps(telemetry),
            qos=1
        )

        print(f"Temperature: {temperature:.1f} C | "
              f"High readings: {consecutive_high_readings}")

        if consecutive_high_readings == 3:
            alert = {
                "fridgeId": FRIDGE_ID,
                "temperature": temperature,
                "threshold": ALERT_THRESHOLD,
                "message": "Fridge temperature exceeded threshold "
                           "for 3 consecutive readings.",
                "timestamp": datetime.now(timezone.utc).isoformat()
            }

            client.publish(
                ALERT_TOPIC,
                json.dumps(alert),
                qos=1
            )

            print("WARNING: HIGH TEMPERATURE ALERT PUBLISHED!")

        time.sleep(PUBLISH_INTERVAL)

    except Exception as error:
        print(f"Error: {error}")
        time.sleep(5)
