
import os
import json
import time
import random
import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "broker")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER", "stalluser")
MQTT_PASS = os.getenv("MQTT_PASS", "")
TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "stall/52227124686")

ORDER_TOPIC = f"{TOPIC_PREFIX}/orders/new"

processed_orders = set()


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("Connected to MQTT broker successfully.", flush=True)
        client.subscribe(ORDER_TOPIC)
        print(f"Subscribed to: {ORDER_TOPIC}", flush=True)
    else:
        print(f"MQTT connection failed: {reason_code}", flush=True)


def publish_status(client, order_id, status):
    topic = f"{TOPIC_PREFIX}/orders/{order_id}/status"

    message = {
        "orderId": order_id,
        "status": status,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    }

    client.publish(topic, json.dumps(message), qos=1)
    print(f"Order {order_id}: {status}", flush=True)


def on_message(client, userdata, message):
    try:
        order = json.loads(message.payload.decode())
        order_id = str(order.get("orderId", ""))

        if not order_id or order_id in processed_orders:
            return

        processed_orders.add(order_id)

        print(f"New order received: {order_id}", flush=True)

        statuses = [
            "placed",
            "preparing",
            "out_for_delivery",
            "delivered"
        ]

        for status in statuses:
            publish_status(client, order_id, status)
            time.sleep(15)

    except Exception as error:
        print(f"Error processing order: {error}", flush=True)


def main():
    print("Starting delivery simulator...", flush=True)
    print(f"Broker: {MQTT_HOST}:{MQTT_PORT}", flush=True)
    print(f"Order topic: {ORDER_TOPIC}", flush=True)

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"delivery-{random.randint(1000, 9999)}"
    )

    if MQTT_USER:
        client.username_pw_set(MQTT_USER, MQTT_PASS)

    client.on_connect = on_connect
    client.on_message = on_message

    while True:
        try:
            print("Connecting to MQTT broker...", flush=True)
            client.connect(MQTT_HOST, MQTT_PORT, 60)
            client.loop_forever()
        except Exception as error:
            print(f"Connection error: {error}", flush=True)
            time.sleep(5)


if __name__ == "__main__":
    main()
