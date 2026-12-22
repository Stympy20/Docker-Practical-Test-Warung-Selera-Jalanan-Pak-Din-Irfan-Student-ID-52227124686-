
import os
import sqlite3
import json
import uuid
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from flask import Flask, render_template, request, redirect, url_for

app = Flask(__name__)

# ==================================================
# STALL INFORMATION
# ==================================================

STALL_NAME = "Warung Selera Jalanan Pak Din"
STUDENT_NAME = "Muhammad Irfan"
STUDENT_ID = "52227124686"
APP_VERSION = "1.2.3"

# ==================================================
# DATABASE CONFIGURATION
# ==================================================

DB_PATH = os.getenv("DB_PATH", "orders.db")


def get_db():
    folder = os.path.dirname(DB_PATH)

    if folder:
        os.makedirs(folder, exist_ok=True)

    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with get_db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                customer_name TEXT NOT NULL,
                address TEXT NOT NULL,
                items TEXT NOT NULL,
                total REAL NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
        """)


init_db()

# ==================================================
# MENU
# ==================================================

MENU = {
    "Nasi Lemak Ayam Goreng": 5.00,
    "Mee Goreng Mamak": 6.00,
    "Roti Bakar": 2.00,
    "Nasi Goreng Kampung": 7.00,
    "Maggi Sup": 6.00,
    "Nasi Ayam": 7.50,
    "Teh O Ais": 2.50,
    "Air Kosong": 1.00,
    "Milo Ais": 3.50,
    "Kopi O": 2.00
}

# ==================================================
# MQTT CONFIGURATION
# ==================================================

MQTT_HOST = os.getenv("MQTT_HOST", "broker")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER", "stalluser")
MQTT_PASS = os.getenv("MQTT_PASS", "")

TOPIC_PREFIX = os.getenv(
    "TOPIC_PREFIX",
    "stall/52227124686"
)

ORDER_TOPIC = f"{TOPIC_PREFIX}/orders/new"
STATUS_TOPIC = f"{TOPIC_PREFIX}/orders/+/status"

FRIDGE_TELEMETRY_TOPIC = f"{TOPIC_PREFIX}/fridge/+/telemetry"
FRIDGE_ALERT_TOPIC = f"{TOPIC_PREFIX}/fridge/+/alert"

mqtt_connected = False
mqtt_client = None

latest_fridge_data = None
latest_fridge_alert = None

# ==================================================
# MQTT JSON PAYLOAD PARSER
# ==================================================

def parse_mqtt_payload(payload):

    decoded = payload.decode("utf-8").strip()

    if not decoded:
        raise ValueError("Empty MQTT payload.")

    data = json.loads(decoded)

    if not isinstance(data, dict):
        raise ValueError("MQTT payload must be a JSON object.")

    return data


# ==================================================
# MQTT CONNECTION CALLBACKS
# ==================================================

def on_connect(client, userdata, flags, reason_code, properties):
    global mqtt_connected

    if reason_code == 0:

        mqtt_connected = True

        print("Connected to MQTT broker.", flush=True)

        client.subscribe(STATUS_TOPIC, qos=1)
        client.subscribe(FRIDGE_TELEMETRY_TOPIC, qos=1)
        client.subscribe(FRIDGE_ALERT_TOPIC, qos=1)

        print(f"Subscribed to: {STATUS_TOPIC}", flush=True)
        print(f"Subscribed to: {FRIDGE_TELEMETRY_TOPIC}", flush=True)
        print(f"Subscribed to: {FRIDGE_ALERT_TOPIC}", flush=True)

    else:

        mqtt_connected = False

        print(
            f"MQTT connection failed: {reason_code}",
            flush=True
        )


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    global mqtt_connected

    mqtt_connected = False

    print(
        f"Disconnected from MQTT broker: {reason_code}",
        flush=True
    )


# ==================================================
# MQTT MESSAGE HANDLER
# ==================================================

def on_message(client, userdata, message):

    global latest_fridge_data
    global latest_fridge_alert

    topic = message.topic

    try:

        print(
            f"[MQTT RECEIVED] Topic: {topic}",
            flush=True
        )

        data = parse_mqtt_payload(message.payload)

        # ==========================================
        # FRIDGE TEMPERATURE TELEMETRY
        # ==========================================

        if "/fridge/" in topic and topic.endswith("/telemetry"):

            if "tempC" not in data:
                print(
                    "[FRIDGE ERROR] Missing tempC field.",
                    flush=True
                )
                return

            try:
                temperature = float(data["tempC"])
            except (TypeError, ValueError):
                print(
                    "[FRIDGE ERROR] Invalid temperature value.",
                    flush=True
                )
                return

            data["tempC"] = temperature

            if "humidity" in data:
                try:
                    data["humidity"] = float(data["humidity"])
                except (TypeError, ValueError):
                    data["humidity"] = None

            latest_fridge_data = data

            print(
                f"[FRIDGE SUCCESS] Temperature: {temperature:.2f} C",
                flush=True
            )

            print(
                f"[FRIDGE DATA] {json.dumps(data)}",
                flush=True
            )

            return

        # ==========================================
        # FRIDGE TEMPERATURE ALERT
        # ==========================================

        if "/fridge/" in topic and topic.endswith("/alert"):

            latest_fridge_alert = data

            print(
                "[FREEZER ALERT] "
                f"{data.get('message', 'Temperature alert')}",
                flush=True
            )

            return

        # ==========================================
        # DELIVERY STATUS
        # ==========================================

        order_id = str(data.get("orderId", ""))
        status = data.get("status", "")

        allowed_statuses = [
            "placed",
            "preparing",
            "out_for_delivery",
            "delivered"
        ]

        if not order_id or status not in allowed_statuses:

            print(
                "[DELIVERY ERROR] Invalid delivery status received.",
                flush=True
            )

            return

        with get_db() as conn:

            cursor = conn.execute(
                """
                UPDATE orders
                SET status = ?
                WHERE order_id = ?
                """,
                (status, order_id)
            )

        if cursor.rowcount > 0:

            print(
                f"[DELIVERY SUCCESS] Order {order_id} updated to {status}",
                flush=True
            )

        else:

            print(
                f"[DELIVERY WARNING] Order {order_id} not found.",
                flush=True
            )

    except (json.JSONDecodeError, UnicodeDecodeError, ValueError, TypeError) as error:

        raw_payload = message.payload.decode(
            "utf-8",
            errors="replace"
        )

        print(
            f"[INVALID MQTT JSON] Topic: {topic}",
            flush=True
        )

        print(
            f"[INVALID MQTT JSON] Error: {error}",
            flush=True
        )

        print(
            f"[INVALID MQTT JSON] Payload: {raw_payload}",
            flush=True
        )

    except Exception as error:

        print(
            f"[MQTT MESSAGE ERROR] {error}",
            flush=True
        )


# ==================================================
# START MQTT CLIENT
# ==================================================

def start_mqtt():

    global mqtt_client

    mqtt_client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"stall-web-{uuid.uuid4().hex[:8]}"
    )

    if MQTT_USER:
        mqtt_client.username_pw_set(MQTT_USER, MQTT_PASS)

    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect
    mqtt_client.on_message = on_message

    mqtt_client.reconnect_delay_set(
        min_delay=1,
        max_delay=30
    )

    print(
        f"Connecting to MQTT broker {MQTT_HOST}:{MQTT_PORT}",
        flush=True
    )

    mqtt_client.connect_async(
        MQTT_HOST,
        MQTT_PORT,
        keepalive=60
    )

    mqtt_client.loop_start()


# ==================================================
# PUBLISH NEW ORDERS TO MQTT
# ==================================================

def publish_order(order_id, customer_name, address, items, total):

    if not mqtt_connected or mqtt_client is None:

        print(
            f"WARNING: MQTT unavailable. Order {order_id} saved locally.",
            flush=True
        )

        return False

    payload = {
        "orderId": order_id,
        "customerName": customer_name,
        "address": address,
        "items": items,
        "total": total,
        "status": "placed",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

    try:

        result = mqtt_client.publish(
            ORDER_TOPIC,
            json.dumps(payload),
            qos=1
        )

        if result.rc == mqtt.MQTT_ERR_SUCCESS:

            result.wait_for_publish(timeout=5)

            if result.is_published():

                print(
                    f"Order {order_id} published to MQTT.",
                    flush=True
                )

                return True

        print(
            f"Failed to publish order {order_id}.",
            flush=True
        )

        return False

    except Exception as error:

        print(
            f"MQTT publishing error: {error}",
            flush=True
        )

        return False


# ==================================================
# HOME PAGE
# ==================================================

@app.route("/")
def index():

    with get_db() as conn:

        orders = conn.execute(
            "SELECT * FROM orders ORDER BY created_at DESC"
        ).fetchall()

    return render_template(
        "index.html",
        stall_name=STALL_NAME,
        student_name=STUDENT_NAME,
        student_id=STUDENT_ID,
        app_version=APP_VERSION,
        menu=MENU,
        orders=orders
    )


# ==================================================
# CREATE ORDER
# ==================================================

@app.route("/order", methods=["POST"])

def create_order():

    customer_name = request.form.get(
        "customer_name", ""
    ).strip()

    address = request.form.get(
        "address", ""
    ).strip()

    selected_items = []

    for item, price in MENU.items():

        quantity = request.form.get(item, "0")

        try:
            quantity = int(quantity)
        except (ValueError, TypeError):
            quantity = 0

        if quantity < 0:
            quantity = 0

        if quantity > 0:

            selected_items.append({
                "name": item,
                "quantity": quantity,
                "price": price
            })

    if not customer_name or not address or not selected_items:

        return (
            "Please enter your name, address and select at least one item.",
            400
        )

    total = sum(
        item["price"] * item["quantity"]
        for item in selected_items
    )

    order_id = str(uuid.uuid4())[:8].upper()

    created_at = datetime.now(timezone.utc).isoformat()

    with get_db() as conn:

        conn.execute("""
            INSERT INTO orders
            (
                order_id,
                customer_name,
                address,
                items,
                total,
                status,
                created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            order_id,
            customer_name,
            address,
            json.dumps(selected_items),
            total,
            "placed",
            created_at
        ))

    publish_order(
        order_id,
        customer_name,
        address,
        selected_items,
        total
    )

    return redirect(url_for("index"))


# ==================================================
# HEALTH CHECK
# ==================================================

@app.route("/health")
def health():

    return {
        "status": "healthy",
        "stall": STALL_NAME,
        "student_name": STUDENT_NAME,
        "student_id": STUDENT_ID,
        "version": APP_VERSION,
        "mqtt_connected": mqtt_connected
    }


# ==================================================
# FRIDGE / FREEZER MONITOR
# ==================================================

@app.route("/fridge")
def fridge():

    return render_template(
        "index.html",
        stall_name=STALL_NAME,
        student_name=STUDENT_NAME,
        student_id=STUDENT_ID,
        app_version=APP_VERSION,
        menu=MENU,
        orders=[],
        fridge_page=True,
        fridge_data=latest_fridge_data,
        fridge_alert=latest_fridge_alert
    )


# ==================================================
# DELIVERY TRACKING
# ==================================================

@app.route("/delivery")
def delivery():

    with get_db() as conn:

        orders = conn.execute(
            "SELECT * FROM orders ORDER BY created_at DESC"
        ).fetchall()

    return render_template(
        "index.html",
        stall_name=STALL_NAME,
        student_name=STUDENT_NAME,
        student_id=STUDENT_ID,
        app_version=APP_VERSION,
        menu=MENU,
        orders=orders,
        delivery_page=True
    )


# ==================================================
# MANUAL DELIVERY STATUS UPDATE
# ==================================================

@app.route("/update-status/<order_id>", methods=["POST"])
def update_status(order_id):

    status = request.form.get("status", "")

    allowed_statuses = [
        "placed",
        "preparing",
        "out_for_delivery",
        "delivered"
    ]

    if status not in allowed_statuses:
        return "Invalid status", 400

    with get_db() as conn:

        conn.execute(
            """
            UPDATE orders
            SET status = ?
            WHERE order_id = ?
            """,
            (status, order_id)
        )

    return redirect(url_for("delivery"))


# ==================================================
# START APPLICATION
# ==================================================

start_mqtt()


if __name__ == "__main__":

    app.run(
        host="0.0.0.0",
        port=8080
    )
