import os
import json
import uuid
import logging

import boto3
import pymysql
from flask import Flask, request, jsonify

logging.basicConfig(level=logging.INFO)
app = Flask(__name__)

REGION = os.getenv("AWS_REGION", "eu-west-2")
QUEUE_URL = os.environ["SQS_QUEUE_URL"]
DB_NAME = os.getenv("DB_NAME", "capstone6")

sqs = boto3.client("sqs", region_name=REGION)

def db_connection(include_database=True):
    args = {
        "host": os.environ["DB_HOST"],
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "connect_timeout": 10
    }
    if include_database:
        args["database"] = DB_NAME
        args["cursorclass"] = pymysql.cursors.DictCursor
    return pymysql.connect(**args)

def ensure_database():
    with db_connection(include_database=False) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "CREATE DATABASE IF NOT EXISTS capstone6"
            )
    logging.info("Application database is ready")

def get_db():
    return db_connection()

@app.get("/health")
def health():
    return jsonify(status="healthy"), 200

@app.post("/orders")
def create_order():
    data = request.get_json(silent=True) or {}
    if not data:
        return jsonify(error="A JSON order body is required"), 400

    order_id = str(uuid.uuid4())

    try:
        with get_db() as connection:
            with connection.cursor() as cursor:
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS orders (
                        order_id VARCHAR(36) PRIMARY KEY,
                        order_data JSON NOT NULL,
                        status VARCHAR(30) NOT NULL
                    )
                """)
                cursor.execute(
                    "INSERT INTO orders (order_id, order_data, status) VALUES (%s, %s, %s)",
                    (order_id, json.dumps(data), "QUEUED")
                )
            connection.commit()

        sqs.send_message(
            QueueUrl=QUEUE_URL,
            MessageBody=json.dumps({"order_id": order_id, "order": data})
        )

        return jsonify(order_id=order_id, status="QUEUED"), 202

    except Exception:
        logging.exception("Order submission failed")
        return jsonify(error="Order could not be submitted"), 500

if __name__ == "__main__":
    ensure_database()
    app.run(host="0.0.0.0", port=80)
