import os
import json
import time
import logging

import boto3
import pymysql
import redis

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

REGION = os.getenv("AWS_REGION", "eu-west-2")
QUEUE_URL = os.environ["SQS_QUEUE_URL"]

sqs = boto3.client("sqs", region_name=REGION)

cache = redis.Redis(
    host=os.environ["REDIS_HOST"],
    port=int(os.getenv("REDIS_PORT", "6379")),
    decode_responses=True,
    socket_connect_timeout=5
)

def get_db():
    return pymysql.connect(
        host=os.environ["DB_HOST"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        database=os.environ["DB_NAME"],
        connect_timeout=5
    )

def process_message(message):
    body = json.loads(message["Body"])
    order_id = body["order_id"]

    with get_db() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "UPDATE orders SET status = %s WHERE order_id = %s",
                ("PROCESSED", order_id)
            )
        connection.commit()

    cache.set(
        f"order:{order_id}",
        json.dumps({"status": "PROCESSED", "order": body["order"]}),
        ex=86400
    )

    sqs.delete_message(
        QueueUrl=QUEUE_URL,
        ReceiptHandle=message["ReceiptHandle"]
    )

    log.info("Processed order %s", order_id)

def main():
    log.info("SQS worker started")

    while True:
        try:
            response = sqs.receive_message(
                QueueUrl=QUEUE_URL,
                MaxNumberOfMessages=5,
                WaitTimeSeconds=20,
                VisibilityTimeout=60
            )

            for message in response.get("Messages", []):
                try:
                    process_message(message)
                except Exception:
                    log.exception("Message processing failed")

        except Exception:
            log.exception("Queue polling failed")
            time.sleep(5)

if __name__ == "__main__":
    main()
