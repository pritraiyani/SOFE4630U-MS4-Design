import os, glob, json
from google.cloud import pubsub_v1

# Auto-pick service account JSON in this folder
files = glob.glob("*.json")
if not files:
    raise FileNotFoundError("No service account JSON key found in this folder.")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

PROJECT_ID = os.environ.get("PROJECT_ID")
TOPIC_NAME = os.environ.get("TOPIC_NAME", "smart-readings")

# Subscriptions
RAW_SUB = os.environ.get("RAW_SUB", "smart-readings-raw-sub")

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()

topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)
sub_path = subscriber.subscription_path(PROJECT_ID, RAW_SUB)

def is_valid_payload(payload: dict) -> bool:
    """
    Drop messages that contain None/null for measurements.
    Expected fields: pressure_kpa, temperature_c (you can extend).
    """
    if payload is None or not isinstance(payload, dict):
        return False
    # adjust field names if your generator uses different ones
    must_have = ["pressure_kpa", "temperature_c"]
    for k in must_have:
        if k not in payload or payload[k] is None:
            return False
    return True

def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    try:
        data = message.data.decode("utf-8")
        payload = json.loads(data)

        if not is_valid_payload(payload):
            print("Dropped invalid payload:", payload)
            message.ack()
            return

        # Republish to SAME topic, mark as filtered
        future = publisher.publish(
            topic_path,
            json.dumps(payload).encode("utf-8"),
            function="filtered"
        )
        future.result(timeout=30)
        print("Forwarded filtered payload:", payload)
        message.ack()

    except Exception as e:
        print("Error:", e)
        # Nack so it retries (useful while debugging)
        message.nack()

print(f"FilterReading listening on {sub_path} ...")
streaming_pull_future = subscriber.subscribe(sub_path, callback=callback)
streaming_pull_future.result()
