import os, glob, json
from google.cloud import pubsub_v1

# Auto-pick service account JSON in this folder
files = glob.glob("*.json")
if not files:
    raise FileNotFoundError("No service account JSON key found in this folder.")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

PROJECT_ID = os.environ.get("PROJECT_ID")
TOPIC_NAME = os.environ.get("TOPIC_NAME", "smart-readings")
FILTERED_SUB = os.environ.get("FILTERED_SUB", "smart-readings-filtered-sub")

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()

topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)
sub_path = subscriber.subscription_path(PROJECT_ID, FILTERED_SUB)

def kpa_to_psi(kpa: float) -> float:
    return kpa * 0.1450377377

def c_to_f(c: float) -> float:
    return (c * 9.0/5.0) + 32.0

def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    try:
        payload = json.loads(message.data.decode("utf-8"))

        # Convert fields (assumes these exist from FilterReading)
        pressure_kpa = float(payload["pressure_kpa"])
        temp_c = float(payload["temperature_c"])

        payload["pressure_psi"] = round(kpa_to_psi(pressure_kpa), 4)
        payload["temperature_f"] = round(c_to_f(temp_c), 2)

        # Republish to SAME topic, mark as converted
        publisher.publish(
            topic_path,
            json.dumps(payload).encode("utf-8"),
            function="converted"
        ).result(timeout=30)

        print("Converted + forwarded:", payload)
        message.ack()

    except Exception as e:
        print("Error:", e)
        message.nack()

print(f"ConvertReading listening on {sub_path} ...")
streaming_pull_future = subscriber.subscribe(sub_path, callback=callback)
streaming_pull_future.result()
