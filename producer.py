import json
from pathlib import Path
from kafka import KafkaProducer

from config.settings import DATASET_PATH, REDPANDA_BOOTSTRAP, TOPIC


producer = KafkaProducer(
    bootstrap_servers=REDPANDA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

dataset_path = Path(DATASET_PATH)

message_count = 0

for project in sorted(dataset_path.iterdir()):

    if not project.is_dir():
        continue

    print(f"Processing Project: {project.name}")

    for pair in sorted(project.iterdir()):

        if not pair.is_dir():
            continue

        fail_log = pair / "fail" / "fail.txt"
        success_log = pair / "success" / "success.txt"
        label_file = pair / "fail" / "label.json"

        failure_info_file = next(
            pair.glob("*failure_info.json"),
            None
        )

        if not fail_log.exists() or not success_log.exists():
            print(f"Skipping {pair.name} (missing logs)")
            continue

        # -------------------------
        # Read label.json safely
        # -------------------------
        label = None

        if label_file.exists():

            try:
                with open(label_file, "r", encoding="utf-8") as f:
                    label = json.load(f)

            except json.JSONDecodeError:

                # Some label.json files contain multiple JSON objects
                # Store raw text instead
                with open(label_file, "r", encoding="utf-8", errors="ignore") as f:
                    label = f.read()

            except Exception as e:

                print(f"Error reading {label_file}")
                print(e)
                label = None

        # -------------------------
        # Read failure_info.json safely
        # -------------------------

        failure_info = None

        if failure_info_file:

            try:
                with open(failure_info_file, "r", encoding="utf-8") as f:
                    failure_info = json.load(f)

            except Exception:

                with open(failure_info_file, "r", encoding="utf-8", errors="ignore") as f:
                    failure_info = f.read()

        # -------------------------
        # Send metadata instead of huge logs
        # -------------------------

        message = {

            "project": project.name,

            "pair": pair.name,

            "fail_log_path": str(fail_log),

            "success_log_path": str(success_log),

            "label_file": str(label_file),

            "failure_info": failure_info,

            "label": label
        }

        producer.send(TOPIC, message)

        message_count += 1

producer.flush()

print(f"\nSuccessfully sent {message_count} messages to topic '{TOPIC}'")