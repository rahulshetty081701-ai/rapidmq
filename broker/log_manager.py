import os
import json
import shutil

from .storage import message_id
from .partition import Partition

BASE_STORAGE_DIR = "storage"
STORAGE_DIR = "storage"
_custom_storage_dir = None


def get_storage_dir(b_id=None):
    """
    Returns the storage directory path for the given broker ID.
    If a custom directory has been set, it takes precedence.
    Otherwise, defaults to 'storage/broker_{b_id}'.
    """
    if _custom_storage_dir is not None:
        return _custom_storage_dir
    if STORAGE_DIR != "storage":
        return STORAGE_DIR
    if b_id is None:
        try:
            from .storage import broker_id
            b_id = broker_id.get("value", 1)
        except Exception:
            b_id = 1
    return os.path.join(BASE_STORAGE_DIR, f"broker_{b_id}")


def set_storage_dir(path):
    """Overrides the storage directory path (useful for testing or CLI args)."""
    global _custom_storage_dir
    _custom_storage_dir = path


def reset_storage_dir():
    """Resets any custom storage directory override."""
    global _custom_storage_dir
    _custom_storage_dir = None


def _migrate_legacy_data_if_needed(target_dir, b_id):
    """
    If Broker 1's target directory does not exist or has no topic logs,
    and the legacy BASE_STORAGE_DIR contains existing topic logs,
    safely copies them to Broker 1's directory to preserve existing data
    without overwriting or deleting anything in the old directory.
    """
    if b_id != 1:
        return
    if os.path.abspath(target_dir) == os.path.abspath(BASE_STORAGE_DIR):
        return
    # If target already has topic logs, no need to migrate
    if os.path.exists(target_dir):
        for item in os.listdir(target_dir):
            item_path = os.path.join(target_dir, item)
            if os.path.isdir(item_path):
                if any(f.startswith("partition-") and f.endswith(".log") for f in os.listdir(item_path)):
                    return

    if not os.path.exists(BASE_STORAGE_DIR):
        return

    # Check for legacy topic directories in BASE_STORAGE_DIR
    for item in os.listdir(BASE_STORAGE_DIR):
        if item.startswith("broker_") or item in ("dlq",):
            continue
        item_path = os.path.join(BASE_STORAGE_DIR, item)
        if os.path.isdir(item_path):
            log_files = [
                f for f in os.listdir(item_path)
                if f.startswith("partition-") and f.endswith(".log")
            ]
            if log_files:
                target_topic_dir = os.path.join(target_dir, item)
                os.makedirs(target_topic_dir, exist_ok=True)
                for f in log_files:
                    src_file = os.path.join(item_path, f)
                    dst_file = os.path.join(target_topic_dir, f)
                    if not os.path.exists(dst_file):
                        shutil.copy2(src_file, dst_file)


def append_message(topic, partition_id, offset, message, storage_dir=None, broker_id=None):
    if storage_dir is None:
        storage_dir = get_storage_dir(b_id=broker_id)

    topic_dir = os.path.join(storage_dir, topic)
    os.makedirs(topic_dir, exist_ok=True)

    file_path = os.path.join(
        topic_dir,
        f"partition-{partition_id}.log"
    )

    stored_message = {
        "partition": partition_id,
        "offset": offset,
        **message
    }

    with open(file_path, "a") as file:
        file.write(json.dumps(stored_message))
        file.write("\n")


def load_messages(storage_dir=None, broker_id=None):
    if storage_dir is None:
        storage_dir = get_storage_dir(b_id=broker_id)

    if broker_id is None:
        try:
            from .storage import broker_id as s_b_id
            b_id = s_b_id.get("value", 1)
        except Exception:
            b_id = 1
    else:
        b_id = broker_id

    _migrate_legacy_data_if_needed(storage_dir, b_id)

    if not os.path.exists(storage_dir):
        return {}

    loaded_topics = {}
    highest_id = 0

    for topic in os.listdir(storage_dir):
        if topic.startswith("broker_") or topic in ("dlq",):
            continue

        topic_dir = os.path.join(storage_dir, topic)
        if not os.path.isdir(topic_dir):
            continue

        loaded_topics[topic] = {
            0: Partition(0),
            1: Partition(1),
            2: Partition(2)
        }

        for file_name in os.listdir(topic_dir):
            if not file_name.startswith("partition-"):
                continue
            if not file_name.endswith(".log"):
                continue

            file_path = os.path.join(topic_dir, file_name)

            with open(file_path, "r") as file:
                for line in file:
                    line = line.strip()
                    if not line:
                        continue

                    message = json.loads(line)

                    if (
                        isinstance(message.get("message"), dict)
                        and "message_id" in message["message"]
                    ):
                        inner = message.pop("message")
                        message.update(inner)

                    message_id_value = message.get("message_id", 0)
                    highest_id = max(
                        highest_id,
                        message_id_value
                    )

                    partition_id = message.get("partition", 0)

                    if partition_id not in loaded_topics[topic]:
                        loaded_topics[topic][partition_id] = Partition(
                            partition_id
                        )

                    loaded_topics[topic][partition_id].append(message)

    message_id["value"] = max(message_id.get("value", 0), highest_id)

    return loaded_topics