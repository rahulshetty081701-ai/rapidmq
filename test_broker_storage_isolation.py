import unittest
import os
import json
import tempfile
import shutil

from broker import storage as _storage
from broker.storage import broker_id
from broker.log_manager import (
    get_storage_dir,
    set_storage_dir,
    reset_storage_dir,
    append_message,
    load_messages,
    BASE_STORAGE_DIR,
)


class TestBrokerStorageIsolation(unittest.TestCase):

    def setUp(self):
        reset_storage_dir()
        self.orig_broker_id = broker_id.get("value", 1)
        broker_id["value"] = 1
        self.temp_dir = tempfile.mkdtemp()

    def tearDown(self):
        reset_storage_dir()
        broker_id["value"] = self.orig_broker_id
        if os.path.exists(self.temp_dir):
            shutil.rmtree(self.temp_dir)

    def test_different_broker_ids_resolve_to_different_directories(self):
        """Verifies that different broker IDs resolve to isolated broker_X directories."""
        dir1 = get_storage_dir(b_id=1)
        dir2 = get_storage_dir(b_id=2)
        dir3 = get_storage_dir(b_id=3)

        self.assertEqual(dir1, os.path.join(BASE_STORAGE_DIR, "broker_1"))
        self.assertEqual(dir2, os.path.join(BASE_STORAGE_DIR, "broker_2"))
        self.assertEqual(dir3, os.path.join(BASE_STORAGE_DIR, "broker_3"))

        self.assertNotEqual(dir1, dir2)
        self.assertNotEqual(dir2, dir3)
        self.assertNotEqual(dir1, dir3)

    def test_dynamic_broker_id_resolution_from_storage(self):
        """Verifies that get_storage_dir() tracks storage.broker_id['value']."""
        broker_id["value"] = 1
        self.assertEqual(get_storage_dir(), os.path.join(BASE_STORAGE_DIR, "broker_1"))

        broker_id["value"] = 2
        self.assertEqual(get_storage_dir(), os.path.join(BASE_STORAGE_DIR, "broker_2"))

        broker_id["value"] = 3
        self.assertEqual(get_storage_dir(), os.path.join(BASE_STORAGE_DIR, "broker_3"))

    def test_custom_storage_dir_override(self):
        """Verifies that set_storage_dir overrides the default path for all brokers."""
        custom_path = os.path.join(self.temp_dir, "custom_store")
        set_storage_dir(custom_path)

        self.assertEqual(get_storage_dir(), custom_path)
        self.assertEqual(get_storage_dir(b_id=2), custom_path)

        reset_storage_dir()
        broker_id["value"] = 1
        self.assertEqual(get_storage_dir(), os.path.join(BASE_STORAGE_DIR, "broker_1"))

    def test_message_written_by_broker_1_does_not_appear_in_broker_2(self):
        """A message appended by Broker 1 is written only to Broker 1's storage directory."""
        b1_dir = os.path.join(self.temp_dir, "broker_1")
        b2_dir = os.path.join(self.temp_dir, "broker_2")

        msg_b1 = {"message_id": 101, "topic": "orders", "payload": "from_broker_1"}
        msg_b2 = {"message_id": 201, "topic": "orders", "payload": "from_broker_2"}

        # Broker 1 writes to partition 0
        append_message("orders", 0, 0, msg_b1, storage_dir=b1_dir)

        # Broker 2 writes to partition 1
        append_message("orders", 1, 0, msg_b2, storage_dir=b2_dir)

        # Check Broker 1 directory
        b1_p0_log = os.path.join(b1_dir, "orders", "partition-0.log")
        b1_p1_log = os.path.join(b1_dir, "orders", "partition-1.log")
        self.assertTrue(os.path.exists(b1_p0_log))
        self.assertFalse(os.path.exists(b1_p1_log))

        with open(b1_p0_log, "r") as f:
            lines = [json.loads(line) for line in f if line.strip()]
        self.assertEqual(len(lines), 1)
        self.assertEqual(lines[0]["message_id"], 101)
        self.assertEqual(lines[0]["payload"], "from_broker_1")

        # Check Broker 2 directory
        b2_p0_log = os.path.join(b2_dir, "orders", "partition-0.log")
        b2_p1_log = os.path.join(b2_dir, "orders", "partition-1.log")
        self.assertFalse(os.path.exists(b2_p0_log))
        self.assertTrue(os.path.exists(b2_p1_log))

        with open(b2_p1_log, "r") as f:
            lines = [json.loads(line) for line in f if line.strip()]
        self.assertEqual(len(lines), 1)
        self.assertEqual(lines[0]["message_id"], 201)
        self.assertEqual(lines[0]["payload"], "from_broker_2")

    def test_each_broker_recovers_only_its_own_messages(self):
        """Recovery loads only the messages belonging to that specific broker's directory."""
        b1_dir = os.path.join(self.temp_dir, "broker_1")
        b2_dir = os.path.join(self.temp_dir, "broker_2")

        msg_b1 = {"message_id": 11, "topic": "orders", "payload": "b1_msg"}
        msg_b2 = {"message_id": 22, "topic": "orders", "payload": "b2_msg"}

        append_message("orders", 0, 0, msg_b1, storage_dir=b1_dir)
        append_message("orders", 1, 0, msg_b2, storage_dir=b2_dir)

        # Recover Broker 1
        b1_topics = load_messages(storage_dir=b1_dir, broker_id=1)
        self.assertIn("orders", b1_topics)
        self.assertEqual(len(b1_topics["orders"][0].messages), 1)
        self.assertEqual(b1_topics["orders"][0].messages[0]["message_id"], 11)
        # Broker 1 must NOT have partition 1 messages
        self.assertEqual(len(b1_topics["orders"][1].messages), 0)

        # Recover Broker 2
        b2_topics = load_messages(storage_dir=b2_dir, broker_id=2)
        self.assertIn("orders", b2_topics)
        self.assertEqual(len(b2_topics["orders"][1].messages), 1)
        self.assertEqual(b2_topics["orders"][1].messages[0]["message_id"], 22)
        # Broker 2 must NOT have partition 0 messages
        self.assertEqual(len(b2_topics["orders"][0].messages), 0)

    def test_legacy_data_preserved_and_migrated_for_broker_1(self):
        """Existing legacy data in base storage is preserved and imported by Broker 1 without overwrite."""
        import broker.log_manager as lm

        # Point BASE_STORAGE_DIR to a mock legacy folder inside temp_dir
        legacy_dir = os.path.join(self.temp_dir, "legacy_base")
        os.makedirs(os.path.join(legacy_dir, "orders"), exist_ok=True)
        legacy_file = os.path.join(legacy_dir, "orders", "partition-0.log")
        legacy_msg = {"partition": 0, "offset": 0, "message_id": 999, "payload": "legacy"}
        with open(legacy_file, "w") as f:
            f.write(json.dumps(legacy_msg) + "\n")

        orig_base = lm.BASE_STORAGE_DIR
        try:
            lm.BASE_STORAGE_DIR = legacy_dir
            b1_target = os.path.join(legacy_dir, "broker_1")

            # Broker 1 loads messages
            topics = load_messages(storage_dir=b1_target, broker_id=1)

            # 1. Broker 1 recovered the legacy message
            self.assertIn("orders", topics)
            self.assertEqual(len(topics["orders"][0].messages), 1)
            self.assertEqual(topics["orders"][0].messages[0]["message_id"], 999)

            # 2. Broker 1 directory now contains the partition log
            b1_p0_log = os.path.join(b1_target, "orders", "partition-0.log")
            self.assertTrue(os.path.exists(b1_p0_log))

            # 3. Original legacy file was NOT deleted or overwritten
            self.assertTrue(os.path.exists(legacy_file))
            with open(legacy_file, "r") as f:
                content = f.read()
            self.assertIn("legacy", content)
        finally:
            lm.BASE_STORAGE_DIR = orig_base

    def test_broker_2_does_not_adopt_legacy_broker_1_data(self):
        """Broker 2 does not migrate or adopt legacy single-broker data."""
        import broker.log_manager as lm

        legacy_dir = os.path.join(self.temp_dir, "legacy_base2")
        os.makedirs(os.path.join(legacy_dir, "orders"), exist_ok=True)
        legacy_file = os.path.join(legacy_dir, "orders", "partition-0.log")
        with open(legacy_file, "w") as f:
            f.write(json.dumps({"partition": 0, "offset": 0, "message_id": 999}) + "\n")

        orig_base = lm.BASE_STORAGE_DIR
        try:
            lm.BASE_STORAGE_DIR = legacy_dir
            b2_target = os.path.join(legacy_dir, "broker_2")

            # Broker 2 loads messages
            topics = load_messages(storage_dir=b2_target, broker_id=2)

            # Broker 2 should be empty
            self.assertEqual(topics, {})
            self.assertFalse(os.path.exists(b2_target))
        finally:
            lm.BASE_STORAGE_DIR = orig_base


if __name__ == "__main__":
    unittest.main()

