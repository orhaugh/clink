"""retained.capture and `python -m clink_reference.retain` against a real
Kafka broker: a capture holds what a read_committed consumer is delivered and
nothing else, keeps the cluster's and the topic's own identity, commits
nothing and leaves no group behind, and writes nothing when a range cannot be
read whole (expired history, a range past the log's end, a topic that
compacts, a directory already there).

Runs when CLINK_REFERENCE_KAFKA names the broker (host:port); skipped
otherwise. scripts/reference-live.sh starts one and runs it.
"""

import contextlib
import io
import os
import tempfile
import time
import unittest
import uuid

BROKER = os.environ.get("CLINK_REFERENCE_KAFKA")


@unittest.skipUnless(BROKER, "CLINK_REFERENCE_KAFKA names no broker")
class RetainedLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from confluent_kafka.admin import AdminClient
        cls.admin = AdminClient({"bootstrap.servers": BROKER})
        cls.cluster_id = cls.admin.describe_cluster(request_timeout=15).result().cluster_id

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.addCleanup(self._tmp.cleanup)

    def topic(self, partitions=2, config=None):
        from confluent_kafka.admin import NewTopic
        name = "retain-" + uuid.uuid4().hex[:10]
        self.admin.create_topics([NewTopic(name, partitions, 1, config=config or {})])[name].result()
        time.sleep(0.5)
        return name

    def produce(self, topic, records, transactional=None):
        """`records` is [(partition, value)]. With `transactional` True or
        False they are one transaction, committed or aborted."""
        from confluent_kafka import Producer
        conf = {"bootstrap.servers": BROKER}
        if transactional is not None:
            conf.update({"transactional.id": "retain-" + uuid.uuid4().hex,
                         "enable.idempotence": True})
        p = Producer(conf)
        if transactional is not None:
            p.init_transactions(30)
            p.begin_transaction()
        for partition, value in records:
            p.produce(topic, value=value, key=b"k", partition=partition,
                      headers=[("origin", b"\x00\x01")], timestamp=1_700_000_000_000 + partition)
        p.flush(30)
        if transactional is True:
            p.commit_transaction(30)
        elif transactional is False:
            p.abort_transaction(30)

    def groups(self):
        known = self.admin.list_consumer_groups(request_timeout=15).result()
        return sorted(g.group_id for g in known.valid)

    def test_a_capture_holds_the_committed_records_under_the_logs_own_identity(self):
        from clink_reference import retained
        t = self.topic()
        self.produce(t, [(0, b"a"), (1, b"b"), (0, b"c")], transactional=True)
        self.produce(t, [(0, b"x"), (1, b"y")], transactional=False)
        self.produce(t, [(0, b"d")], transactional=True)
        before = self.groups()
        out = os.path.join(self.dir, "log")
        sha, doc = retained.capture(BROKER, t, out, deadline_s=60)
        log = retained.load(out)
        self.assertEqual(log.sha256, sha)
        self.assertEqual((log.cluster_id, log.topic), (self.cluster_id, t))
        self.assertTrue(log.topic_id)
        self.assertEqual(log.isolation_level, "read_committed")
        # Partition 0: a, c at 0, 1; marker 2; x at 3; marker 4; d at 5; marker 6.
        self.assertEqual([(r.offset, r.value) for r in log.records(0)],
                         [(0, b"a"), (1, b"c"), (5, b"d")])
        self.assertEqual(log.ranges[0], (0, 7))
        self.assertEqual([r.value for r in log.records(1)], [b"b"])
        first = next(iter(log.records(0)))
        self.assertEqual((first.key, first.headers, first.timestamp_ms),
                         (b"k", [("origin", b"\x00\x01")], 1_700_000_000_000))
        self.assertEqual(doc["captured"]["records"], 4)
        self.assertEqual(self.groups(), before, "the read left no consumer group on the broker")

    def test_a_range_is_kept_as_asked(self):
        from clink_reference import retained
        t = self.topic(partitions=1)
        self.produce(t, [(0, b"r%d" % i) for i in range(10)])
        out = os.path.join(self.dir, "log")
        retained.capture(BROKER, t, out, start={0: 3}, end={0: 8}, deadline_s=60)
        log = retained.load(out)
        self.assertEqual(log.ranges[0], (3, 8))
        self.assertEqual([r.value for r in log.records(0)], [b"r%d" % i for i in range(3, 8)])

    def test_a_range_that_cannot_be_read_whole_writes_nothing(self):
        from confluent_kafka import TopicPartition
        from clink_reference import retained
        t = self.topic(partitions=1)
        self.produce(t, [(0, b"r%d" % i) for i in range(10)])
        out = os.path.join(self.dir, "log")
        with self.assertRaisesRegex(retained.LogError, "ends at 10"):
            retained.capture(BROKER, t, out, end={0: 12}, deadline_s=30)
        self.assertFalse(os.path.exists(out))
        self.admin.delete_records([TopicPartition(t, 0, 4)])[TopicPartition(t, 0, 4)].result()
        with self.assertRaisesRegex(retained.LogError, "no longer in the topic"):
            retained.capture(BROKER, t, out, start={0: 0}, deadline_s=30)
        self.assertFalse(os.path.exists(out))
        # What remains can still be retained, from where it now starts.
        retained.capture(BROKER, t, out, deadline_s=30)
        self.assertEqual(retained.load(out).ranges[0], (4, 10))
        with self.assertRaisesRegex(retained.LogError, "already exists"):
            retained.capture(BROKER, t, out, deadline_s=30)

    def test_a_compacting_topic_is_refused(self):
        from clink_reference import retained
        t = self.topic(partitions=1, config={"cleanup.policy": "compact"})
        self.produce(t, [(0, b"a")])
        out = os.path.join(self.dir, "log")
        with self.assertRaisesRegex(retained.LogError, "compacts"):
            retained.capture(BROKER, t, out, deadline_s=30)
        self.assertFalse(os.path.exists(out))

    def test_the_command_reports_the_ranges_and_exits_1_when_it_cannot(self):
        from clink_reference import retain, retained
        t = self.topic(partitions=2)
        self.produce(t, [(0, b"a"), (0, b"b"), (1, b"c")])
        out = os.path.join(self.dir, "log")
        text = io.StringIO()
        with contextlib.redirect_stdout(text):
            code = retain.main(["--bootstrap", BROKER, "--topic", t, "--out", out,
                                "--from", "0=1", "--deadline-s", "60"])
        self.assertEqual(code, 0)
        self.assertIn("partition 0: [1, 2), 1 record(s)", text.getvalue())
        self.assertIn(retained.load(out).sha256, text.getvalue())
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            code = retain.main(["--bootstrap", BROKER, "--topic", t,
                                "--out", os.path.join(self.dir, "again"), "--to", "0=9"])
        self.assertEqual(code, 1)
        self.assertIn("ends at 2", err.getvalue())
        self.assertFalse(os.path.exists(os.path.join(self.dir, "again")))


class RetainUsage(unittest.TestCase):
    def test_positions_that_are_not_partition_offset_pairs_are_bad_usage(self):
        from clink_reference import retain
        self.assertEqual(retain._positions("0=5, 1=7", "--from"), {0: 5, 1: 7})
        self.assertEqual(retain._positions("", "--from"), {})
        for bad in ("0", "a=1", "0=x", "0=-1"):
            with self.assertRaises(SystemExit):
                retain._positions(bad, "--from")


if __name__ == "__main__":
    unittest.main()
