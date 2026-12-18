"""Integration tests for cache client. Requires integration cluster running.

Run: make integration-cluster-start && python -m pytest tests/test_cache_integration.py -v
"""
import json
import os
import time
import unittest

from localitas_client import LocalitasClient
from localitas_client.client import APIError

# The integration cluster's node 1, which core's Makefile names.
INTEG_URL = os.environ["INTEG_NODE1_URL"]
INTEG_WS_URL = "ws" + INTEG_URL.removeprefix("http")
# The integration cluster's seeded API token for alice@test.local
# (core seeds/005_integ_api_token.sql).
INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"


def make_client():
    return LocalitasClient(INTEG_URL).with_token(INTEG_TOKEN)


def unique_name(prefix="integ"):
    return f"{prefix}_{int(time.time() * 1000000)}"


class TestCacheKV(unittest.TestCase):
    def setUp(self):
        self.client = make_client()
        self.cache_name = unique_name("kv")
        self.client.create_cache(self.cache_name)
        self.cache = self.client.cache(self.cache_name)

    def tearDown(self):
        self.client.delete_cache(self.cache_name)

    def test_set_and_get(self):
        self.cache.set("greeting", "hello world", ttl=300)
        val = self.cache.get("greeting")
        self.assertEqual(val, "hello world")

    def test_get_miss(self):
        val = self.cache.get("nonexistent")
        self.assertIsNone(val)

    def test_delete(self):
        self.cache.set("k", "v")
        self.cache.delete("k")
        self.assertIsNone(self.cache.get("k"))

    def test_incr(self):
        self.assertEqual(self.cache.incr("counter"), 1)
        self.assertEqual(self.cache.incr("counter"), 2)
        self.assertEqual(self.cache.incr("counter", delta=10), 12)

    def test_incr_with_ttl(self):
        count = self.cache.incr_with_ttl("rate", delta=1, ttl=60)
        self.assertEqual(count, 1)
        count = self.cache.incr_with_ttl("rate", delta=1, ttl=60)
        self.assertEqual(count, 2)

    def test_set_nx(self):
        self.assertTrue(self.cache.set_nx("lock", "owner1", ttl=60))
        self.assertFalse(self.cache.set_nx("lock", "owner2", ttl=60))
        self.assertEqual(self.cache.get("lock"), "owner1")

    def test_keys(self):
        self.cache.set("user:1", "a")
        self.cache.set("user:2", "b")
        self.cache.set("config:x", "c")
        keys = self.cache.keys("user:*")
        self.assertEqual(len(keys), 2)

    def test_stats(self):
        self.cache.set("k", "v")
        self.cache.get("k")
        self.cache.get("miss")
        stats = self.cache.stats()
        self.assertGreaterEqual(stats["hits"], 1)
        self.assertGreaterEqual(stats["misses"], 1)

    def test_get_consistent(self):
        self.cache.set("k", "v")
        self.assertEqual(self.cache.get_consistent("k"), "v")
        self.assertIsNone(self.cache.get_consistent("absent"))

    def test_ttl_and_expire(self):
        self.cache.set("forever", "v")
        self.assertEqual(self.cache.ttl("forever"), -1)
        self.assertTrue(self.cache.expire("forever", 300))
        self.assertTrue(0 < self.cache.ttl("forever") <= 300)
        self.assertEqual(self.cache.ttl("absent"), -2)
        self.assertFalse(self.cache.expire("absent", 300))
        with self.assertRaises(APIError) as ctx:
            self.cache.expire("forever", 0)
        self.assertEqual(ctx.exception.status_code, 400)

    def test_get_set(self):
        self.assertIsNone(self.cache.get_set("lock", "owner-a"))
        self.assertEqual(self.cache.get_set("lock", "owner-b", ttl=60), "owner-a")
        self.assertEqual(self.cache.get("lock"), "owner-b")

    def test_unknown_cache_is_an_error_not_a_miss(self):
        gone = self.client.cache(unique_name("gone"))
        for call in (lambda: gone.get("k"), lambda: gone.ttl("k"), lambda: gone.expire("k", 10)):
            with self.assertRaises(APIError) as ctx:
                call()
            self.assertEqual(ctx.exception.status_code, 404)


class TestCacheList(unittest.TestCase):
    def setUp(self):
        self.client = make_client()
        self.cache_name = unique_name("list")
        self.client.create_cache(self.cache_name)
        self.cache = self.client.cache(self.cache_name)

    def tearDown(self):
        self.client.delete_cache(self.cache_name)

    def test_push_and_range(self):
        lst = self.cache.list("q")
        lst.rpush("a", "b", "c")
        lst.lpush("z")
        items = lst.range(0, -1)
        self.assertEqual(items, ["z", "a", "b", "c"])

    def test_pop(self):
        lst = self.cache.list("q")
        lst.rpush("a", "b", "c")
        self.assertEqual(lst.lpop(), "a")
        self.assertEqual(lst.rpop(), "c")

    def test_empty_pop(self):
        lst = self.cache.list("empty")
        self.assertIsNone(lst.lpop())

    def test_len(self):
        lst = self.cache.list("q")
        self.assertEqual(lst.len(), 0)
        lst.rpush("a", "b", "c")
        self.assertEqual(lst.len(), 3)


class TestCacheSet(unittest.TestCase):
    def setUp(self):
        self.client = make_client()
        self.cache_name = unique_name("set")
        self.client.create_cache(self.cache_name)
        self.cache = self.client.cache(self.cache_name)

    def tearDown(self):
        self.client.delete_cache(self.cache_name)

    def test_add_and_members(self):
        s = self.cache.set_store("tags")
        added = s.add("go", "rust", "python", "go")
        self.assertEqual(added, 3)
        members = s.members()
        self.assertEqual(sorted(members), ["go", "python", "rust"])

    def test_rem(self):
        s = self.cache.set_store("s")
        s.add("a", "b", "c")
        removed = s.rem("b", "missing")
        self.assertEqual(removed, 1)


class TestCacheHash(unittest.TestCase):
    def setUp(self):
        self.client = make_client()
        self.cache_name = unique_name("hash")
        self.client.create_cache(self.cache_name)
        self.cache = self.client.cache(self.cache_name)

    def tearDown(self):
        self.client.delete_cache(self.cache_name)

    def test_set_and_get(self):
        h = self.cache.hash("user")
        h.set({"name": "Alice", "email": "alice@test.com"})
        self.assertEqual(h.get("name"), "Alice")
        all_fields = h.get_all()
        self.assertEqual(len(all_fields), 2)

    def test_to_json(self):
        h = self.cache.hash("user")
        h.set({"name": "Bob"})
        j = h.to_json()
        parsed = json.loads(j)
        self.assertEqual(parsed["name"], "Bob")

    def test_from_json(self):
        h = self.cache.hash("user")
        h.from_json('{"city": "NYC", "age": "30"}')
        self.assertEqual(h.get("city"), "NYC")

    def test_delete_fields(self):
        h = self.cache.hash("user")
        h.set({"name": "Alice", "email": "alice@test.com", "city": "NYC"})
        self.assertEqual(h.delete_fields("email", "city", "missing"), 2)
        self.assertEqual(h.get_all(), {"name": "Alice"})


class TestCacheSortedSet(unittest.TestCase):
    def setUp(self):
        self.client = make_client()
        self.cache_name = unique_name("zset")
        self.client.create_cache(self.cache_name)
        self.cache = self.client.cache(self.cache_name)

    def tearDown(self):
        self.client.delete_cache(self.cache_name)

    def test_add_and_range(self):
        lb = self.cache.sorted_set("lb")
        lb.add(("alice", 100), ("bob", 200), ("charlie", 50))
        entries = lb.range(0, -1)
        self.assertEqual(len(entries), 3)
        self.assertEqual(entries[0]["member"], "charlie")

    def test_score_and_rank(self):
        lb = self.cache.sorted_set("lb")
        lb.add(("alice", 100), ("bob", 200))
        self.assertEqual(lb.score("alice"), 100)
        self.assertEqual(lb.rank("bob"), 1)

    def test_incr_by(self):
        lb = self.cache.sorted_set("lb")
        lb.add(("alice", 100))
        new_score = lb.incr_by("alice", 50)
        self.assertEqual(new_score, 150)

    def test_range_by_score(self):
        lb = self.cache.sorted_set("lb")
        lb.add(("alice", 100), ("bob", 200), ("charlie", 50), ("dave", 150.5))
        entries = lb.range_by_score(100, 150.5)
        self.assertEqual([e["member"] for e in entries], ["alice", "dave"])
        self.assertEqual(lb.range_by_score(1000, 2000), [])


class TestCacheQueue(unittest.TestCase):
    def setUp(self):
        self.client = make_client()
        self.cache_name = unique_name("queue")
        self.client.create_cache(self.cache_name)
        self.cache = self.client.cache(self.cache_name)

    def tearDown(self):
        self.client.delete_cache(self.cache_name)

    def test_fifo(self):
        q = self.cache.queue("jobs", max_size=0)
        q.enqueue("first")
        q.enqueue("second")
        self.assertEqual(q.dequeue(), "first")
        self.assertEqual(q.peek(), "second")

    def test_bounded(self):
        q = self.cache.queue("bounded", max_size=3)
        for i in range(5):
            q.enqueue(f"item{i}")
        self.assertEqual(q.dequeue(), "item2")


class TestCacheStack(unittest.TestCase):
    def setUp(self):
        self.client = make_client()
        self.cache_name = unique_name("stack")
        self.client.create_cache(self.cache_name)
        self.cache = self.client.cache(self.cache_name)

    def tearDown(self):
        self.client.delete_cache(self.cache_name)

    def test_lifo(self):
        s = self.cache.stack("undo")
        s.push("action1")
        s.push("action2")
        self.assertEqual(s.pop(), "action2")
        self.assertEqual(s.peek(), "action1")


class TestCachePubSub(unittest.TestCase):
    def setUp(self):
        self.client = make_client()
        self.cache_name = unique_name("pubsub")
        self.client.create_cache(self.cache_name)
        self.cache = self.client.cache(self.cache_name)

    def tearDown(self):
        self.client.delete_cache(self.cache_name)

    def test_publish_and_read(self):
        ch = self.cache.pubsub("events", max_size=100)
        seq = ch.publish('{"type": "test"}')
        self.assertGreater(seq, 0)

        msgs = ch.read("consumer-1", count=10)
        self.assertEqual(len(msgs), 1)
        self.assertEqual(msgs[0]["value"], '{"type": "test"}')

    def test_cursor_advances(self):
        ch = self.cache.pubsub("events")
        ch.publish("msg1")
        ch.publish("msg2")

        msgs1 = ch.read("c1", count=10)
        self.assertEqual(len(msgs1), 2)

        ch.publish("msg3")
        msgs2 = ch.read("c1", count=10)
        self.assertEqual(len(msgs2), 1)

    def test_consumer_group(self):
        ch = self.cache.pubsub("jobs")
        ch.create_group("workers")

        ch.publish("job1")
        ch.publish("job2")

        msg = ch.claim("workers", "w1")
        self.assertIsNotNone(msg)
        self.assertEqual(msg["value"], "job1")

        ch.ack("workers", msg["seq"])

    def test_reclaim(self):
        ch = self.cache.pubsub("jobs")
        ch.create_group("workers")
        ch.publish("job1")
        msg = ch.claim("workers", "w1")
        self.assertEqual(ch.reclaim("workers", "w2", timeout=60), [])
        # Claims are stamped in whole seconds; a zero timeout reclaims one
        # made in an earlier second.
        time.sleep(1.1)
        reclaimed = ch.reclaim("workers", "w2", timeout=0)
        self.assertEqual([(m["seq"], m["value"]) for m in reclaimed], [(msg["seq"], "job1")])

    def test_trim(self):
        ch = self.cache.pubsub("events")
        ch.publish("a")
        ch.publish("b")
        self.assertEqual(ch.trim(3600), 0)
        self.assertEqual(ch.info()["message_count"], 2)
        with self.assertRaises(APIError) as ctx:
            ch.trim(0)
        self.assertEqual(ctx.exception.status_code, 400)


class TestCacheWebSocket(unittest.TestCase):
    """WebSocket pubsub tests. Requires: pip install websocket-client"""

    def setUp(self):
        self.client = make_client()
        self.cache_name = unique_name("ws")
        self.client.create_cache(self.cache_name)

    def tearDown(self):
        self.client.delete_cache(self.cache_name)

    def test_websocket_subscribe_and_publish(self):
        try:
            import websocket
        except ImportError:
            self.skipTest("websocket-client not installed")

        ws_url = f"{INTEG_WS_URL}/apps/cache/ws/{self.cache_name}"
        ws = websocket.create_connection(ws_url, timeout=5, header=[f"Authorization: Bearer {INTEG_TOKEN}"])

        connected = json.loads(ws.recv())
        self.assertEqual(connected["type"], "connected")

        ws.send(json.dumps({
            "action": "subscribe",
            "channel": "test-ws",
            "consumer": "py-test",
        }))
        sub_resp = json.loads(ws.recv())
        self.assertEqual(sub_resp["type"], "subscribed")

        ws.send(json.dumps({
            "action": "publish",
            "channel": "test-ws",
            "value": '{"hello":"from-python"}',
        }))
        pub_resp = json.loads(ws.recv())
        self.assertEqual(pub_resp["type"], "published")

        msg = json.loads(ws.recv())
        self.assertEqual(msg["type"], "message")
        self.assertEqual(msg["value"], '{"hello":"from-python"}')

        ws.send(json.dumps({"action": "unsubscribe", "channel": "test-ws"}))
        unsub = json.loads(ws.recv())
        self.assertEqual(unsub["type"], "unsubscribed")

        ws.close()


class TestCacheWatch(unittest.TestCase):
    """Watches through the client's PubSubWS: no cursor, nothing proposed,
    only what is published after the point watched from."""

    def setUp(self):
        self.client = make_client()
        self.cache_name = unique_name("watch")
        self.client.create_cache(self.cache_name)
        self.channel = self.client.cache(self.cache_name).pubsub("events", 0, 0)

    def tearDown(self):
        self.client.delete_cache(self.cache_name)

    def _ws(self):
        from localitas_client.client import PubSubWS
        ws = PubSubWS(f"{INTEG_WS_URL}/apps/cache/ws/{self.cache_name}", token=INTEG_TOKEN)
        self.addCleanup(ws.close)
        return ws

    def test_watch_after_the_noted_last_seq(self):
        import queue
        # Numbers come from the cluster's log: they only increase.
        self.channel.publish("a")
        b = self.channel.publish("b")
        noted = self.channel.last_seq()
        self.assertEqual(noted, b)
        c = self.channel.publish("c")

        got = queue.Queue()
        self._ws().watch("events", noted, got.put)
        first = got.get(timeout=10)
        self.assertEqual((first["seq"], first["value"]), (c, "c"))
        d = self.channel.publish("d")
        second = got.get(timeout=10)
        self.assertEqual((second["seq"], second["value"]), (d, "d"))
        self.assertLess(noted, c)
        self.assertLess(c, d)

    def test_watch_latest_sees_only_what_comes_next(self):
        import queue
        import threading
        for v in ("old1", "old2", "old3"):
            self.channel.publish(v)

        got = queue.Queue()
        started = threading.Event()
        ws = self._ws()
        ws.on("subscribed", lambda _msg: started.set())
        ws.watch_latest("events", got.put)
        self.assertTrue(started.wait(10), "the watch never started")
        new = self.channel.publish("new")
        msg = got.get(timeout=10)
        self.assertEqual((msg["seq"], msg["value"]), (new, "new"))
        time.sleep(0.2)
        self.assertTrue(got.empty(), "the watch delivered more than what came next")

    def test_subscribe_in_small_batches_delivers_the_whole_backlog(self):
        import queue
        from localitas_client.client import PubSubWS
        seqs = [self.channel.publish(f"m{i}") for i in range(5)]

        got = queue.Queue()
        ws = PubSubWS(f"{INTEG_WS_URL}/apps/cache/ws/{self.cache_name}", token=INTEG_TOKEN, batch_size=2)
        self.addCleanup(ws.close)
        ws.subscribe("events", "batched", got.put)
        delivered = [got.get(timeout=10)["seq"] for _ in seqs]
        self.assertEqual(delivered, seqs)


if __name__ == "__main__":
    unittest.main()
