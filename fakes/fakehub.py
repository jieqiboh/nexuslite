#!/usr/bin/env python3
"""fakehub: a tiny WebSocket JSON hub standing in for a real pub/sub hub.

Protocol (JSON text frames):
  client -> hub  {"op":"subscribe","topic":T}
                 {"op":"unsubscribe","topic":T}
                 {"op":"publish","topic":T,"value":V,"ts":MS,"echo":bool}
  hub -> client  {"op":"value","topic":T,"value":V,"ts":MS,"from":CLIENT}

Behaviour:
  * Keeps the last value per topic and sends it straight back on subscribe.
  * A publish goes to every subscriber of the topic except the sender,
    unless the publish sets "echo": true.
  * Messages are processed one at a time, so every client sees publishes
    in the same order.

Failure switches (for fault drills):
  --kill-every SECONDS     drop every connection periodically
  --delay TOPIC=MS         delay delivery of one topic (repeatable)
  admin messages:          {"op":"admin","action":"kill_all"}
                           {"op":"admin","action":"delay","topic":T,"ms":N}
                           {"op":"admin","action":"dump"}  -> {"op":"dump","last":{...}}
"""

import argparse
import asyncio
import json
import logging
import time

import websockets

log = logging.getLogger("fakehub")


class Hub:
    def __init__(self, delays=None):
        self.last = {}            # topic -> (value, ts, from)
        self.subs = {}            # topic -> set(ws)
        self.clients = set()
        self.delays = dict(delays or {})
        self.lock = asyncio.Lock()
        self.next_id = 1

    async def send(self, ws, msg):
        try:
            await ws.send(json.dumps(msg))
        except websockets.ConnectionClosed:
            pass

    async def deliver(self, targets, msg):
        delay = self.delays.get(msg["topic"], 0)
        if delay:
            async def later():
                await asyncio.sleep(delay / 1000)
                for ws in targets:
                    await self.send(ws, msg)
            asyncio.create_task(later())
        else:
            for ws in targets:
                await self.send(ws, msg)

    async def handle(self, ws):
        name = f"client{self.next_id}"
        self.next_id += 1
        self.clients.add(ws)
        log.info("%s connected (%d clients)", name, len(self.clients))
        try:
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    await self.send(ws, {"op": "error", "message": "bad json"})
                    continue
                async with self.lock:  # one message at a time: a single global order
                    await self.on_message(ws, name, msg)
        except websockets.ConnectionClosed:
            pass
        finally:
            self.clients.discard(ws)
            for s in self.subs.values():
                s.discard(ws)
            log.info("%s disconnected (%d clients)", name, len(self.clients))

    async def on_message(self, ws, name, msg):
        op = msg.get("op")
        topic = msg.get("topic")
        if op == "subscribe" and topic:
            self.subs.setdefault(topic, set()).add(ws)
            if topic in self.last:
                value, ts, frm = self.last[topic]
                await self.deliver([ws], {"op": "value", "topic": topic, "value": value, "ts": ts, "from": frm})
        elif op == "unsubscribe" and topic:
            self.subs.get(topic, set()).discard(ws)
        elif op == "publish" and topic:
            value, ts = msg.get("value"), msg.get("ts") or int(time.time() * 1000)
            self.last[topic] = (value, ts, name)
            targets = [s for s in self.subs.get(topic, set()) if s is not ws or msg.get("echo")]
            await self.deliver(targets, {"op": "value", "topic": topic, "value": value, "ts": ts, "from": name})
        elif op == "admin":
            await self.admin(ws, msg)
        else:
            await self.send(ws, {"op": "error", "message": f"unknown message {msg!r}"})

    async def admin(self, ws, msg):
        action = msg.get("action")
        if action == "kill_all":
            log.warning("admin: killing all connections")
            for c in list(self.clients):
                if c is not ws:
                    asyncio.create_task(c.close())
        elif action == "delay":
            self.delays[msg["topic"]] = int(msg.get("ms", 0))
            log.warning("admin: delay %s by %s ms", msg["topic"], msg.get("ms"))
        elif action == "dump":
            await self.send(ws, {"op": "dump", "last": {t: v for t, (v, _, _) in self.last.items()}})

    async def kill_loop(self, every):
        while True:
            await asyncio.sleep(every)
            log.warning("kill switch: dropping %d connections", len(self.clients))
            for c in list(self.clients):
                asyncio.create_task(c.close())


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--kill-every", type=float, default=0)
    ap.add_argument("--delay", action="append", default=[], metavar="TOPIC=MS")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s fakehub %(levelname)s %(message)s")
    delays = {t: int(ms) for t, ms in (d.split("=", 1) for d in args.delay)}
    hub = Hub(delays)
    async with websockets.serve(hub.handle, args.host, args.port, ping_interval=None):
        log.info("listening on ws://%s:%d/hub", args.host, args.port)
        if args.kill_every:
            asyncio.create_task(hub.kill_loop(args.kill_every))
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
