#!/usr/bin/env python3
"""fakehub: a tiny SignalR-style topic hub (JSON hub protocol over WebSocket).

Every message is a JSON object followed by the record separator \\x1e.

  handshake    client -> hub  {"protocol":"json","version":1}
               hub -> client  {}
  invocations  client -> hub  {"type":1,"target":"Subscribe","arguments":[T]}
                              {"type":1,"target":"Unsubscribe","arguments":[T]}
                              {"type":1,"target":"Publish","arguments":[T,V,TS]}
               hub -> client  {"type":1,"target":"ReceiveValue","arguments":[T,V,TS,FROM]}
  keep-alive   both ways      {"type":6}
  close        hub -> client  {"type":7,"error":"..."}

Behaviour:
  * Keeps the last value per topic and sends it straight back on subscribe.
  * A publish goes to every other subscriber of the topic.
  * Messages are processed one at a time, so every client sees publishes
    in the same order.

Failure switches (for fault drills):
  --kill-every SECONDS     drop every connection periodically
  admin invocations:       target "AdminKillAll"  (drop every other connection)
                           target "AdminDump"     -> target "Dump", arguments [{topic: value}]
"""

import argparse
import asyncio
import json
import logging
import time

import websockets

log = logging.getLogger("fakehub")
RS = "\x1e"


def frame(msg):
    return json.dumps(msg) + RS


class Hub:
    def __init__(self):
        self.last = {}     # topic -> (value, ts, from)
        self.subs = {}     # topic -> set(ws)
        self.clients = set()
        self.lock = asyncio.Lock()
        self.next_id = 1

    async def send(self, ws, msg):
        try:
            await ws.send(frame(msg))
        except websockets.ConnectionClosed:
            pass

    async def receive_value(self, targets, topic, value, ts, frm):
        msg = {"type": 1, "target": "ReceiveValue", "arguments": [topic, value, ts, frm]}
        for ws in targets:
            await self.send(ws, msg)

    async def handshake(self, ws):
        raw = await asyncio.wait_for(ws.recv(), timeout=5)
        req = json.loads(raw.split(RS)[0])
        if req.get("protocol") != "json":
            await ws.send(frame({"error": f"unsupported protocol {req.get('protocol')!r}"}))
            return False
        await ws.send(frame({}))
        return True

    async def handle(self, ws):
        name = f"client{self.next_id}"
        self.next_id += 1
        try:
            if not await self.handshake(ws):
                return
        except (asyncio.TimeoutError, json.JSONDecodeError, websockets.ConnectionClosed):
            return
        self.clients.add(ws)
        log.info("%s connected (%d clients)", name, len(self.clients))
        try:
            async for raw in ws:
                for record in raw.split(RS):
                    if not record:
                        continue
                    try:
                        msg = json.loads(record)
                    except json.JSONDecodeError:
                        await self.send(ws, {"type": 7, "error": "bad json"})
                        return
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
        kind = msg.get("type")
        if kind == 6:
            await self.send(ws, {"type": 6})
            return
        if kind != 1:
            return
        target, args = msg.get("target"), msg.get("arguments") or []
        if target == "Subscribe" and args:
            topic = args[0]
            self.subs.setdefault(topic, set()).add(ws)
            if topic in self.last:
                value, ts, frm = self.last[topic]
                await self.receive_value([ws], topic, value, ts, frm)
        elif target == "Unsubscribe" and args:
            self.subs.get(args[0], set()).discard(ws)
        elif target == "Publish" and len(args) >= 2:
            topic, value = args[0], args[1]
            ts = args[2] if len(args) > 2 else int(time.time() * 1000)
            self.last[topic] = (value, ts, name)
            targets = [s for s in self.subs.get(topic, set()) if s is not ws]
            await self.receive_value(targets, topic, value, ts, name)
        elif target == "AdminKillAll":
            log.warning("admin: killing all connections")
            for c in list(self.clients):
                if c is not ws:
                    asyncio.create_task(c.close())
        elif target == "AdminDump":
            dump = {t: v for t, (v, _, _) in self.last.items()}
            await self.send(ws, {"type": 1, "target": "Dump", "arguments": [dump]})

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
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s fakehub %(levelname)s %(message)s")
    hub = Hub()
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
