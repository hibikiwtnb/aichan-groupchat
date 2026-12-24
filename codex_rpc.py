#!/usr/bin/env python3
"""Minimal JSON-RPC client for Codex app-server stdio compaction."""
import json
import threading


class Rpc:
    """Minimal JSON-RPC client for Codex app-server stdio."""

    def __init__(self, proc, out):
        self.proc = proc
        self.out = out
        self.pending = {}
        self.lock = threading.Lock()
        self.write_lock = threading.Lock()
        self.counter = 0
        self.turn_done = threading.Event()
        self.turn_status = ""
        self.thread = ""
        self.active_turn = ""
        threading.Thread(target=self.read, daemon=True).start()

    def read(self):
        assert self.proc.stdout is not None
        for raw in self.proc.stdout:
            line = raw.decode("utf-8", "replace")
            self.out.write(line)
            try:
                msg = json.loads(line)
            except ValueError:
                continue
            if not isinstance(msg, dict):
                continue
            if "id" in msg and ("result" in msg or "error" in msg):
                with self.lock:
                    waiter = self.pending.pop(msg["id"], None)
                if waiter is not None:
                    waiter["result"] = msg
                    waiter["event"].set()
                continue
            self.notify(msg)

    def notify(self, msg):
        method = msg.get("method", "")
        params = msg.get("params") or {}
        if method == "turn/started":
            turn = params.get("turn") or {}
            self.active_turn = turn.get("id") or params.get("turnId") or self.active_turn
        elif method == "turn/completed":
            turn = params.get("turn") or {}
            self.turn_status = turn.get("status") or params.get("status") or ""
            self.active_turn = ""
            self.turn_done.set()

    def request(self, method, params, timeout=30):
        with self.write_lock:
            self.counter += 1
            request_id = self.counter
            waiter = {"event": threading.Event(), "result": None}
            with self.lock:
                self.pending[request_id] = waiter
            line = json.dumps({"jsonrpc": "2.0", "id": request_id,
                               "method": method, "params": params}) + "\n"
            assert self.proc.stdin is not None
            self.proc.stdin.write(line.encode())
            self.proc.stdin.flush()
        if not waiter["event"].wait(timeout):
            with self.lock:
                self.pending.pop(request_id, None)
            raise TimeoutError(method)
        result = waiter["result"] or {}
        if "error" in result:
            raise RuntimeError(json.dumps(result["error"], ensure_ascii=False))
        return result.get("result") or {}
