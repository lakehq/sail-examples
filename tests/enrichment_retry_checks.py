"""A model service that loses its first two connections, run in the engine's environment."""

import importlib.util
import json
import socket
import struct
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def example():
    spec = importlib.util.spec_from_file_location("enrich_example", ROOT / "ai/enrich-with-a-model/main.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def serve(listener, connections):
    reply = json.dumps({"label": "bug"}).encode()
    while True:
        client, _ = listener.accept()
        connections.append(client.recv(65536))
        if len(connections) == 1:  # reset: the client sees ConnectionResetError
            client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        elif len(connections) > 2:  # the second connection closes without a reply
            head = f"HTTP/1.1 200 OK\r\nContent-Length: {len(reply)}\r\nConnection: close\r\n\r\n"
            client.sendall(head.encode() + reply)
        client.close()


def check(spark, engine):
    listener = socket.create_server(("127.0.0.1", 0))
    connections: list[bytes] = []
    threading.Thread(target=serve, args=(listener, connections), daemon=True).start()
    url = f"http://127.0.0.1:{listener.getsockname()[1]}/label"
    texts = spark.createDataFrame([("It crashes",)], "text string").coalesce(1)
    rows = [
        tuple(r) for r in texts.mapInArrow(example().make_ask(url), "text string, label string").collect()
    ]
    assert rows == [("It crashes", "bug")], rows
    assert len(connections) == 3, f"{len(connections)} connections"
    return {"connections": len(connections)}
