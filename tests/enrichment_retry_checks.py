"""A model service that fails its first three replies, run in the engine's environment.

The function is called directly: through Spark, the engine's own task retry can hide a failure.
"""

import importlib.util
import json
import socket
import struct
import threading
from pathlib import Path

import pyarrow as pa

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
        elif len(connections) > 2:  # the second closes without a reply, the third part way through one
            head = f"HTTP/1.1 200 OK\r\nContent-Length: {len(reply)}\r\nConnection: close\r\n\r\n"
            client.sendall(head.encode() + (reply[:5] if len(connections) == 3 else reply))
        client.close()


def check(spark, engine):
    listener = socket.create_server(("127.0.0.1", 0))
    connections: list[bytes] = []
    threading.Thread(target=serve, args=(listener, connections), daemon=True).start()
    url = f"http://127.0.0.1:{listener.getsockname()[1]}/label"
    texts = pa.RecordBatch.from_pydict({"text": ["It crashes"]})
    rows = [row for batch in example().make_ask(url)(iter([texts])) for row in batch.to_pylist()]
    assert rows == [{"text": "It crashes", "label": "bug"}], rows
    assert len(connections) == 4, f"{len(connections)} connections"
    return {"connections": len(connections)}
