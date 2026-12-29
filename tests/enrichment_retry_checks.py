"""Model services that fail in different ways, run in the engine's environment.

The function is called directly: through Spark, the engine's own task retry can hide a failure.
"""

import importlib.util
import json
import socket
import struct
import threading
import urllib.error
from pathlib import Path

import pyarrow as pa

ROOT = Path(__file__).resolve().parent.parent


def example():
    spec = importlib.util.spec_from_file_location("enrich_example", ROOT / "ai/enrich-with-a-model/main.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def read_request(client):
    """Read the headers and the whole body: closing with unread bytes would reset the connection."""
    request = b""
    while b"\r\n\r\n" not in request:
        chunk = client.recv(65536)
        assert chunk, "the client closed before sending its headers"
        request += chunk
    head, _, body = request.partition(b"\r\n\r\n")
    length = next(
        int(line.split(b":")[1])
        for line in head.split(b"\r\n")
        if line.lower().startswith(b"content-length:")
    )
    while len(body) < length:
        chunk = client.recv(65536)
        assert chunk, "the client closed before sending its body"
        body += chunk
    return head + b"\r\n\r\n" + body


def serve(listener, connections):
    reply = json.dumps({"label": "bug"}).encode()
    while True:
        client, _ = listener.accept()
        connections.append(read_request(client))
        if len(connections) == 1:  # reset: the client sees ConnectionResetError
            client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        elif len(connections) > 2:  # the second closes without a reply, the third part way through one
            head = f"HTTP/1.1 200 OK\r\nContent-Length: {len(reply)}\r\nConnection: close\r\n\r\n"
            client.sendall(head.encode() + (reply[:5] if len(connections) == 3 else reply))
        client.close()


def serve_statuses(listener, statuses, connections):
    """Answer each request with the next status; 200 carries a label."""
    for status in statuses:
        client, _ = listener.accept()
        connections.append(read_request(client))
        body = json.dumps({"label": "bug"}).encode() if status == 200 else b"{}"
        head = f"HTTP/1.1 {status} x\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n"
        client.sendall(head.encode() + body)
        client.close()


def ask(server, *args):
    """The labels, or the HTTP status of the error raised, and the number of connections made."""
    listener = socket.create_server(("127.0.0.1", 0))
    connections: list[bytes] = []
    threading.Thread(target=server, args=(listener, *args, connections), daemon=True).start()
    url = f"http://127.0.0.1:{listener.getsockname()[1]}/label"
    texts = pa.RecordBatch.from_pydict({"text": ["It crashes"]})
    try:
        rows = [row for batch in example().make_ask(url)(iter([texts])) for row in batch.to_pylist()]
        return [row["label"] for row in rows], len(connections)
    except urllib.error.HTTPError as error:
        return error.code, len(connections)


def check(spark, engine):
    observed = {"lost connections": ask(serve)}
    expected = {"lost connections": (["bug"], 4)}
    for status in (429, 500, 503):  # retried, then answered
        observed[status] = ask(serve_statuses, [status, 200])
        expected[status] = (["bug"], 2)
    observed["client error"] = ask(serve_statuses, [404, 200])  # not retried
    expected["client error"] = (404, 1)
    observed["gives up"] = ask(serve_statuses, [500] * 5)
    expected["gives up"] = (500, 4)
    assert observed == expected, observed
    return {str(case): connections for case, (_, connections) in observed.items()}
