#!/usr/bin/env python3
"""Create a topic on mq-rust via the 4.9.8 Remoting admin command 17.

Usage: create-topic.py <remoting-port> <topic> <attributes>
Example: create-topic.py 39501 matrix5-lite-topic +message.type=LITE
"""
import json
import socket
import struct
import sys


def frame(header: dict, body: bytes) -> bytes:
    header_bytes = json.dumps(header, separators=(",", ":")).encode()
    # length covers: header-length field (4) + header + body
    total = 4 + len(header_bytes) + len(body)
    return (
        struct.pack(">i", total)
        + struct.pack(">i", len(header_bytes) & 0x00FFFFFF)
        + header_bytes
        + body
    )


def recv_exact(sock: socket.socket, size: int) -> bytes:
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise RuntimeError("connection closed")
        data += chunk
    return data


def main() -> None:
    port = int(sys.argv[1])
    topic = sys.argv[2]
    attributes = sys.argv[3] if len(sys.argv) > 3 else ""
    body = json.dumps(
        {
            "topicName": topic,
            "readQueueNums": 4,
            "writeQueueNums": 4,
            "perm": 6,
            "topicFilterType": "SINGLE_TAG",
            "topicSysFlag": 0,
            "order": False,
            "attributes": attributes,
        },
        separators=(",", ":"),
    ).encode()
    header = {
        "code": 17,
        "language": "RUST",
        "version": 0,
        "opaque": 1,
        "flag": 0,
        "extFields": {
            "topic": topic,
            "perm": "6",
            "attributes": attributes,
        },
    }
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(frame(header, body))
        total = struct.unpack(">i", recv_exact(sock, 4))[0]
        payload = recv_exact(sock, total)
        raw_header_len = struct.unpack(">i", payload[:4])[0]
        header_len = raw_header_len & 0x00FFFFFF
        response = json.loads(payload[4 : 4 + header_len])
        code = response.get("code")
        if code != 0:
            raise SystemExit(
                f"create topic {topic} failed: code={code} remark={response.get('remark')}"
            )


if __name__ == "__main__":
    main()
