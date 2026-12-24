#!/usr/bin/env python3
"""Dump raw RESP replies for `debug protocol` (and a few debug edge cases) from a server.

Usage: debug_protocol_diff.py <port> <resp2|resp3> <label>
One fresh connection per command, so a leftover frame can never leak into the next reply.
"""
import socket
import sys

CMDS = [
    ["debug", "protocol", "true"],
    ["debug", "protocol", "false"],
    ["debug", "protocol", "map"],
    ["debug", "protocol", "TRUE"],
    ["debug", "protocol", "False"],
    ["debug", "protocol", "MaP"],
    ["debug", "protocol", "zzz"],
    ["debug", "protocol", ""],
    ["debug", "protocol"],
    ["debug", "protocol", "true", "false"],
    ["debug", "PROTOCOL"],
    ["debug", "PROTOCOL", "true"],
    # not implemented on purpose (boolean-only scope), recorded as known divergence
    ["debug", "protocol", "string"],
    ["debug", "protocol", "integer"],
    ["debug", "protocol", "double"],
    ["debug", "protocol", "bignum"],
    ["debug", "protocol", "null"],
    ["debug", "protocol", "array"],
    ["debug", "protocol", "set"],
    ["debug", "protocol", "attrib"],
    ["debug", "protocol", "push"],
    ["debug", "protocol", "verbatim"],
    # pre-existing debug behavior, for context
    ["debug"],
    ["debug", "object"],
    ["debug", "zzz", "x"],
]


def encode(args):
    out = b"*%d\r\n" % len(args)
    for a in args:
        b = a.encode()
        out += b"$%d\r\n%s\r\n" % (len(b), b)
    return out


def read_all(sock, timeout=0.5):
    sock.settimeout(timeout)
    data = b""
    while True:
        try:
            chunk = sock.recv(65536)
        except socket.timeout:
            break
        if not chunk:
            break
        data += chunk
    return data


def run(port, resp3):
    lines = []
    for cmd in CMDS:
        s = socket.create_connection(("127.0.0.1", port), timeout=3)
        try:
            if resp3:
                s.sendall(encode(["HELLO", "3"]))
                read_all(s)  # consume the HELLO reply
            s.sendall(encode(cmd))
            reply = read_all(s)
        finally:
            s.close()
        lines.append("%-40s => %r" % (" ".join(cmd), reply))
    return lines


def main():
    port = int(sys.argv[1])
    resp3 = sys.argv[2] == "resp3"
    label = sys.argv[3]
    print("### %s port=%d %s" % (label, port, "RESP3 (HELLO 3)" if resp3 else "RESP2"))
    for line in run(port, resp3):
        print(line)
    print()


if __name__ == "__main__":
    main()
