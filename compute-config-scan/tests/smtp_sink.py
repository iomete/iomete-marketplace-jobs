#!/usr/bin/env python3
"""A mail server that accepts every message and keeps it, for tests and for trying the report mail out.

    python tests/smtp_sink.py --port 1025 --out /some/folder     # one .eml file per message, a line each

It speaks plain SMTP only (SCAN_SMTP_SECURITY=none), accepts any login, and refuses a recipient whose
address starts with "refused". Nothing is delivered anywhere.
"""

from __future__ import annotations

import argparse
import base64
import socketserver
import threading
from email import message_from_bytes, policy
from pathlib import Path


class Sink(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address=("127.0.0.1", 0), out: Path | None = None):
        super().__init__(address, Session)
        self.messages: list[dict] = []     # {"from", "to", "login", "message" (EmailMessage), "raw"}
        self.out = out
        self.lock = threading.Lock()

    @property
    def port(self) -> int:
        return self.server_address[1]

    def start(self) -> "Sink":
        threading.Thread(target=self.serve_forever, daemon=True).start()
        return self

    def stop(self) -> None:
        self.shutdown()
        self.server_close()

    def keep(self, item: dict) -> None:
        with self.lock:
            self.messages.append(item)
            n = len(self.messages)
        subject = item["message"]["Subject"]
        if self.out:
            self.out.mkdir(parents=True, exist_ok=True)
            (self.out / f"{n:03d}.eml").write_bytes(item["raw"])
            print(f"{n:03d}.eml  from {item['from']}  to {', '.join(item['to'])}  login {item['login'] or '-'}  "
                  f"{subject}", flush=True)


class Session(socketserver.StreamRequestHandler):
    def reply(self, text: str) -> None:
        self.wfile.write(text.encode() + b"\r\n")

    def handle(self) -> None:
        sender, recipients, login = "", [], ""
        self.reply("220 sink ready")
        while True:
            line = self.rfile.readline()
            if not line:
                return
            command = line.decode("utf-8", "replace").strip()
            verb = command.upper()
            if verb.startswith(("EHLO", "HELO")):
                self.wfile.write(b"250-sink\r\n250-AUTH PLAIN LOGIN\r\n250 8BITMIME\r\n")
            elif verb.startswith("AUTH PLAIN"):
                blob = command[10:].strip()
                if not blob:
                    self.reply("334 ")
                    blob = self.rfile.readline().decode().strip()
                login = base64.b64decode(blob).split(b"\0")[1].decode()
                self.reply("235 ok")
            elif verb.startswith("AUTH LOGIN"):
                self.reply("334 VXNlcm5hbWU6")
                login = base64.b64decode(self.rfile.readline().strip()).decode()
                self.reply("334 UGFzc3dvcmQ6")
                self.rfile.readline()
                self.reply("235 ok")
            elif verb.startswith("MAIL FROM:"):
                sender, recipients = command[10:].split()[0].strip("<>"), []
                self.reply("250 ok")
            elif verb.startswith("RCPT TO:"):
                address = command[8:].strip().strip("<>")
                if address.lower().startswith("refused"):
                    self.reply("550 no such user")
                else:
                    recipients.append(address)
                    self.reply("250 ok")
            elif verb == "DATA":
                if not recipients:
                    self.reply("554 no valid recipients")
                    continue
                self.reply("354 end with .")
                body = []
                while True:
                    data = self.rfile.readline()
                    if not data or data.rstrip(b"\r\n") == b".":
                        break
                    body.append(data[1:] if data.startswith(b"..") else data)
                raw = b"".join(body)
                self.server.keep({"from": sender, "to": recipients, "login": login, "raw": raw,
                                  "message": message_from_bytes(raw, policy=policy.default)})
                self.reply("250 kept")
            elif verb == "QUIT":
                self.reply("221 bye")
                return
            else:   # RSET, NOOP and anything else
                self.reply("250 ok")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", default="127.0.0.1", help="address to listen on (default 127.0.0.1)")
    parser.add_argument("--port", type=int, default=1025)
    parser.add_argument("--out", required=True, help="folder for the received messages")
    args = parser.parse_args()
    sink = Sink((args.host, args.port), Path(args.out))
    print(f"listening on {args.host}:{sink.port}, writing to {args.out}", flush=True)
    try:
        sink.serve_forever()
    except KeyboardInterrupt:
        pass
