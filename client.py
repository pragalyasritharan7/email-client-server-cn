import argparse
import json
import socket
import struct
from typing import Any, Dict


_LEN_STRUCT = struct.Struct("!I")  # 4-byte big-endian length prefix


def send_json(sock: socket.socket, payload: Dict[str, Any]) -> None:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    header = _LEN_STRUCT.pack(len(data))
    sock.sendall(header + data)


def _recv_exactly(sock: socket.socket, num_bytes: int) -> bytes:
    buf = bytearray()
    while len(buf) < num_bytes:
        chunk = sock.recv(num_bytes - len(buf))
        if not chunk:
            raise ConnectionError("Connection closed while receiving data.")
        buf.extend(chunk)
    return bytes(buf)


def recv_json(sock: socket.socket) -> Dict[str, Any]:
    header = _recv_exactly(sock, _LEN_STRUCT.size)
    (length,) = _LEN_STRUCT.unpack(header)
    if length <= 0 or length > 50_000_000:
        raise ValueError(f"Invalid frame length: {length}")
    payload_bytes = _recv_exactly(sock, length)
    obj = json.loads(payload_bytes.decode("utf-8"))
    if not isinstance(obj, dict):
        raise ValueError("Top-level JSON value must be an object.")
    return obj


def _print_server_resp(resp: Dict[str, Any]) -> None:
    if resp.get("status") == "OK":
        # Keep output simple and command-friendly.
        print(resp.get("message", "OK"))
        return
    print(f"{resp.get('error_code', 'ERROR')}: {resp.get('message', 'Unknown error')}")


def _input_multiline(prompt: str) -> str:
    print(prompt)
    print("End with a single line containing only '.'")
    lines = []
    while True:
        line = input()
        if line.strip() == ".":
            break
        lines.append(line)
    return "\n".join(lines)


def run_client(host: str, port: int, username: str) -> None:
    sock = socket.create_connection((host, port), timeout=10)
    try:
        send_json(sock, {"type": "LOGIN", "username": username})
        resp = recv_json(sock)
        if resp.get("status") != "OK":
            _print_server_resp(resp)
            return

        print(f"Logged in as '{username}'.")

        while True:
            print("\nChoose an option:")
            print("1) Send email")
            print("2) List my messages")
            print("3) Read an email by id")
            print("4) Quit")
            choice = input("> ").strip()

            if choice == "1":
                to_user = input("To (recipient username): ").strip()
                subject = input("Subject: ").strip()
                body = _input_multiline("Enter message body")
                send_json(
                    sock,
                    {
                        "type": "SEND_EMAIL",
                        "to": to_user,
                        "subject": subject,
                        "body": body,
                    },
                )
                resp = recv_json(sock)
                if resp.get("status") == "OK":
                    print(f"Delivered to '{resp.get('to')}'. Message id: {resp.get('message_id')}")
                else:
                    _print_server_resp(resp)

            elif choice == "2":
                send_json(sock, {"type": "LIST_MESSAGES"})
                resp = recv_json(sock)
                if resp.get("status") != "OK":
                    _print_server_resp(resp)
                    continue

                messages = resp.get("messages", [])
                if not messages:
                    print("Mailbox is empty.")
                    continue

                print("\nMessages:")
                for m in messages:
                    print(f"- id={m.get('id')} from={m.get('from')} subject={m.get('subject')} time={m.get('timestamp')}")

            elif choice == "3":
                mid = input("Message id to read: ").strip()
                if not mid.isdigit():
                    print("Invalid id. Please enter a numeric message id.")
                    continue
                send_json(sock, {"type": "READ_MESSAGE", "message_id": int(mid)})
                resp = recv_json(sock)
                if resp.get("status") != "OK":
                    _print_server_resp(resp)
                    continue

                msg = resp.get("message", {})
                print("\n--- Email ---")
                print(f"ID: {msg.get('id')}")
                print(f"From: {msg.get('from')}")
                print(f"To: {msg.get('to')}")
                print(f"Subject: {msg.get('subject')}")
                print(f"Time (UTC): {msg.get('timestamp')}")
                print("\nBody:\n" + str(msg.get("body", "")))
                print("--------------")

            elif choice == "4" or choice.lower() in {"q", "quit", "exit"}:
                print("Goodbye.")
                break
            else:
                print("Unknown option. Choose 1, 2, 3, or 4.")

    finally:
        try:
            sock.close()
        except Exception:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="TCP email client (simple mailbox simulation).")
    parser.add_argument("--host", default="127.0.0.1", help="Server host (default: 127.0.0.1).")
    parser.add_argument("--port", type=int, default=9009, help="Server port (default: 9009).")
    parser.add_argument("--user", required=True, help="Username to login (must exist in server data/users.json).")
    args = parser.parse_args()

    run_client(host=args.host, port=args.port, username=args.user)


if __name__ == "__main__":
    main()

