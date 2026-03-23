import argparse
import json
import logging
import os
import socket
import struct
import threading
import traceback
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional


class JsonProtocolError(Exception):
    pass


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
            raise JsonProtocolError("Connection closed while receiving data.")
        buf.extend(chunk)
    return bytes(buf)


def recv_json(sock: socket.socket) -> Dict[str, Any]:
    header = _recv_exactly(sock, _LEN_STRUCT.size)
    (length,) = _LEN_STRUCT.unpack(header)
    if length <= 0 or length > 50_000_000:
        raise JsonProtocolError(f"Invalid frame length: {length}")
    payload_bytes = _recv_exactly(sock, length)
    try:
        obj = json.loads(payload_bytes.decode("utf-8"))
    except Exception as e:
        raise JsonProtocolError(f"Invalid JSON payload: {e}") from e
    if not isinstance(obj, dict):
        raise JsonProtocolError("Top-level JSON value must be an object.")
    return obj


def make_ok(**kwargs: Any) -> Dict[str, Any]:
    return {"status": "OK", **kwargs}


def make_error(error_code: str, message: str, **kwargs: Any) -> Dict[str, Any]:
    return {"status": "ERROR", "error_code": error_code, "message": message, **kwargs}


class InvalidUserError(Exception):
    pass


class EmptyMailboxError(Exception):
    pass


class MessageNotFoundError(Exception):
    pass


class DeliveryError(Exception):
    pass


@dataclass(frozen=True)
class MessageSummary:
    id: int
    from_user: str
    subject: str
    timestamp: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "from": self.from_user,
            "subject": self.subject,
            "timestamp": self.timestamp,
        }


class EmailStorage:
    """
    Persistent storage for user mailboxes backed by JSON files on disk.
    """

    def __init__(self, data_dir: str) -> None:
        self.data_dir = data_dir
        self.users_path = os.path.join(self.data_dir, "users.json")
        self.mailboxes_dir = os.path.join(self.data_dir, "mailboxes")

        self._locks_guard = threading.Lock()
        self._locks: Dict[str, threading.Lock] = {}

        self._users: Optional[set[str]] = None
        self._init_dirs()
        self._load_or_init_users()

    def _init_dirs(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(self.mailboxes_dir, exist_ok=True)

    def _load_or_init_users(self) -> None:
        if not os.path.exists(self.users_path):
            default_users = ["alice", "bob", "carol"]
            with open(self.users_path, "w", encoding="utf-8") as f:
                json.dump({"users": default_users}, f, ensure_ascii=False, indent=2)
        with open(self.users_path, "r", encoding="utf-8") as f:
            obj = json.load(f)
        users = obj.get("users", [])
        if not isinstance(users, list) or not all(isinstance(u, str) for u in users):
            raise ValueError("Invalid users.json format; expected {\"users\": [\"name\", ...]}.")
        self._users = {u.strip() for u in users if u.strip()}

    def is_valid_user(self, username: str) -> bool:
        if self._users is None:
            return False
        return username in self._users

    def _get_lock(self, username: str) -> threading.Lock:
        with self._locks_guard:
            lock = self._locks.get(username)
            if lock is None:
                lock = threading.Lock()
                self._locks[username] = lock
            return lock

    def _mailbox_dir(self, username: str) -> str:
        return os.path.join(self.mailboxes_dir, username)

    def _messages_path(self, username: str) -> str:
        return os.path.join(self._mailbox_dir(username), "messages.jsonl")

    def _meta_path(self, username: str) -> str:
        return os.path.join(self._mailbox_dir(username), "meta.json")

    def _ensure_mailbox(self, username: str) -> None:
        mailbox_dir = self._mailbox_dir(username)
        os.makedirs(mailbox_dir, exist_ok=True)
        if not os.path.exists(self._messages_path(username)):
            with open(self._messages_path(username), "w", encoding="utf-8"):
                pass
        if not os.path.exists(self._meta_path(username)):
            with open(self._meta_path(username), "w", encoding="utf-8") as f:
                json.dump({"next_id": 1}, f, ensure_ascii=False)

    def deliver_message(self, sender: str, recipient: str, subject: str, body: str) -> Dict[str, Any]:
        if not self.is_valid_user(sender):
            raise InvalidUserError(f"Invalid sender '{sender}'.")
        if not self.is_valid_user(recipient):
            raise InvalidUserError(f"Invalid recipient '{recipient}'.")

        lock = self._get_lock(recipient)
        with lock:
            self._ensure_mailbox(recipient)

            try:
                with open(self._meta_path(recipient), "r", encoding="utf-8") as f:
                    meta = json.load(f)
                next_id = int(meta.get("next_id", 1))
            except Exception as e:
                raise DeliveryError(f"Failed reading mailbox meta for '{recipient}': {e}") from e

            timestamp = datetime.now(timezone.utc).isoformat()
            msg = {
                "id": next_id,
                "from": sender,
                "to": recipient,
                "subject": subject,
                "body": body,
                "timestamp": timestamp,
            }

            try:
                meta["next_id"] = next_id + 1
                with open(self._meta_path(recipient), "w", encoding="utf-8") as f:
                    json.dump(meta, f, ensure_ascii=False)

                with open(self._messages_path(recipient), "a", encoding="utf-8") as f:
                    f.write(json.dumps(msg, ensure_ascii=False) + "\n")
            except Exception as e:
                raise DeliveryError(f"Failed delivering to '{recipient}': {e}") from e

        return msg

    def list_messages(self, username: str) -> List[Dict[str, Any]]:
        if not self.is_valid_user(username):
            raise InvalidUserError(f"Invalid user '{username}'.")

        mailbox_dir = self._mailbox_dir(username)
        messages_path = self._messages_path(username)
        if not os.path.exists(mailbox_dir) or not os.path.exists(messages_path):
            raise EmptyMailboxError("Mailbox is empty.")

        summaries: List[Dict[str, Any]] = []
        with open(messages_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                msg = json.loads(line)
                summaries.append(
                    MessageSummary(
                        id=int(msg["id"]),
                        from_user=str(msg["from"]),
                        subject=str(msg.get("subject", "")),
                        timestamp=str(msg.get("timestamp", "")),
                    ).to_dict()
                )

        if not summaries:
            raise EmptyMailboxError("Mailbox is empty.")
        return summaries

    def read_message(self, username: str, message_id: Any) -> Dict[str, Any]:
        if not self.is_valid_user(username):
            raise InvalidUserError(f"Invalid user '{username}'.")

        messages_path = self._messages_path(username)
        if not os.path.exists(messages_path):
            raise EmptyMailboxError("Mailbox is empty.")

        try:
            target_id = int(message_id)
        except Exception:
            raise MessageNotFoundError("Message ID is invalid.")

        with open(messages_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                msg = json.loads(line)
                if int(msg.get("id", -1)) == target_id:
                    return msg

        raise MessageNotFoundError(f"Message with id={target_id} not found.")


def setup_logger(log_path: str) -> logging.Logger:
    logger = logging.getLogger("email_server")
    logger.setLevel(logging.INFO)

    # Avoid duplicate handlers when re-running in the same interpreter.
    if not logger.handlers:
        os.makedirs(os.path.dirname(log_path), exist_ok=True)
        handler = logging.FileHandler(log_path, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        logger.addHandler(handler)
    return logger


def _require_str_field(obj: Dict[str, Any], key: str) -> Optional[str]:
    val = obj.get(key)
    if val is None:
        return None
    if not isinstance(val, str):
        return None
    return val


def handle_client(conn: socket.socket, addr: Any, storage: EmailStorage, logger: logging.Logger) -> None:
    logged_user: Optional[str] = None
    peer = f"{addr[0]}:{addr[1]}" if isinstance(addr, tuple) else str(addr)

    try:
        while True:
            try:
                req = recv_json(conn)
            except JsonProtocolError as e:
                logger.error("PROTOCOL_ERROR peer=%s error=%s", peer, e)
                try:
                    send_json(conn, make_error("PROTOCOL_ERROR", str(e)))
                finally:
                    break
            except (ConnectionResetError, OSError):
                break

            req_type = req.get("type")
            logger.info("REQ peer=%s type=%s payload=%s", peer, req_type, req)

            try:
                if req_type == "LOGIN":
                    username = _require_str_field(req, "username")
                    if not username:
                        resp = make_error("INVALID_REQUEST", "Field 'username' must be a non-empty string.")
                    elif not storage.is_valid_user(username):
                        resp = make_error("INVALID_USER", f"User '{username}' does not exist.")
                    else:
                        logged_user = username
                        resp = make_ok(message="Logged in.", username=username)

                elif req_type == "SEND_EMAIL":
                    if not logged_user:
                        resp = make_error("NOT_LOGGED_IN", "Please LOGIN before sending emails.")
                    else:
                        to_user = _require_str_field(req, "to")
                        subject = _require_str_field(req, "subject") or ""
                        body = _require_str_field(req, "body") or ""
                        if not to_user:
                            resp = make_error("INVALID_REQUEST", "Field 'to' must be a non-empty string.")
                        else:
                            msg = storage.deliver_message(
                                sender=logged_user,
                                recipient=to_user,
                                subject=subject,
                                body=body,
                            )
                            resp = make_ok(
                                message="Email delivered.",
                                message_id=int(msg["id"]),
                                to=to_user,
                                timestamp=str(msg.get("timestamp", "")),
                            )

                elif req_type == "LIST_MESSAGES":
                    if not logged_user:
                        resp = make_error("NOT_LOGGED_IN", "Please LOGIN before listing messages.")
                    else:
                        messages = storage.list_messages(logged_user)
                        resp = make_ok(messages=messages)

                elif req_type == "READ_MESSAGE":
                    if not logged_user:
                        resp = make_error("NOT_LOGGED_IN", "Please LOGIN before reading messages.")
                    else:
                        message_id = req.get("message_id")
                        if message_id is None:
                            resp = make_error("INVALID_REQUEST", "Field 'message_id' is required.")
                        else:
                            # Let storage validate/parse message_id and return consistent errors.
                            msg = storage.read_message(logged_user, message_id)
                            resp = make_ok(message=msg)

                else:
                    resp = make_error("INVALID_REQUEST", "Unknown request type. Use LOGIN, SEND_EMAIL, LIST_MESSAGES, READ_MESSAGE.")

            except InvalidUserError as e:
                logger.error("INVALID_USER peer=%s error=%s", peer, e)
                resp = make_error("INVALID_USER", str(e))
            except EmptyMailboxError as e:
                logger.info("EMPTY_MAILBOX peer=%s user=%s", peer, logged_user)
                resp = make_error("EMPTY_MAILBOX", str(e))
            except MessageNotFoundError as e:
                logger.info("MESSAGE_NOT_FOUND peer=%s user=%s error=%s", peer, logged_user, e)
                resp = make_error("MESSAGE_NOT_FOUND", str(e))
            except DeliveryError as e:
                logger.error("DELIVERY_ERROR peer=%s user=%s error=%s", peer, logged_user, e)
                resp = make_error("FAILED_DELIVERY", str(e))
            except Exception as e:
                logger.error("INTERNAL_ERROR peer=%s error=%s\n%s", peer, e, traceback.format_exc())
                resp = make_error("INTERNAL_ERROR", "Server error while processing request.")

            logger.info("RESP peer=%s type=%s resp=%s", peer, req_type, resp)
            send_json(conn, resp)

    finally:
        try:
            conn.close()
        except Exception:
            pass
        logger.info("DISCONNECT peer=%s", peer)


def run_server(host: str, port: int, data_dir: str, log_file: str) -> None:
    storage = EmailStorage(data_dir=data_dir)
    logger = setup_logger(log_path=log_file)

    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((host, port))
    server_sock.listen(20)
    print(f"Email server listening on {host}:{port}")
    print("Demo users are in data/users.json (default: alice, bob, carol).")

    try:
        while True:
            conn, addr = server_sock.accept()
            t = threading.Thread(target=handle_client, args=(conn, addr, storage, logger), daemon=True)
            t.start()
    except KeyboardInterrupt:
        print("\nServer shutting down...")
    finally:
        try:
            server_sock.close()
        except Exception:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="TCP email server (simple mailbox simulation).")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1).")
    parser.add_argument("--port", type=int, default=9009, help="Bind port (default: 9009).")
    parser.add_argument(
        "--data-dir",
        default=os.path.join(os.path.dirname(__file__), "data"),
        help="Where users.json and mailboxes are stored.",
    )
    parser.add_argument(
        "--log-file",
        default=os.path.join(os.path.dirname(__file__), "logs", "email_transactions.log"),
        help="Path to the transaction/error log file.",
    )
    args = parser.parse_args()

    run_server(host=args.host, port=args.port, data_dir=args.data_dir, log_file=args.log_file)


if __name__ == "__main__":
    main()

