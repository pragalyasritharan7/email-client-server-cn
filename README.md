# TCP Email Client/Server (Python)

Simple email client-server simulation using **TCP sockets** and a **length-prefixed JSON protocol**.

## Features

- Server manages **multiple user mailboxes**
- Client can `LOGIN`, `SEND_EMAIL`, `LIST_MESSAGES`, and `READ_MESSAGE`
- Clear error messages for invalid users, empty mailboxes, and failed deliveries
- Persistent storage on disk + log file for all transactions/errors

## Run

Open two terminals:

### 1) Start the server
```powershell
python .\server.py --host 127.0.0.1 --port 9009
```

On first run, the server creates:
- `data/users.json` (default users: `alice`, `bob`, `carol`)
- `logs/email_transactions.log`
- mailbox folders under `data/mailboxes/`

### 2) Start a client
```powershell
python .\client.py --host 127.0.0.1 --port 9009 --user alice
```

Then choose:
- `1` to send an email (end message body with a single line `.`)
- `2` to list your mailbox
- `3` to read an email by id

## Notes / Protocol

- Requests and responses are JSON objects framed as: `4-byte length prefix + UTF-8 JSON payload`.
- The server is designed for simple lab/testing usage (no encryption/auth beyond checking usernames in `data/users.json`).

## Files

This project is self-contained in just two entrypoints: `server.py` and `client.py`.

