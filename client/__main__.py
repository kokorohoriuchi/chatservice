"""Entry point for the interactive chat client.

Connects to a chat server, sends whatever the user types, and prints incoming
messages.
"""

from __future__ import annotations

import argparse
import asyncio
import logging

from client.client import ChatClient

# The client is an interactive terminal program. Logging is disabled so the chat
# output stays clean; chat messages are printed directly.
logging.disable(logging.CRITICAL)


def parse_args() -> argparse.Namespace:
    """Parse the --host, --port, --username, and --filename command line arguments."""
    parser = argparse.ArgumentParser(description="Connect to a chat server.")
    parser.add_argument("--host", required=True, help="Chat server host.")
    parser.add_argument("--port", required=True, type=int, help="Chat server port.")
    parser.add_argument("--username", required=True, help="Name to join under.")
    parser.add_argument("--filename", required=True, help="Name of chat history jsonl file.")

    return parser.parse_args()


async def _run(client: ChatClient) -> None:
    """Connect, then read lines from standard input until the user quits."""
    await client.connect()
    print(f"Connected to {client.host}:{client.port} as {client.username}. Type a message.")

    try:
        while True:
            try:
                line = await asyncio.to_thread(input, "> ")
            except EOFError:
                break

            text = line.strip()
            if not text:
                continue

            await client.send_message(text)
    except KeyboardInterrupt:
        pass
    finally:
        await client.close()


def main() -> None:
    """Connect, then read from standard input until the user quits."""
    args = parse_args()
    client = ChatClient(args.host, args.port, args.username, args.filename)

    asyncio.run(_run(client))


if __name__ == "__main__":
    main()
