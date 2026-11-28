"""Entry point for the interactive chat client.

Connects to a chat server, sends whatever the user types, and prints incoming
messages.
"""

from __future__ import annotations

import argparse
import logging

from nicegui import app, ui

from client.client import ChatClient

logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)

def parse_args() -> argparse.Namespace:
    """Parse the --host, --port, and --username command line arguments."""
    parser = argparse.ArgumentParser(description="Connect to a chat server.")
    parser.add_argument("--host", required=True, help="Chat server host.")
    parser.add_argument("--port", required=True, type=int, help="Chat server port.")
    parser.add_argument("--username", required=True, help="Name to join under.")
    parser.add_argument("--filename", required=True, help="Name of chat history jsonl file.")
    parser.add_argument("--ui-host", default="127.0.0.3", help="NiceGUI host.")
    parser.add_argument("--ui-port", type=int, default=8080, help="NiceGUI port.")
    
    return parser.parse_args()


def main() -> None:
    """Connect, then read from standard input until the user quits."""
        
    args = parse_args()
    client = ChatClient(args.host, args.port, args.username, args.filename)
    logging.info("Started client %s", args.username)
    
    app.on_startup(client.connect)
    app.on_shutdown(client.close)
    
    logging.debug("before ui.run")
    ui.run(
        host=args.ui_host,
        port=args.ui_port,
        reload=False,
    )


if __name__ == "__main__":
    main() # NiceGUI does not work with asyncio.run(main()) because it has its own asyncio.run
