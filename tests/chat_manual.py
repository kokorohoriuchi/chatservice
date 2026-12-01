"""Manual harness for the CLI chat client.

Starts a fake Raft node, a real chat server, and two real CLI clients as
subprocesses, then drives a message through the whole path. Run it directly:

    uv run python -m tests.chat_manual
"""


import asyncio
import json
import logging
import subprocess
import sys
from pathlib import Path

from config import load_config
from metrics import MetricsCollector
from raft.networking.chat_api import ChatRaftMessageType
from tests.test_chat import (
    ARCEUS_MSG,
    BULBASAUR_MSG,
    CLIENT1_USERNAME,
    CLIENT2_USERNAME,
    FILENAME_HISTORY_CLIENT1,
    FILENAME_HISTORY_CLIENT2,
    FakeRaftNode,
    history_entry,
)

FILENAME_CONFIG = "config.example.json"
SERVER_ID = "chat1"

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.DEBUG)
logger.setLevel(logging.DEBUG)

metrics_collector = MetricsCollector("blablablalb")
DUMMY_TS1 = metrics_collector.create_e2e_timestamp()
DUMMY_TS2 = metrics_collector.create_e2e_timestamp()

async def test_cli_send_message() -> None:
    
    # Clear history files
    Path("client", FILENAME_HISTORY_CLIENT1).unlink(missing_ok=True)
    Path("client", FILENAME_HISTORY_CLIENT2).unlink(missing_ok=True)
    
    # Load configs from config file
    configs = load_config(FILENAME_CONFIG)
    server_config = configs.chat_server(SERVER_ID)
    raft_config = configs.raft_node_for_chat_server(SERVER_ID)

    # Initialise fake raft node on the port the chat server expects
    raft_node = FakeRaftNode(raft_config.host)
    await raft_node.start(raft_config.chat_api_port)

    client1 = None
    client2 = None
    server = None

    try:
        # Start server
        server = subprocess.Popen(
            [
                sys.executable, "-m", "chat_server", 
                "--config", FILENAME_CONFIG,
                "--server-id", SERVER_ID
            ]
        )
        
        await raft_node.raft_client_connected.wait()
        logger.debug("Fake raft node connected to server: %s", 
            raft_node.raft_client_connected.is_set())
                               
        # Start first CLI client, feeding it stdin
        client1 = subprocess.Popen(
            [
                sys.executable, "-m", "client", 
                "--host", str(server_config.host), 
                "--port", str(server_config.port),
                "--username", CLIENT1_USERNAME, 
                "--filename", FILENAME_HISTORY_CLIENT1,
            ],
            stdin=subprocess.PIPE,
            text=True,
        )
        
        # Fake raft node waits until the server asks for history 
        while len(raft_node.received_messages) < 1:
            await asyncio.sleep(0.01)
        assert raft_node.received_messages[0]["type"] == ChatRaftMessageType.HISTORY_REQUEST.value
        
        # Fake raft node sends server the history to client 1
        await raft_node.send_history_reply(
            {
                "entries": [
                    history_entry(1, sender=ARCEUS_MSG.sender, text=ARCEUS_MSG.text,
                                    sender_timestamp=DUMMY_TS1),
                    history_entry(2, sender=BULBASAUR_MSG.sender, text=BULBASAUR_MSG.text, 
                                    sender_timestamp=DUMMY_TS2),
                ]
            }
        )
        
        
        # Start second CLI client, feeding it stdin
        client2 = subprocess.Popen(
            [
                sys.executable, "-m", "client", 
                "--host", str(server_config.host), 
                "--port", str(server_config.port),
                "--username", CLIENT2_USERNAME, 
                "--filename", FILENAME_HISTORY_CLIENT2,
            ],
            stdin=subprocess.PIPE,
            text=True,
        )
    
        # Fake raft node waits until the server asks for history 
        while len(raft_node.received_messages) < 2:
                    await asyncio.sleep(0.01)
        assert raft_node.received_messages[1]["type"] == ChatRaftMessageType.HISTORY_REQUEST.value
        
        # Fake raft node sends server the history to client 2
        await raft_node.send_history_reply(
            {
                "entries": [
                    history_entry(1, sender=ARCEUS_MSG.sender, text=ARCEUS_MSG.text,
                                    sender_timestamp=DUMMY_TS1),
                    history_entry(2, sender=BULBASAUR_MSG.sender, text=BULBASAUR_MSG.text, 
                                    sender_timestamp=DUMMY_TS2),
                ]
            }
        )
        
        # Give both clients a moment to enter their input loop
        await asyncio.sleep(0.5)

        # Type a message into client 1's stdin
        assert client1.stdin is not None
        client1.stdin.write("Hello from the CLI client\n")
        client1.stdin.flush()

        # Fake raft node processes the one proposal the CLI client submitted
        next_log_index = 3
        processed_count = len(raft_node.received_messages)
        while True:
            while len(raft_node.received_messages) == processed_count:
                await asyncio.sleep(0.01)

            proposal = raft_node.received_messages[processed_count]
            processed_count += 1

            if proposal["type"] != ChatRaftMessageType.PROPOSE_REQUEST.value:
                continue

            # Accept the proposal
            await raft_node.send_proposal_result(accepted=True, error=None)

            # Commit the proposal
            command_payload = proposal["payload"]["command"]["payload"]
            await raft_node.send_committed_entry(
                {
                    "index": next_log_index,
                    "term": 1,
                    "command": {
                        "type": "POST_MESSAGE",
                        "payload": {
                            "sender": command_payload["sender"],
                            "text": command_payload["text"],
                            "sender_timestamp": command_payload["sender_timestamp"],
                        },
                    },
                }
            )

            next_log_index += 1
            break

        # Give both clients time to append the broadcast to their history
        await asyncio.sleep(0.5)

        # Verify both clients recorded the message typed into client 1's stdin
        for filename in (FILENAME_HISTORY_CLIENT1, FILENAME_HISTORY_CLIENT2):
            with (Path("client") / filename).open(encoding="utf-8") as file:
                history = [json.loads(line) for line in file]

            assert len(history) == 3, f"{filename}: expected 3 messages, got {len(history)}"
            assert history[-1]["text"] == "Hello from the CLI client", history[-1]
            assert history[-1]["log_index"] == 3, history[-1]

        logger.info("Manual CLI harness verified: message committed and broadcast to both clients")

    finally:
        for process in (client1, client2, server):
            if process is not None:
                process.terminate()

        await raft_node.stop()


if __name__ == "__main__":
    asyncio.run(test_cli_send_message())