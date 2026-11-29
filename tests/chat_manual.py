"""Tests for chat_server/ and client/. Allows interaction with the UI"""


import asyncio
import logging
import subprocess
import sys
from pathlib import Path

from chat_server.raft_client import RaftClient
from chat_server.server import ChatServer
from metrics import MetricsCollector
from raft.networking.chat_api import ChatRaftMessageType
from tests.test_chat import (
    ARCEUS_MSG,
    BULBASAUR_MSG,
    CLIENT1_IP,
    CLIENT1_USERNAME,
    CLIENT2_IP,
    CLIENT2_USERNAME,
    FILENAME_HISTORY_CLIENT1,
    FILENAME_HISTORY_CLIENT2,
    RAFT_IP,
    SERVER_IP,
    FakeRaftNode,
    history_entry,
)

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.DEBUG)
logger.setLevel(logging.DEBUG)

metrics_collector = MetricsCollector("blablablalb")
DUMMY_TS1 = metrics_collector.create_e2e_timestamp()
DUMMY_TS2 = metrics_collector.create_e2e_timestamp()

async def _init_ui_client_test_env() -> tuple[FakeRaftNode, ChatServer, int]:
    """
        Start a fake Raft node, Raft client, chat server, and chat client, and connect them all
        for UI integration tests.
    
    """
    raft_node = FakeRaftNode(RAFT_IP)
    raft_port = await raft_node.start()

    raft_client = RaftClient(RAFT_IP, raft_port)

    server = ChatServer(SERVER_IP, 0, raft_client)
    await server.start_chat_server()

    assert server.server is not None

    server_port = server.server.sockets[0].getsockname()[1]

    return raft_node, server, server_port 


async def test_ui_send_message() -> None:
    
    # Clear history files
    Path("client", FILENAME_HISTORY_CLIENT1).unlink(missing_ok=True)
    Path("client", FILENAME_HISTORY_CLIENT2).unlink(missing_ok=True)
    
    # Initialise fake raft node and implemented server
    raft_node, server, server_port = await _init_ui_client_test_env()
   
    try:
        
        await raft_node.raft_client_connected.wait()
        logger.debug("Fake raft node connected to server: %s", 
            raft_node.raft_client_connected.is_set())
                               
        # Start first client UI
        client1 = subprocess.Popen(
            [
                sys.executable, "-m", "client", "--host", SERVER_IP, "--port", str(server_port),
                "--username", CLIENT1_USERNAME, 
                "--filename", FILENAME_HISTORY_CLIENT1,
                "--ui-host", CLIENT1_IP, "--ui-port", "8081"
            ],
            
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
        
        
        # Start second client UI
        client2 = subprocess.Popen(
            [
                sys.executable, "-m", "client", "--host", SERVER_IP, "--port", str(server_port),
                "--username", CLIENT2_USERNAME, 
                "--filename", FILENAME_HISTORY_CLIENT2,
                "--ui-host", CLIENT2_IP, "--ui-port", "8082"
            ],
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
        
        # Fake raft node continuously processes messages from clients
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
            await raft_node.send_committed_entry(
                {
                    "index": next_log_index,
                    "term": 1,
                    "command": {
                        "type": "POST_MESSAGE",
                        "payload": {
                            "sender": proposal["payload"]["payload"]["sender"],
                            "text": proposal["payload"]["payload"]["text"],
                            "sender_timestamp": proposal["payload"]["payload"]["sender_timestamp"]
                        },
                    },
                }
            )

            next_log_index += 1
            
        
    finally:
        client1.terminate()
        client2.terminate()

        await server.stop()
        await raft_node.stop()


if __name__ == "__main__":
    asyncio.run(test_ui_send_message())