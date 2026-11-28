"""Tests for chat_server/ and client/. Allows interaction with the UI"""


import asyncio
import logging
import subprocess
import sys
from pathlib import Path

import tests.test_chat as tc
from raft.networking.chat_api import ChatRaftMessageType

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.DEBUG)
logger.setLevel(logging.DEBUG)


async def test_ui_send_message() -> None:
    
    # Clear history files
    Path("client", tc.FILENAME_HISTORY_CLIENT1).unlink(missing_ok=True)
    Path("client", tc.FILENAME_HISTORY_CLIENT2).unlink(missing_ok=True)
    
    # Initialise fake raft node and implemented server
    raft_node, server, server_port = await tc._init_ui_client_test_env()
   
    try:
        
        await raft_node.raft_client_connected.wait()
        logger.debug("Fake raft node connected to server: %s", 
            raft_node.raft_client_connected.is_set())
                               
        # Start first client UI
        client1 = subprocess.Popen(
            [
                sys.executable, "-m", "client", "--host", tc.SERVER_IP, "--port", str(server_port),
                "--username", tc.CLIENT1_USERNAME, 
                "--filename", tc.FILENAME_HISTORY_CLIENT1,
                "--ui-host", tc.CLIENT1_IP, "--ui-port", "8081"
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
                    tc._history_entry(1, tc.ARCEUS_MSG["sender"], tc.ARCEUS_MSG["text"]),
                    tc._history_entry(2, tc.BULBASAUR_MSG["sender"], tc.BULBASAUR_MSG["text"]),
                ]
            }
        )
        
        
        # Start second client UI
        client2 = subprocess.Popen(
            [
                sys.executable, "-m", "client", "--host", tc.SERVER_IP, "--port", str(server_port),
                "--username", tc.CLIENT2_USERNAME, 
                "--filename", tc.FILENAME_HISTORY_CLIENT2,
                "--ui-host", tc.CLIENT2_IP, "--ui-port", "8082"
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
                    tc._history_entry(1, tc.ARCEUS_MSG["sender"], tc.ARCEUS_MSG["text"]),
                    tc._history_entry(2, tc.BULBASAUR_MSG["sender"], tc.BULBASAUR_MSG["text"]),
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