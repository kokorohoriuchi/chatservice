"""Interactive chat client.

Connects to a chat server over a WebSocket, sends messages, and prints whatever
the server broadcasts. The client keeps its own view of the conversation, since
the server holds no history.
"""

from __future__ import annotations

import asyncio
import logging
from itertools import count
from time import perf_counter

from websockets.asyncio.client import ClientConnection, connect

import chat_server.message as csmessage
from chat_server.message import (
    ChatMessage,
    ClientMessage,
    ClientToServerMessageType,
    ServerMessage,
    ServerToClientMessageType,
)
from client.history import HistoryWriter
from metrics import MetricsCollector, MetricType

logger = logging.getLogger(__name__)

class ChatClient:
    """A minimal terminal chat client.

    Constructed by client/__main__.py.
    """

    def __init__(self, 
                 host: str, 
                 port: int, 
                 username: str,
                 history_filename: str, 
                 request_timeout: float = 0.5
        ) -> None:
        """Store the server address and the name this client sends under."""
        self.host = host
        self.port = port
        self.username = username
        self.history_writer = HistoryWriter(history_filename)
        self.metrics = MetricsCollector(f"metrics_client_{self.username}.jsonl")
        self.request_timeout = request_timeout
        self.connection: ClientConnection | None = None
        self.listen_task: asyncio.Task[None] | None = None
        self.pending_send_message_reply: asyncio.Future[ServerMessage] | None = None
        self.pending_join_reply: asyncio.Future[ServerMessage] | None = None
        self._msg_counter = count(1)
        self._pending_e2e: dict[str, float] = {}

    async def connect(self) -> None:
        """Open the connection and send a CS_JOIN for this client's username.

        Called by client/__main__.py.
        """
        logger.debug("Connecting to server %s:%s", self.host, self.port)
        meas_id = self.metrics.start_measure(MetricType.JOIN_LATENCY)
        
        # Starting connection to server
        try:
            self.connection = await connect(f"ws://{self.host}:{self.port}")
        except Exception as exc:
            logger.warning("Failed to connect to server at %s:%d: %r", self.host, self.port, exc)
            raise
        
        # Starting listener
        self.listen_task = asyncio.create_task(self.listen())
            
        # Sending server JOIN message and expecting a reply containing chat history
        join_message = ClientMessage(
            type=ClientToServerMessageType.CS_JOIN,
            sender=self.username,
            payload={}
        )
        
        self.pending_join_reply = asyncio.get_running_loop().create_future()
        
        logger.debug("Sending JOIN to server %s:%s", self.host, self.port)
        
        try:
            await csmessage.send_message(
                self.connection,
                csmessage.encode_client_message(join_message)
            )
        except Exception as exc:
            logger.warning(
                "error sending %s to a server %r: %s",
                ClientToServerMessageType.CS_JOIN.value, self.host, exc
            )
            raise exc
            
        try:
            history = await asyncio.wait_for(
                self.pending_join_reply,
                timeout=self.request_timeout,
            )
        except TimeoutError:
            logger.warning("Timed out while waiting for server's SC_JOIN_REPLY")
            self.pending_join_reply = None
            return
        
        logger.debug("Received SC_JOIN_REPLY from server %s:%s", self.host, self.port)
        logger.info("Connected to server at %s:%d", self.host, self.port)
        
        # Merge recent and local chat histories, then show what is new.
        for chat_message in self._build_history(history):
            self._print_server_message(chat_message)
        self.metrics.stop_and_record(meas_id)
        logger.info("Built chat history")
        
                
    async def send_message(self, text: str) -> None:
        """Send a CS_SEND_MESSAGE to the chat server.

        """

        if self.connection is None:
            raise RuntimeError("Client is not connected to server")

        logger.debug("Sending CS_SEND_MESSAGE to server %s:%s", self.host, self.port)
        meas_id = self.metrics.start_measure(MetricType.SUBMIT_RTT)
        
        client_msg_id = f"{self.username}-{next(self._msg_counter)}"
        chat_message = ChatMessage(
            sender=self.username,
            text=text,
            client_msg_id=client_msg_id,
            log_index=None, # None used by client because raft leader issues the log_index
        )
        # Remember when this message was sent so the returning broadcast can be
        # timed on this same clock, with no cross-machine clock comparison.
        self._pending_e2e[client_msg_id] = perf_counter()
        
        client_message = ClientMessage(
            type=ClientToServerMessageType.CS_SEND_MESSAGE,
            sender=self.username,
            payload=csmessage.chat_message_to_dict(chat_message)
        )
        
        self.pending_send_message_reply = asyncio.get_running_loop().create_future()
        
        try:
            await csmessage.send_message(
                self.connection,
                csmessage.encode_client_message(client_message)
            )

        except Exception as exc:
            self.metrics.stop_and_record(meas_id, remarks="Sending to server failed")
            logger.warning(
                "error sending %s to a server %r: %s", 
                ClientToServerMessageType.CS_SEND_MESSAGE.value, self.host, exc
            )
            raise exc
            
        try:
            reply = await asyncio.wait_for(
                self.pending_send_message_reply,
                timeout=self.request_timeout,
            )
            
        except TimeoutError:
            self.metrics.stop_and_record(meas_id, remarks="Timed out")
            logger.warning("Timed out waiting for server's SC_SEND_MESSAGE_REPLY")
            print("Message timed out")
            self.pending_send_message_reply = None
            return
        
        self.metrics.stop_and_record(meas_id, remarks=text)
        
        is_accepted = reply.payload["accepted"]
        if not is_accepted:
            print("Message rejected")
            

    async def listen(self) -> None:
        """Read server messages and print them until the connection closes.

        Use csmessage.receive_message, then
        csmessage.decode_server_message and _print_server_message.
        """
        
        if self.connection is None:
            raise RuntimeError("Client is not connected to server")

        logger.info("Listening to server %s:%s", self.host, self.port)

        try:
            while True:
                message = await csmessage.receive_message(self.connection)
                
                if message is None:
                    logger.warning("received no server message %r", message)
                    break 
                
                try:
                    decoded_message = csmessage.decode_server_message(message)
                except ValueError:
                    logger.warning("received unknown server message type %s", message["type"])
                    continue
                except Exception as exc:
                    logger.warning("received malformed server message: %r", exc)
                    continue                
                
                logger.debug("handling %s message from server", decoded_message.type.value)
                        
                if decoded_message.type is ServerToClientMessageType.SC_NEW_MESSAGE_PUSH:
                    chat_message = csmessage.chat_message_from_dict(decoded_message.payload)
                    sent_at = self._pending_e2e.pop(chat_message.client_msg_id, None)
                    if sent_at is not None:
                        self.metrics.record_duration(
                            MetricType.E2E_SELF_LATENCY, (perf_counter() - sent_at) * 1000
                        )
                    self.history_writer.append(chat_message)
                    self._print_server_message(chat_message)
                    
                if decoded_message.type is ServerToClientMessageType.SC_SEND_MESSAGE_REPLY:
                    if (
                        self.pending_send_message_reply is not None
                        and not self.pending_send_message_reply.done()
                    ):
                        self.pending_send_message_reply.set_result(decoded_message)
                    
                if decoded_message.type is ServerToClientMessageType.SC_JOIN_REPLY:
                    if (
                        self.pending_join_reply is not None
                        and not self.pending_join_reply.done()
                    ):
                        self.pending_join_reply.set_result(decoded_message)
                
                if decoded_message.type is ServerToClientMessageType.SC_ERROR:
                    logger.warning("Client received SC_ERROR from server")
                            
        except Exception as exc:
            logger.exception("error handling server connection from %s:%s: %r", 
                self.host, self.port, exc
            )
            return
        finally:
            logger.info("Stopped listening to server %s:%d", self.host, self.port)
            await self.close()
                

    async def close(self) -> None:
        """Cancel the listener and close the connection."""
        
        logger.debug("Cancelling listen_task, closing connection to server %s:%s", 
            self.host, self.port)
        
        if self.listen_task is not None:
            if asyncio.current_task() is not self.listen_task:
                self.listen_task.cancel()
                try:
                    await self.listen_task
                except asyncio.CancelledError:
                    logger.info("Listener task to server %s:%d cancelled", self.host, self.port)
            self.listen_task = None

        if self.connection is not None:
            await self.connection.close()
            logger.info("Connection to server %s:%d closed", self.host, self.port)
            self.connection = None
            
    def _build_history(self, message: ServerMessage) -> list[ChatMessage]:
        """Merge a SC_JOIN_REPLY history snapshot into the local history.

        Convert the server's history snapshot into ChatMessages and merge it
        into the client's local history. If the local history cannot be merged,
        replace it with the server snapshot. Returns the messages that were not
        already stored locally, so the caller can print them.
        """
        history = [
            csmessage.chat_message_from_dict(chat_message_dict) 
                   for chat_message_dict in message.payload["history"]
        ]

        known_indices = {m.log_index for m in self.history_writer.all_messages()}
        
        try:
            self.history_writer.merge_history(history)
            logger.info("Merged %d fetched messages into local history", len(history))

        except Exception as exc:
            logger.warning("failed to merge server history: %s", exc)

            try:
                self.history_writer.replace_history(history)
                logger.info(
                    "Replaced local history with %d messages from server snapshot",
                    len(history),
                )

            except Exception as replace_exc:
                logger.warning(
                    "failed to rebuild local history from server snapshot: %s",
                    replace_exc,
                )
                return []

        return sorted(
            (m for m in history if m.log_index not in known_indices),
            key=lambda m: m.log_index or -1,
        )
               
        
    def _print_server_message(self, message: ChatMessage) -> None:
        """Render one chat message to standard output."""
        print(f"[{message.sender}] {message.text}")