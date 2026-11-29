"""Interactive chat client.

Connects to a chat server, sends messages, and prints whatever the server
broadcasts. The client keeps its own view of the conversation, since the server
holds no history.
"""

from __future__ import annotations

import asyncio
import logging

from nicegui import ui

import chat_server.message as csmessage
from chat_server.message import (
    ChatMessage,
    ClientMessage,
    ClientMessageType,
    ServerMessage,
    ServerMessageType,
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
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.listen_task: asyncio.Task[None] | None = None
        self.pending_send_message_reply: asyncio.Future[ServerMessage] | None = None
        self.pending_join_reply: asyncio.Future[ServerMessage] | None = None
        
        self.avatar_url = f'https://robohash.org/{self.username}?set=set4'
        ui.page("/")(self.run)
        
    async def connect(self) -> None:
        """Open the connection and send a JOIN for this client's username.

        Called by client/__main__.py.
        """
        logger.debug("Connecting to server %s:%s", self.host, self.port)
        meas_id = self.metrics.start_measure(MetricType.JOIN_LATENCY)
        
        # Starting connection to server
        try:
            self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        except Exception as exc:
            logger.warning("Failed to connect to server at %s:%d: %r", self.host, self.port, exc)
            raise
        
        # Starting listener
        self.listen_task = asyncio.create_task(self.listen())
            
        # Sending server JOIN message and expecting a reply containing chat history
        join_message = ClientMessage(
            type=ClientMessageType.JOIN,
            sender=self.username,
            payload={}
        )
        
        self.pending_join_reply = asyncio.get_running_loop().create_future()
        
        logger.debug("Sending JOIN to server %s:%s", self.host, self.port)
        
        try:
            await csmessage.write_message(
                self.writer, 
                csmessage.encode_client_message(join_message)
            )
        except Exception as exc:
            logger.warning(
                "error sending %s to a server %r: %s", 
                ClientMessageType.SEND_MESSAGE.value, self.host, exc
            )
            raise exc
            
        try:
            history = await asyncio.wait_for(
                self.pending_join_reply,
                timeout=self.request_timeout,
            )
        except TimeoutError:
            logger.warning("Timed out while waiting for server's JOIN_REPLY")
            self.pending_join_reply = None
            return
        
        logger.debug("Received JOIN_REPLY from server %s:%s", self.host, self.port)
        logger.info("Connected to server at %s:%d", self.host, self.port)
        
        # Merge recent and local chat histories
        self._build_history(history)
        self.metrics.stop_and_record(meas_id)
        logger.info("Built chat history")
        
                
    async def send_message(self, text: str) -> None:
        """Send a SEND_MESSAGE to the chat server.

        """

        if self.writer is None:
            raise RuntimeError("Client is not connected to server")
    
        logger.debug("Sending SEND_MESSAGE to server %s:%s", self.host, self.port)
        meas_id = self.metrics.start_measure(MetricType.SUBMIT_RTT)
        
        chat_message = ChatMessage(
            sender=self.username,
            text=text,
            sender_timestamp=self.metrics.create_e2e_timestamp(),
            log_index=None, # None used by client because raft leader issues the log_index
        )
        
        client_message = ClientMessage(
            type=ClientMessageType.SEND_MESSAGE,
            sender=self.username,
            payload=csmessage.chat_message_to_dict(chat_message)
        )
        
        self.pending_send_message_reply = asyncio.get_running_loop().create_future()
        
        try:
            await csmessage.write_message(
                self.writer, 
                csmessage.encode_client_message(client_message)
            )
            
        except Exception as exc:
            self.metrics.stop_and_record(meas_id, remarks="Sending to server failed")
            logger.warning(
                "error sending %s to a server %r: %s", 
                ClientMessageType.SEND_MESSAGE.value, self.host, exc
            )
            raise exc
            
        try:
            reply = await asyncio.wait_for(
                self.pending_send_message_reply,
                timeout=self.request_timeout,
            )
            
        except TimeoutError:
            self.metrics.stop_and_record(meas_id, remarks="Timed out")
            logger.warning("Timed out waiting for server's SEND_MESSAGE_REPLY")
            ui.notify("Message timed out", color="warning")
            self.pending_send_message_reply = None
            return
        
        self.metrics.stop_and_record(meas_id, remarks=text)
        
        is_accepted = reply.payload["accepted"]
        if not is_accepted:
            ui.notify("Message rejected", color="negative")
            

    async def listen(self) -> None:
        """Read server messages and print them until the connection closes.

        Use serialization.read_message, then
        message.decode_server_message and _print_server_message.
        """
        
        if self.reader is None:
            raise RuntimeError("Client is not connected to server")
        
        logger.info("Listening to server %s:%s", self.host, self.port)
        
        try:
            while True:
                message = await csmessage.read_message(self.reader)
                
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
                        
                if decoded_message.type is ServerMessageType.NEW_MESSAGE:
                    chat_message = csmessage.chat_message_from_dict(decoded_message.payload)
                    self.metrics.record_e2e_latency(
                        chat_message.sender_timestamp, csmessage.chat_message_to_dict(chat_message))
                    self.history_writer.append(chat_message)
                    self.history_scroll_view.refresh() # Possible source of strange behaviour       
                    
                if decoded_message.type is ServerMessageType.SEND_MESSAGE_REPLY:
                    if (
                        self.pending_send_message_reply is not None
                        and not self.pending_send_message_reply.done()
                    ):
                        self.pending_send_message_reply.set_result(decoded_message)
                    
                if decoded_message.type is ServerMessageType.JOIN_REPLY:
                    if (
                        self.pending_join_reply is not None
                        and not self.pending_join_reply.done()
                    ):
                        self.pending_join_reply.set_result(decoded_message)
                
                if decoded_message.type is ServerMessageType.ERROR:
                    logger.warning("Client received ERROR from server")
                            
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

        if self.writer is not None:
            self.writer.close()
            await self.writer.wait_closed()
            logger.info("Connection to server %s:%d closed", self.host, self.port)
            self.writer = None
            self.reader = None
            
    def _build_history(self, message: ServerMessage) -> None:
        """Build the local chat history from a JOIN_REPLY.

        Convert the server's history snapshot into ChatMessages and
        merge it into the client's local history. If the local history
        cannot be merged, replace it with the server snapshot.
        """
        history = [
            csmessage.chat_message_from_dict(chat_message_dict) 
                   for chat_message_dict in message.payload["history"]
        ]
        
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
               
        
    def _print_server_message(self, message: ServerMessage) -> None:
        """Render one server message to standard output.
        
        """
        print(csmessage.encode_server_message(message))


    @ui.refreshable
    def history_scroll_view(self) -> None:
        local_history = self.history_writer.all_messages()
                
        if local_history:
            for chat_message in local_history:
                avatar_url = f"https://robohash.org/{chat_message.sender}?set=set4"
                ui.chat_message(
                    text=chat_message.text,
                    name=chat_message.sender,
                    stamp=None, 
                    avatar=avatar_url, 
                    sent=(self.username == chat_message.sender))
        else:
            ui.label('No messages yet').classes('mx-auto my-36')
        ui.run_javascript('window.scrollTo(0, document.body.scrollHeight)')
    
    async def run(self) -> None:
        async def send() -> None:
            text_stripped = user_input.value.strip()
            if not text_stripped: # User sends "" or blank spaces
                return
            ui.notify("Message submitted", color="positive")
            await self.send_message(text_stripped)
            user_input.value = ""
        
        ui.add_css(r'a:link, a:visited {color: inherit !important;'
                   r'text-decoration: none; font-weight: 500}')
        with ui.footer().classes('bg-white'), ui.column().classes('w-full max-w-3xl mx-auto my-6'):
            with ui.row().classes('w-full no-wrap items-center'):
                with ui.avatar():
                    ui.image(self.avatar_url)
                user_input = ui.input(placeholder='message')
                user_input.on('keydown.enter', send) \
                    .props('rounded outlined input-class=mx-3').classes('flex-grow')
            ui.markdown('simple chat app built with [NiceGUI](https://nicegui.io)') \
                .classes('text-xs self-end mr-8 m-[-1em] text-primary')
    
        await ui.context.client.connected() 
        with ui.column().classes('w-full max-w-2xl mx-auto items-stretch'):
            self.history_scroll_view() # type: ignore[call-arg]