"""Chat message types and the client protocol.

This module owns the schema of Command.payload, which is why Raft can treat a
Command as opaque. It also defines the wire protocol between a chat client and a
chat server.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any

from websockets.asyncio.connection import Connection
from websockets.exceptions import ConnectionClosed

from raft.types import Command


class CommandType(Enum):
    """The kinds of command the chat state machine understands."""

    POST_MESSAGE = "POST_MESSAGE"


@dataclass(frozen=True)
class ChatMessage:
    """One chat message, as delivered to a chat client."""

    sender: str
    text: str
    client_msg_id: str  # Unique per send, set by the sending client
    log_index: int | None = None # None used by client because raft leader issues the log_index


class ClientToServerMessageType(Enum):
    """The kinds of message a chat client sends to a chat server."""

    CS_JOIN = "JOIN"                   # When client starts a connection with server 
    CS_SEND_MESSAGE = "SEND_MESSAGE"   # When user submits a chat message


class ServerToClientMessageType(Enum):
    """The kinds of message a chat server sends to a chat client."""

    SC_NEW_MESSAGE_PUSH = "NEW_MESSAGE"       # Push new chat message to client
    SC_JOIN_REPLY = "JOIN_REPLY"              # Reply newly joined client with chat history 
    SC_SEND_MESSAGE_REPLY = "SEND_MESSAGE_REPLY"
    SC_ERROR = "ERROR"
    
    
def to_dict(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: to_dict(item) for key, item in value.items()}
    if isinstance(value, list):
        return [to_dict(item) for item in value]
    if isinstance(value, Enum):
        return value.value
    if hasattr(value, "__dataclass_fields__"):
        return {key: to_dict(item) for key, item in asdict(value).items()}
    return value


@dataclass(frozen=True)
class ClientMessage:
    """An envelope for anything a chat client sends."""

    type: ClientToServerMessageType
    sender: str
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ServerMessage:
    """An envelope for anything a chat server sends."""

    type: ServerToClientMessageType
    payload: dict[str, Any] = field(default_factory=dict)


def chat_message_to_dict(message: ChatMessage) -> dict[str, Any]:
    """Convert a ChatMessage into a JSON-serializable dictionary."""
    return {
        "sender": message.sender,
        "text": message.text,
        "log_index": message.log_index,
        "client_msg_id": message.client_msg_id
    }


def chat_message_from_dict(data: dict[str, Any]) -> ChatMessage:
    """Rebuild a ChatMessage from a dictionary produced by chat_message_to_dict."""
    return ChatMessage(
        sender=data["sender"],
        text=data["text"],
        log_index=data["log_index"],
        client_msg_id=data["client_msg_id"]
    )


def to_command(client_message: ClientMessage) -> Command:
    """Convert a client SEND_MESSAGE into the Command that Raft will replicate.

    Set Command.type from CommandType.POST_MESSAGE.value and put sender, text,
    in the payload. Called by ChatServer.handle_client_message.
    """
    return Command(
        type=CommandType.POST_MESSAGE.value,
        payload={
            "sender": client_message.sender,
            "text": client_message.payload["text"],
            "client_msg_id": client_message.payload["client_msg_id"]
        }
    )


def from_command(command: Command, log_index: int) -> ChatMessage:
    """Rebuild a ChatMessage from a committed Command and its log index.

    Read the payload written by to_command. Called by ChatServer.request_history.
    """
    payload = command.payload
    return ChatMessage(
        sender=payload["sender"],
        text=payload["text"],
        client_msg_id=payload["client_msg_id"],
        log_index=log_index,
    )


def encode_client_message(message: ClientMessage) -> dict[str, Any]:
    """Convert a ClientMessage into a JSON-serializable dictionary."""
    return {
        "type": message.type.value,
        "sender": message.sender,
        "payload": message.payload
    }


def decode_client_message(data: dict[str, Any]) -> ClientMessage:
    """Rebuild a ClientMessage from a dictionary produced by encode_client_message."""
    return ClientMessage(
        type=ClientToServerMessageType(data["type"]),
        sender=data["sender"],
        payload=data["payload"]
    )


def encode_server_message(message: ServerMessage) -> dict[str, Any]:
    """Convert a ServerMessage into a JSON-serializable dictionary."""
    return {
        "type": message.type.value,
        "payload": message.payload
    }


def decode_server_message(data: dict[str, Any]) -> ServerMessage:
    """Rebuild a ServerMessage from a dictionary produced by encode_server_message."""
    return ServerMessage(
        type=ServerToClientMessageType(data["type"]),
        payload=data["payload"]
    )


async def send_message(connection: Connection, payload: dict[str, Any]) -> None:
    """Send one JSON message over a WebSocket connection."""
    await connection.send(json.dumps(to_dict(payload)))


async def receive_message(connection: Connection) -> dict[str, Any] | None:
    """Receive one JSON message, or None when the connection is closed."""
    try:
        raw = await connection.recv()
    except ConnectionClosed:
        return None
    decoded: dict[str, Any] = json.loads(raw)
    return decoded