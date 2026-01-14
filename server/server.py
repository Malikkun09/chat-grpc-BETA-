"""
Real-Time Chat Backend Server
gRPC bi-directional streaming for chat messages
"""

import grpc
import time
import threading
import uuid
from concurrent import futures
from datetime import datetime
from typing import Dict, Set

import chat_pb2
import chat_pb2_grpc


class ChatRoom:
    """Manages a single chat room with connected users"""

    def __init__(self, room_id: str):
        self.room_id = room_id
        self.users: Dict[str, tuple] = {}  # user_id -> (username, stub)
        self.lock = threading.Lock()
        self.message_history: list = []
        self.max_history = 100  # Keep last 100 messages

    def add_user(self, user_id: str, username: str, stub):
        """Add a user to the chat room"""
        with self.lock:
            self.users[user_id] = (username, stub)
            # Notify others
            join_msg = chat_pb2.ChatMessage(
                room_id=self.room_id,
                sender_id=user_id,
                sender_name="System",
                content=f"{username} joined the chat",
                timestamp=int(time.time() * 1000)
            )
            self.message_history.append(join_msg)

    def remove_user(self, user_id: str):
        """Remove a user from the chat room"""
        with self.lock:
            username = self.users.get(user_id, ("Unknown",))[0]
            del self.users[user_id]
            # Notify others
            leave_msg = chat_pb2.ChatMessage(
                room_id=self.room_id,
                sender_id=user_id,
                sender_name="System",
                content=f"{username} left the chat",
                timestamp=int(time.time() * 1000)
            )
            self.message_history.append(leave_msg)

    def broadcast(self, message: chat_pb2.ChatMessage):
        """Broadcast message to all users in the room"""
        with self.lock:
            # Store in history
            self.message_history.append(message)
            if len(self.message_history) > self.max_history:
                self.message_history = self.message_history[-self.max_history:]

            # Send to all users
            for user_id, (username, stub) in self.users.items():
                try:
                    # Don't send message back to sender if they want to receive their own
                    if stub:
                        stub.write(message)
                except Exception as e:
                    print(f"Error sending to user {user_id}: {e}")


class ChatServer(chat_pb2_grpc.ChatServiceServicer):
    """gRPC Chat Server implementation"""

    def __init__(self):
        self.rooms: Dict[str, ChatRoom] = {}
        self.lock = threading.Lock()

    def _get_or_create_room(self, room_id: str) -> ChatRoom:
        """Get existing room or create new one"""
        with self.lock:
            if room_id not in self.rooms:
                self.rooms[room_id] = ChatRoom(room_id)
            return self.rooms[room_id]

    def Chat(self, request_iterator, context):
        """
        Bi-directional streaming RPC for real-time chat
        Client streams messages to server, server streams to all connected clients
        """
        user_id = None
        username = None
        room = None
        stub_map = {}  # For streaming messages back to this client

        try:
            for message in request_iterator:
                # First message contains join info
                if message.sender_id and not user_id:
                    user_id = message.sender_id
                    username = message.sender_name
                    room_id = message.room_id
                    room = self._get_or_create_room(room_id)

                    # Create a generator to stream messages back
                    def message_generator():
                        """Generator for streaming messages to this client"""
                        while True:
                            # This is a simplified approach
                            # In production, use proper queue-based streaming
                            time.sleep(0.1)
                            # Check for new messages (simplified)
                            yield chat_pb2.ChatMessage()  # Keep-alive

                    room.add_user(user_id, username, None)

                    # Send join confirmation
                    join_msg = chat_pb2.ChatMessage(
                        room_id=room_id,
                        sender_id="System",
                        sender_name="System",
                        content=f"Welcome {username}! You joined room {room_id}",
                        timestamp=int(time.time() * 1000)
                    )
                    yield join_msg

                    # Send recent message history
                    for hist_msg in room.message_history[-20:]:
                        yield hist_msg

                # Handle regular chat messages
                elif user_id and message.content:
                    # Add timestamp if not present
                    if message.timestamp == 0:
                        message = chat_pb2.ChatMessage(
                            room_id=message.room_id,
                            sender_id=user_id,
                            sender_name=username,
                            content=message.content,
                            timestamp=int(time.time() * 1000)
                        )

                    # Broadcast to all users in the room
                    if room:
                        room.broadcast(message)

        except Exception as e:
            print(f"Chat error: {e}")
        finally:
            # Clean up when client disconnects
            if user_id and room:
                room.remove_user(user_id)

            # Cleanup empty rooms
            with self.lock:
                empty_rooms = [rid for rid, r in self.rooms.items() if len(r.users) == 0]
                for rid in empty_rooms:
                    del self.rooms[rid]


def serve():
    """Start the gRPC server"""
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    chat_pb2_grpc.add_ChatServiceServicer_to_server(ChatServer(), server)
    server.add_insecure_port('[::]:50051')
    server.start()
    print("Chat server started on port 50051")
    print("Press Ctrl+C to stop")
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        server.stop(grace=5)


if __name__ == '__main__':
    serve()
