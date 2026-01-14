"""
Real-Time Chat Client
gRPC bi-directional streaming for chat messages
"""

import grpc
import threading
import time
import sys
from typing import Optional

import chat_pb2
import chat_pb2_grpc


class ChatClient:
    """Interactive chat client with gRPC streaming"""

    def __init__(self, server_address: str = 'localhost:50051'):
        self.channel = grpc.insecure_channel(server_address)
        self.stub = chat_pb2_grpc.ChatServiceStub(self.channel)
        self.user_id = ""
        self.username = ""
        self.room_id = ""
        self.running = False
        self.receive_thread: Optional[threading.Thread] = None

    def login(self, user_id: str, username: str, room_id: str):
        """Join a chat room"""
        self.user_id = user_id
        self.username = username
        self.room_id = room_id

    def send_message(self, content: str):
        """Send a message to the chat room"""
        message = chat_pb2.ChatMessage(
            room_id=self.room_id,
            sender_id=self.user_id,
            sender_name=self.username,
            content=content,
            timestamp=int(time.time() * 1000)
        )
        return message

    def receive_messages(self, call):
        """Receive and display messages from the server"""
        try:
            for message in call:
                if message.content:  # Skip empty keep-alive messages
                    timestamp = datetime.fromtimestamp(message.timestamp / 1000).strftime('%H:%M:%S')
                    print(f"[{timestamp}] {message.sender_name}: {message.content}")
                    sys.stdout.flush()
        except Exception as e:
            print(f"Receive error: {e}")

    def chat_loop(self):
        """Main chat loop - send messages and receive responses"""
        self.running = True

        # First, send a join message to establish connection
        join_message = self.send_message("")

        # Start bi-directional streaming
        def message_generator():
            """Generator for sending messages"""
            yield join_message  # First message with user info
            while self.running:
                # Read from stdin
                try:
                    line = input()
                    if line.strip():
                        yield self.send_message(line)
                except EOFError:
                    break

        try:
            # Start receiving in a separate thread
            responses = self.stub.Chat(message_generator())

            def receiver():
                try:
                    for message in responses:
                        if message.content:
                            timestamp = datetime.fromtimestamp(message.timestamp / 1000).strftime('%H:%M:%S')
                            print(f"[{timestamp}] {message.sender_name}: {message.content}")
                            sys.stdout.flush()
                except Exception as e:
                    print(f"Connection closed: {e}")

            self.receive_thread = threading.Thread(target=receiver, daemon=True)
            self.receive_thread.start()

            # Wait for completion
            self.receive_thread.join()

        except grpc.RpcError as e:
            print(f"gRPC error: {e.code()}: {e.details()}")

    def disconnect(self):
        """Disconnect from the server"""
        self.running = False
        self.channel.close()


def main():
    """Main entry point for chat client"""
    print("=== Real-Time Chat Client ===")
    print("Commands: /join <room_id> <user_id> <username> to join a room")
    print("Type messages to send, Ctrl+C to quit")
    print()

    client = ChatClient()

    while True:
        try:
            cmd = input("> ").strip()
            if cmd.startswith('/join'):
                parts = cmd.split()
                if len(parts) >= 4:
                    room_id = parts[1]
                    user_id = parts[2]
                    username = ' '.join(parts[3:])
                    client.login(user_id, username, room_id)
                    print(f"Joining room {room_id} as {username}...")
                    client.chat_loop()
                else:
                    print("Usage: /join <room_id> <user_id> <username>")
            elif cmd == '/quit':
                break
            else:
                print("Type /join to connect to a chat room")
        except KeyboardInterrupt:
            print("\nGoodbye!")
            break

    client.disconnect()


if __name__ == '__main__':
    main()
