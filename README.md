# Real-Time Chat Backend (gRPC)

A real-time chat backend using gRPC with bi-directional streaming.

## Structure

```
chat-grpc/
├── proto/
│   └── chat.proto          # Protocol Buffers definition
├── server/
│   └── server.py           # gRPC server implementation
├── client/
│   └── client.py           # Interactive chat client
└── README.md
```

## Requirements

```bash
pip install grpcio grpcio-tools
```

## Usage

### 1. Generate Python gRPC code

```bash
cd chat-grpc
python -m grpc_tools.protoc -I./proto --python_out=./server --grpc_python_out=./server ./proto/chat.proto
python -m grpc_tools.protoc -I./proto --python_out=./client --grpc_python_out=./client ./proto/chat.proto
```

### 2. Start the server

```bash
python server/server.py
```

### 3. Run the client

```bash
python client/client.py
```

## Features

- **Bi-directional streaming**: Send and receive messages simultaneously
- **Multiple chat rooms**: Join different rooms with `/join <room> <id> <name>`
- **In-memory storage**: No database required
- **User identification**: Each message includes sender ID and username
- **Timestamps**: All messages include timestamp

## Example Usage

```bash
# Terminal 1 - Start server
$ python server/server.py
Chat server started on port 50051

# Terminal 2 - Client 1
$ python client/client.py
> /join general user1 Alice
[09:00:00] System: Welcome Alice! You joined room general
[09:00:01] System: Bob joined the chat
[09:00:02] Bob: Hello everyone!
> Hello from Alice!
[09:00:03] Alice: Hello from Alice!

# Terminal 3 - Client 2
$ python client/client.py
> /join general user2 Bob
[09:00:01] System: Bob joined the chat
[09:00:02] Bob: Hello everyone!
```
