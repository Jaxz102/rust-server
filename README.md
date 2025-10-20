# High Performant Rust Server
I created a web server using Rust which features 16 per spawned worker threads, zero thread creation overhead per request along with automatic load balancing from scratch.

## Core Components

1. Thread pool System
2. HTTP/1.1 Protocol
3. Router Handler System
4. Connection Management

The overall request flow is starts with a simple TCP connection where a TCP Listener accepts the incoming connection. A worker thread within that thread pool picks up the connection then parses the request. If the request is a valid HTTP request, it matches route to the correct method and path. An execute handler would generate a response by writing a the TCP stream before returning back to the client.

## How to Compile and Run

### Prerequisites
- Rust must be installed on your system. If you don't have Rust installed, you can install it from [rustup.rs](https://rustup.rs/)

### Compilation
To compile the server:
```bash
rustc main.rs
```

### Running the Server
After compilation, run the executable:
```bash
./main
```

The server will start and be ready to accept HTTP requests. By default, it typically runs on `localhost:8080` (check the main.rs file for the specific port configuration).

