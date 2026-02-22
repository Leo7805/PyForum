# 💬 PyForum

<p align="center">
  <img src="./assets/pyforum_demo1.png" width="48%"/>
  <img src="./assets/pyforum_demo2.png" width="48%"/>
</p>

A client–server discussion forum application built in **Python** implementing a custom application-layer protocol over **UDP and TCP sockets**.

---

### 📌 Overview

PyForum is a command-line based networked discussion forum that enables multiple authenticated users to interact through threads and messages in a distributed client–server environment.

Unlike traditional web-based forums, this system implements its own application-layer protocol and communicates directly over transport layer sockets.

Most forum operations (authentication, thread management, messaging) are implemented over UDP, while file upload and download operations are handled via TCP connections to ensure reliable data transfer.

To address UDP packet loss, the system implements a Stop-and-Wait reliability mechanism at the application layer, including sequence numbering, acknowledgement (ACK), and request retransmission.

---

### 🎯 Key Features

- User authentication via credential store  
- Thread creation, reading and deletion  
- Posting, editing and deleting messages  
- File upload and download within threads  
- Concurrent multi-client interaction  
- Reliable communication over UDP  
- Custom application-layer protocol design  
- Hybrid UDP/TCP communication model  

---

### 🧠 System Design

- Client actively sends request messages to the server  
- Server processes requests sequentially and returns responses with ACK  
- Application-layer reliability implemented over UDP using:
  - Timeout-based retransmission  
  - Sequence numbers  
  - ACK piggybacking  
- File upload/download operations handled via TCP  
- Dedicated TCP sub-thread created per client connection for file transfer  

---

### 🏗️ Architecture

The system follows a client–server architecture where:

- The client initiates all application-layer requests over UDP  
- The server processes requests and returns responses with acknowledgement  
- A Stop-and-Wait protocol is implemented at the application layer to ensure reliability over UDP  
- Each request is assigned a sequence number for retransmission handling  
- File upload and download operations are transferred over TCP  
- A dedicated TCP sub-thread is created per client for file transfer  

This design allows the system to support multiple concurrent clients while ensuring reliable communication over an unreliable transport protocol.

---

### 🛠️ Tech Stack

- Python 3  
- Socket Programming  
- UDP / TCP Networking  
- Client–Server Architecture  
- Custom Application Protocol  
- Multi-threading (TCP file transfer)

---

### 🚀 How to Run

Start the server:

```bash
python3 server.py <server_port>
```

Start the client in a separate terminal:

```bash
python3 client.py <server_port>
```

---

### 📚 Notes

This project demonstrates the design and implementation of a networked application using low-level socket communication, including protocol design, client authentication, concurrent request handling, and reliable communication mechanisms over unreliable transport protocols.