import os
import socket
import threading
import sys
import time

from core import RemoteAgent


class UDPServer:
    def __init__(self, host=None, port=None, max_message_size=None):
        # Load environment variables from .env file if python-dotenv is available
        try:
            from dotenv import load_dotenv
            load_dotenv()
        except ImportError:
            pass  # python-dotenv not installed, use system environment variables

        # Load configuration from environment variables
        self.host = host or os.getenv('UDP_SERVER_HOST', '127.0.0.1')
        self.port = int(port or os.getenv('UDP_SERVER_PORT', '8888'))
        self.max_message_size = int(max_message_size or os.getenv('UDP_MAX_MESSAGE_SIZE', '3000'))
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((self.host, self.port))
        self.client_addr = None  # Store client address
        self.remote_agent = RemoteAgent(self.send_message, max_message_size=self.max_message_size)
        self.running = True
        self.recv_thread = None

    def send_message(self, data: bytes):
        """Send message to client via UDP"""
        if self.client_addr:
            self.sock.sendto(data, self.client_addr)

    def start(self):
        """Start receiving messages from client"""
        self.recv_thread = threading.Thread(target=self._recv_loop, daemon=True)
        self.recv_thread.start()

    def _recv_loop(self):
        """Receive loop for incoming UDP messages"""
        while self.running:
            try:
                self.sock.settimeout(1.0)
                data, addr = self.sock.recvfrom(self.max_message_size + 100)
                if self.client_addr is None:
                    self.client_addr = addr
                elif self.client_addr != addr:
                    print(f"Warning: received message from different address {addr}, ignoring")
                    continue
                # Pass to remote agent
                print('[server] recv data with len', len(data))
                self.remote_agent.transport.handle_incoming(data)
            except socket.timeout:
                continue
            except Exception as e:
                if self.running:
                    print(f"Error in recv loop: {e}")

    def stop(self):
        """Stop the server"""
        self.running = False
        if self.sock:
            self.sock.close()


if __name__ == '__main__':
    server = UDPServer()
    print(f"UDP Server listening on {server.host}:{server.port}")
    server.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        server.stop()
        sys.exit(0)
