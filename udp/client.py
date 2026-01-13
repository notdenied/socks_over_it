import os
import socket
import threading
import sys
import time

from core import LocalAgent


class UDPClient:
    def __init__(self, server_host=None, server_port=None,
                 socks_host=None, socks_port=None,
                 max_message_size=None):
        # Load environment variables from .env file if python-dotenv is available
        try:
            from dotenv import load_dotenv
            load_dotenv()
        except ImportError:
            pass  # python-dotenv not installed, use system environment variables

        # Load configuration from environment variables
        self.server_addr = (
            server_host or os.getenv('UDP_SERVER_HOST', '127.0.0.1'),
            int(server_port or os.getenv('UDP_SERVER_PORT', '8888'))
        )
        self.socks_host = socks_host or os.getenv('UDP_SOCKS_HOST', '127.0.0.1')
        self.socks_port = int(socks_port or os.getenv('UDP_SOCKS_PORT', '1337'))
        self.max_message_size = int(max_message_size or os.getenv('UDP_MAX_MESSAGE_SIZE', '3000'))
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.local_agent = LocalAgent(self.send_message,
                                      max_message_size=self.max_message_size,
                                      listen_host=self.socks_host,
                                      listen_port=self.socks_port)
        self.running = True
        self.recv_thread = None

    def send_message(self, data: bytes):
        """Send message to server via UDP"""
        self.sock.sendto(data, self.server_addr)

    def start(self):
        """Start SOCKS interface and receiving messages from server"""
        self.local_agent.start_socks_interface()
        self.recv_thread = threading.Thread(target=self._recv_loop, daemon=True)
        self.recv_thread.start()

    def _recv_loop(self):
        """Receive loop for incoming UDP messages"""
        while self.running:
            try:
                self.sock.settimeout(1.0)
                data, addr = self.sock.recvfrom(self.max_message_size + 100)
                if addr != self.server_addr:
                    print(f"Warning: received message from unexpected address {addr}, ignoring")
                    continue
                # Pass to local agent
                print('[client] recv data with len', len(data))
                self.local_agent.transport.handle_incoming(data)
            except socket.timeout:
                continue
            except Exception as e:
                if self.running:
                    print(f"Error in recv loop: {e}")

    def stop(self):
        """Stop the client"""
        self.running = False
        if self.sock:
            self.sock.close()


if __name__ == '__main__':
    client = UDPClient()
    print(f"UDP Client connected to {client.server_addr[0]}:{client.server_addr[1]}")
    print(f"SOCKS5 listening on {client.socks_host}:{client.socks_port}")
    client.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        client.stop()
        sys.exit(0)
