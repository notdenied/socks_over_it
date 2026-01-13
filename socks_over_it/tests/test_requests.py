import socket
import threading
import time
import unittest
import random

import requests

from core import LocalAgent, RemoteAgent


class UDPTransportForTesting:
    """Simple UDP transport for testing that can track messages"""

    def __init__(self, server_addr):
        self.server_addr = server_addr
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sent_messages = []
        self.received_messages = []
        self.should_drop = False
        self.should_delay = False
        self.lock = threading.Lock()

    def send(self, data):
        with self.lock:
            self.sent_messages.append((time.time(), data))
        if not self.should_drop:
            self.sock.sendto(data, self.server_addr)
        if self.should_delay:
            time.sleep(0.1)

    def recv(self, timeout=1.0):
        self.sock.settimeout(timeout)
        try:
            data, addr = self.sock.recvfrom(65536)
            with self.lock:
                self.received_messages.append((time.time(), data))
            return data
        except socket.timeout:
            return None

    def set_drop(self, value):
        self.should_drop = value

    def set_delay(self, value):
        self.should_delay = value

    def get_sent_count(self):
        with self.lock:
            return len(self.sent_messages)

    def get_received_count(self):
        with self.lock:
            return len(self.received_messages)

    def clear_stats(self):
        with self.lock:
            self.sent_messages.clear()
            self.received_messages.clear()

    def close(self):
        self.sock.close()


class RequestsTests(unittest.TestCase):
    def setUp(self):
        # Create UDP transport pair
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.server_sock.bind(('127.0.0.1', 0))
        self.server_addr = self.server_sock.getsockname()

        # Create client socket first to get its address
        self.client_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.client_sock.bind(('127.0.0.1', 0))
        self.client_addr = self.client_sock.getsockname()
        self.client_transport = UDPTransportForTesting(self.server_addr)
        self.client_transport.sock = self.client_sock

        # Use a random port for SOCKS to avoid conflicts
        self.socks_port = random.randint(10000, 60000)

        # Create agents
        self.remote_agent = RemoteAgent(self._server_send, max_message_size=3000)
        self.local_agent = LocalAgent(self.client_transport.send,
                                      max_message_size=3000,
                                      listen_host='127.0.0.1',
                                      listen_port=self.socks_port)
        self.local_agent.start_socks_interface()
        time.sleep(0.2)  # Let SOCKS server start

        self.server_received = []
        self.server_recv_thread = threading.Thread(target=self._server_recv_loop, daemon=True)
        self.server_recv_thread.start()

        # Start client receive loop
        self.client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
        self.client_recv_thread.start()

    def _server_send(self, data):
        self.server_sock.sendto(data, self.client_addr)

    def _server_recv_loop(self):
        while True:
            try:
                self.server_sock.settimeout(1.0)
                data, addr = self.server_sock.recvfrom(65536)
                self.server_received.append(data)
                self.remote_agent.transport.handle_incoming(data)
            except socket.timeout:
                continue
            except:
                break

    def _client_recv_loop(self):
        while True:
            try:
                data = self.client_transport.recv(timeout=0.1)
                if data:
                    self.local_agent.transport.handle_incoming(data)
            except:
                break

    def tearDown(self):
        self.server_sock.close()
        self.client_transport.close()
        if hasattr(self, 'client_sock'):
            self.client_sock.close()

    def test_http_request_via_proxy(self):
        """Test HTTP request to example.com through SOCKS5 proxy"""
        proxies = {
            'http': f'socks5://127.0.0.1:{self.socks_port}',
            'https': f'socks5://127.0.0.1:{self.socks_port}'
        }

        # Make request to example.com
        try:
            response = requests.get('http://example.com', proxies=proxies, timeout=30)
            self.assertEqual(response.status_code, 200)
            self.assertIn('Example Domain', response.text)
        except requests.exceptions.ProxyError as e:
            self.fail(f"Proxy error: {e}")
        except requests.exceptions.Timeout:
            self.fail("Request timed out")
        except Exception as e:
            self.fail(f"Unexpected error: {e}")

    def test_https_request_via_proxy(self):
        """Test HTTPS request to example.com through SOCKS5 proxy"""
        proxies = {
            'http': f'socks5://127.0.0.1:{self.socks_port}',
            'https': f'socks5://127.0.0.1:{self.socks_port}'
        }

        # Make request to example.com over HTTPS
        try:
            response = requests.get('https://example.com', proxies=proxies, timeout=30, verify=True)
            self.assertEqual(response.status_code, 200)
            self.assertIn('Example Domain', response.text)
        except requests.exceptions.ProxyError as e:
            self.fail(f"Proxy error: {e}")
        except requests.exceptions.Timeout:
            self.fail("Request timed out")
        except Exception as e:
            self.fail(f"Unexpected error: {e}")


if __name__ == '__main__':
    unittest.main()
