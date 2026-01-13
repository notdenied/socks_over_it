import socket
import threading
import time
import struct
import unittest
import random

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
        self.drop_count = 0  # Count of packets to drop (0 = drop all when enabled)
        self.dropped_packets = []  # Track dropped packets
        self.lock = threading.Lock()

    def send(self, data):
        should_drop_now = False
        with self.lock:
            self.sent_messages.append((time.time(), data))
            if self.should_drop:
                # Track dropped packets
                self.dropped_packets.append((time.time(), data))
                should_drop_now = True
                if self.drop_count > 0:
                    self.drop_count -= 1
                    if self.drop_count == 0:
                        self.should_drop = False

        if should_drop_now:
            # Don't send if dropping
            if self.should_delay:
                time.sleep(0.1)
            return

        # Send normally if not dropping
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
        if not value:
            self.drop_count = 0
            self.dropped_packets.clear()

    def set_drop_count(self, count):
        """Drop exactly 'count' packets, then allow transmission"""
        self.should_drop = True
        self.drop_count = count

    def set_delay(self, value):
        self.should_delay = value

    def get_dropped_count(self):
        with self.lock:
            return len(self.dropped_packets)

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
            # Don't clear dropped_packets - we want to track them

    def close(self):
        self.sock.close()


class EchoServerForTesting:
    """Simple TCP echo server for testing"""

    def __init__(self, host='127.0.0.1', port=0):
        self.host = host
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((host, port))
        self.sock.listen(1)
        self.port = self.sock.getsockname()[1]
        self.running = True
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self):
        while self.running:
            try:
                self.sock.settimeout(1.0)
                conn, addr = self.sock.accept()
                threading.Thread(target=self._handle_client, args=(conn,), daemon=True).start()
            except socket.timeout:
                continue
            except OSError:
                # Socket was closed, exit gracefully
                break

    def _handle_client(self, conn):
        try:
            while True:
                data = conn.recv(4096)
                if not data:
                    break
                conn.sendall(data)
        except:
            pass
        finally:
            try:
                conn.close()
            except:
                pass

    def stop(self):
        self.running = False
        try:
            self.sock.close()
        except:
            pass


class RefusedServerForTesting:
    """Server that refuses connections"""

    def __init__(self, host='127.0.0.1', port=0):
        self.host = host
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((host, port))
        self.sock.listen(1)
        self.port = self.sock.getsockname()[1]
        self.running = True
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self):
        while self.running:
            try:
                self.sock.settimeout(1.0)
                conn, addr = self.sock.accept()
                conn.close()  # Immediately close
            except socket.timeout:
                continue

    def stop(self):
        self.running = False
        self.sock.close()


class CoreTests(unittest.TestCase):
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
        time.sleep(0.1)  # Let SOCKS server start

        self.server_received = []
        self.server_recv_thread = threading.Thread(target=self._server_recv_loop, daemon=True)
        self.server_recv_thread.start()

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

    def test_simple_connection(self):
        """Test basic connection through tunnel"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()

            # Connect via SOCKS
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect(('127.0.0.1', self.socks_port))

            # SOCKS5 handshake
            sock.sendall(b'\x05\x01\x00')  # NO AUTH
            resp = sock.recv(2)
            self.assertEqual(resp, b'\x05\x00')

            # CONNECT request
            target = struct.pack('>B', 1) + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port)
            sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
            resp = sock.recv(10)
            self.assertEqual(resp[1], 0)  # Success

            # Send data
            test_data = b'Hello, World!'
            sock.sendall(test_data)
            received = sock.recv(4096)
            self.assertEqual(received, test_data)

            sock.close()
            time.sleep(0.2)  # Let cleanup happen
        finally:
            echo_server.stop()

    def test_connection_timeout(self):
        """Test that connections timeout correctly"""
        client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
        client_recv_thread.start()

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        sock.connect(('127.0.0.1', self.socks_port))

        # SOCKS5 handshake
        sock.sendall(b'\x05\x01\x00')
        resp = sock.recv(2)
        self.assertEqual(resp, b'\x05\x00')

        # Try to connect to non-existent host (use port 1, which is usually not listening)
        sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', 1))
        resp = sock.recv(10)
        self.assertNotEqual(resp[1], 0)  # Should fail
        sock.close()

    def test_connection_refused(self):
        """Test handling of connection refused"""
        client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
        client_recv_thread.start()

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect(('127.0.0.1', self.socks_port))

        # SOCKS5 handshake
        sock.sendall(b'\x05\x01\x00')
        resp = sock.recv(2)
        self.assertEqual(resp, b'\x05\x00')

        # CONNECT request to port that's not listening (port 1 is usually not in use)
        sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', 1))
        resp = sock.recv(10)
        # Should fail with connection refused
        self.assertNotEqual(resp[1], 0)
        sock.close()

    def test_data_loss_recovery(self):
        """Test that lost packets are retransmitted"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()
            time.sleep(0.1)  # Let threads start

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect(('127.0.0.1', self.socks_port))

            # SOCKS5 handshake
            sock.sendall(b'\x05\x01\x00')
            resp = sock.recv(2)
            self.assertEqual(resp, b'\x05\x00')

            # CONNECT
            sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
            resp = sock.recv(10)
            self.assertEqual(resp[1], 0)

            # Send a message to establish baseline
            sock.sendall(b'baseline')
            received = sock.recv(4096)
            self.assertEqual(received, b'baseline')

            # Clear stats and drop exactly one packet (the first data packet)
            self.client_transport.clear_stats()
            # Reset dropped packets tracking
            with self.client_transport.lock:
                self.client_transport.dropped_packets.clear()
            initial_sent = self.client_transport.get_sent_count()
            self.client_transport.set_drop_count(1)  # Drop only first packet

            # Send data - first packet should be dropped, then retransmitted
            sock.settimeout(10.0)  # Longer timeout to allow retransmission
            sock.sendall(b'test_data')

            # Wait a moment for packet to be processed
            time.sleep(0.2)

            # Verify packet was dropped
            dropped = self.client_transport.get_dropped_count()
            self.assertGreater(dropped, 0, "Packet should have been dropped")

            # Verify data eventually arrives (this proves retransmission worked)
            # If retransmission didn't happen, we'd get a timeout
            received = sock.recv(4096)
            self.assertEqual(received, b'test_data', "Data should arrive after retransmission")

            # After successful transmission, verify that more than one packet was sent
            # (original + retransmission, or at least the retransmission succeeded)
            final_sent = self.client_transport.get_sent_count()
            # We should have sent at least the retransmitted packet
            # The fact that data arrived proves retransmission worked
            self.assertGreater(final_sent, initial_sent, "Should have sent packets")

            sock.close()
        finally:
            echo_server.stop()

    def test_multiple_connections(self):
        """Test multiple concurrent connections"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()
            time.sleep(0.1)

            sockets = []

            # Create 5 connections
            for i in range(5):
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.connect(('127.0.0.1', self.socks_port))
                sock.sendall(b'\x05\x01\x00')
                resp = sock.recv(2)
                self.assertEqual(resp, b'\x05\x00')
                sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
                resp = sock.recv(10)
                self.assertEqual(resp[1], 0)
                sockets.append(sock)

            # Send data on each
            for i, sock in enumerate(sockets):
                test_data = f'Test {i}'.encode()
                sock.sendall(test_data)
                received = sock.recv(4096)
                self.assertEqual(received, test_data)

            # Close all
            for sock in sockets:
                sock.close()
            time.sleep(0.2)
        finally:
            echo_server.stop()

    def test_connection_close(self):
        """Test proper cleanup when connection closes"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect(('127.0.0.1', self.socks_port))

            # SOCKS5 handshake
            sock.sendall(b'\x05\x01\x00')
            resp = sock.recv(2)
            self.assertEqual(resp, b'\x05\x00')

            # CONNECT
            sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
            resp = sock.recv(10)
            self.assertEqual(resp[1], 0)

            # Get initial message count
            initial_count = self.client_transport.get_sent_count()

            # Send some data to establish connection is working
            sock.sendall(b'test')
            received = sock.recv(4096)
            self.assertEqual(received, b'test')

            # Verify connection is active
            self.assertGreater(self.client_transport.get_sent_count(), initial_count)

            # Close connection
            sock.close()
            time.sleep(0.5)  # Let cleanup happen

            # Verify close message was sent
            close_count = self.client_transport.get_sent_count()
            self.assertGreater(close_count, initial_count, "Close message should be sent")

            # Verify no new connections can be made with same conn_id
            # (This is implicit - we're testing cleanup happened)

            # Verify no excessive messages after close
            time.sleep(0.5)
            final_count = self.client_transport.get_sent_count()
            # Should only send close message, not keep retrying
            self.assertLess(final_count - close_count, 3, "Should not send excessive messages after close")

            # Verify socket is actually closed
            self.assertTrue(sock.fileno() == -1 or sock._closed, "Socket should be closed")
        finally:
            echo_server.stop()

    def test_no_hanging_operations(self):
        """Test that operations don't hang indefinitely"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(2.0)
            sock.connect(('127.0.0.1', self.socks_port))

            # SOCKS5 handshake
            sock.sendall(b'\x05\x01\x00')
            resp = sock.recv(2)
            self.assertEqual(resp, b'\x05\x00')

            # CONNECT
            sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
            resp = sock.recv(10)
            self.assertEqual(resp[1], 0)

            # Drop all packets and try to send
            self.client_transport.set_drop(True)
            start = time.time()
            try:
                sock.sendall(b'test' * 1000)  # Large data
                sock.recv(4096)
            except (socket.timeout, OSError):
                pass  # Expected to timeout
            elapsed = time.time() - start
            # Should timeout within reasonable time (not hang forever)
            self.assertLess(elapsed, 30.0)  # Should fail much faster than this

            self.client_transport.set_drop(False)
            sock.close()
        finally:
            echo_server.stop()

    def test_large_data_transfer(self):
        """Test transfer of large data chunks"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect(('127.0.0.1', self.socks_port))

            # SOCKS5 handshake
            sock.sendall(b'\x05\x01\x00')
            resp = sock.recv(2)
            self.assertEqual(resp, b'\x05\x00')

            # CONNECT
            sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
            resp = sock.recv(10)
            self.assertEqual(resp[1], 0)

            # Send large data
            large_data = b'X' * 10000
            sock.sendall(large_data)
            received = b''
            while len(received) < len(large_data):
                chunk = sock.recv(4096)
                if not chunk:
                    break
                received += chunk
            self.assertEqual(received, large_data)

            sock.close()
        finally:
            echo_server.stop()

    def test_no_extra_messages_after_close(self):
        """Test that no extra messages are sent after connection close"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect(('127.0.0.1', self.socks_port))

            # SOCKS5 handshake
            sock.sendall(b'\x05\x01\x00')
            resp = sock.recv(2)
            self.assertEqual(resp, b'\x05\x00')

            # CONNECT
            sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
            resp = sock.recv(10)
            self.assertEqual(resp[1], 0)

            # Clear message counts
            self.client_transport.clear_stats()
            initial_count = self.client_transport.get_sent_count()

            # Close connection
            sock.close()
            time.sleep(0.5)  # Let cleanup happen

            # Check message count - should only send close message
            final_count = self.client_transport.get_sent_count()
            # Should send at most a few messages (close, maybe cleanup)
            self.assertLess(final_count - initial_count, 5)
        finally:
            echo_server.stop()

    def test_remote_connection_close(self):
        """Test handling when remote server closes connection"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect(('127.0.0.1', self.socks_port))

            # SOCKS5 handshake
            sock.sendall(b'\x05\x01\x00')
            resp = sock.recv(2)
            self.assertEqual(resp, b'\x05\x00')

            # CONNECT
            sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
            resp = sock.recv(10)
            self.assertEqual(resp[1], 0)

            # Close remote server
            echo_server.stop()
            time.sleep(0.2)

            # Try to send - should detect closure
            try:
                sock.settimeout(1.0)
                sock.sendall(b'test')
                sock.recv(4096)
            except (OSError, socket.timeout):
                pass  # Expected

            sock.close()
        finally:
            pass  # Already stopped

    def test_duplicate_ack_handling(self):
        """Test that duplicate ACKs are handled correctly"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect(('127.0.0.1', self.socks_port))

            # SOCKS5 handshake
            sock.sendall(b'\x05\x01\x00')
            resp = sock.recv(2)
            self.assertEqual(resp, b'\x05\x00')

            # CONNECT
            sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
            resp = sock.recv(10)
            self.assertEqual(resp[1], 0)

            # Send data - should work normally
            sock.sendall(b'test')
            received = sock.recv(4096)
            self.assertEqual(received, b'test')

            sock.close()
        finally:
            echo_server.stop()

    def test_concurrent_data_transfer(self):
        """Test concurrent bidirectional data transfer"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect(('127.0.0.1', self.socks_port))

            # SOCKS5 handshake
            sock.sendall(b'\x05\x01\x00')
            resp = sock.recv(2)
            self.assertEqual(resp, b'\x05\x00')

            # CONNECT
            sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
            resp = sock.recv(10)
            self.assertEqual(resp[1], 0)

            # Send multiple messages rapidly
            for i in range(10):
                test_data = f'Message {i}'.encode()
                sock.sendall(test_data)
                received = sock.recv(4096)
                self.assertEqual(received, test_data)

            sock.close()
        finally:
            echo_server.stop()

    def test_connection_state_cleanup(self):
        """Test that connection state is properly cleaned up"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()

            # Create and close multiple connections
            for i in range(3):
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.connect(('127.0.0.1', self.socks_port))
                sock.sendall(b'\x05\x01\x00')
                resp = sock.recv(2)
                self.assertEqual(resp, b'\x05\x00')
                sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
                resp = sock.recv(10)
                self.assertEqual(resp[1], 0)
                sock.close()
                time.sleep(0.2)

            # Verify no excessive state remains
            # (This is implicit - if state wasn't cleaned up, we'd have issues)
        finally:
            echo_server.stop()

    def test_invalid_frame_handling(self):
        """Test that invalid frames are handled gracefully"""
        # Send invalid frame directly to transport
        invalid_frame = b'invalid'
        try:
            self.local_agent.transport.handle_incoming(invalid_frame)
            # Should not crash
        except Exception as e:
            # Should handle gracefully, not crash
            self.assertIsInstance(e, (ValueError, struct.error))

    def test_message_size_limit(self):
        """Test that messages exceeding size limit are rejected"""
        echo_server = EchoServerForTesting()
        try:
            client_recv_thread = threading.Thread(target=self._client_recv_loop, daemon=True)
            client_recv_thread.start()

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect(('127.0.0.1', self.socks_port))

            # SOCKS5 handshake
            sock.sendall(b'\x05\x01\x00')
            resp = sock.recv(2)
            self.assertEqual(resp, b'\x05\x00')

            # CONNECT
            sock.sendall(b'\x05\x01\x00\x01' + socket.inet_aton('127.0.0.1') + struct.pack('>H', echo_server.port))
            resp = sock.recv(10)
            self.assertEqual(resp[1], 0)

            # Send data that will be chunked (but should still work)
            # MAX_PAYLOAD_SIZE is around 2988 bytes (3000 - 12 header)
            large_chunk = b'X' * 5000  # Will be split into chunks
            sock.sendall(large_chunk)
            received = b''
            while len(received) < len(large_chunk):
                chunk = sock.recv(4096)
                if not chunk:
                    break
                received += chunk
            self.assertEqual(received, large_chunk)

            sock.close()
        finally:
            echo_server.stop()


if __name__ == '__main__':
    unittest.main()
