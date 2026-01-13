import socket
import threading
import struct
import time
import traceback


# Most of the code here is vibe-coded since it is just an MVP for fun. Feel free to contribute and correct any mistakes you find.

# ---------- Configuration ----------
FRAME_HDR_FMT = ">BBIIH"  # version(1), type(1), conn_id(4), seq(4), payload_len(2)
FRAME_HDR_SIZE = struct.calcsize(FRAME_HDR_FMT)  # 12 bytes
PROTOCOL_VERSION = 1

# Message types
MT_OPEN = 1        # request to open connection: payload = cmd(1) + socks target descriptor
MT_OPEN_REPLY = 2  # reply to OPEN: payload = status(1 byte), optional message
MT_DATA = 3        # data chunk
MT_ACK = 4         # ack for seq (payload: 4-byte seq)
MT_CLOSE = 5       # close connection
MT_PING = 6
MT_PONG = 7

# SOCKS5 command types
SOCKS_CMD_CONNECT = 1
SOCKS_CMD_BIND = 2
SOCKS_CMD_UDP_ASSOCIATE = 3

# SOCKS5 reply codes (REP field)
SOCKS_REP_SUCCESS = 0x00
SOCKS_REP_GENERAL_FAILURE = 0x01
SOCKS_REP_CONNECTION_NOT_ALLOWED = 0x02
SOCKS_REP_NETWORK_UNREACHABLE = 0x03
SOCKS_REP_HOST_UNREACHABLE = 0x04
SOCKS_REP_CONNECTION_REFUSED = 0x05
SOCKS_REP_TTL_EXPIRED = 0x06
SOCKS_REP_COMMAND_NOT_SUPPORTED = 0x07
SOCKS_REP_ADDRESS_TYPE_NOT_SUPPORTED = 0x08

# Socket operation timeouts
SOCKET_RECV_TIMEOUT = 30.0
SOCKET_SEND_TIMEOUT = 30.0
SOCKET_CONNECT_TIMEOUT = 10.0
TRANSPORT_SEND_TIMEOUT = 10.0

# ---------- Framing & transport helpers ----------


def pack_frame(msg_type: int, conn_id: int, seq: int, payload: bytes, max_payload_size: int) -> bytes:
    if not isinstance(payload, (bytes, bytearray)):
        raise TypeError("payload must be bytes")
    if len(payload) > max_payload_size:
        raise ValueError(f"payload too large: {len(payload)} > {max_payload_size}")
    hdr = struct.pack(FRAME_HDR_FMT, PROTOCOL_VERSION, msg_type, conn_id, seq, len(payload))
    return hdr + payload


def unpack_frame(blob: bytes):
    if len(blob) < FRAME_HDR_SIZE:
        raise ValueError("short frame")
    hdr = blob[:FRAME_HDR_SIZE]
    ver, msg_type, conn_id, seq, payload_len = struct.unpack(FRAME_HDR_FMT, hdr)
    if ver != PROTOCOL_VERSION:
        raise ValueError("protocol version mismatch")
    payload = blob[FRAME_HDR_SIZE:FRAME_HDR_SIZE + payload_len]
    if len(payload) != payload_len:
        raise ValueError("payload length mismatch")
    return msg_type, conn_id, seq, payload


# ---------- Transport: reliable stop-and-wait per-connection ----------

class Transport:
    def __init__(self, send_function, max_message_size):
        # callbacks: on_open(conn_id, cmd, target_desc), on_open_reply(conn_id, status, extra), on_data(conn_id, data), on_close(conn_id)
        self.on_open = None
        self.on_open_reply = None
        self.on_data = None
        self.on_close = None
        self._recv_lock = threading.Lock()
        self.send_function = send_function
        self.MAX_PAYLOAD_SIZE: int = max_message_size - FRAME_HDR_SIZE

        # Per-connection state: {conn_id: ConnectionState}
        self.conns = {}

    def handle_incoming(self, blob: bytes):
        try:
            msg_type, conn_id, seq, payload = unpack_frame(blob)
        except Exception as e:
            print("bad frame:", e)
            return

        # ensure a state exists for conn_id
        st = self.conns.setdefault(conn_id, ConnectionState(conn_id))

        if msg_type == MT_OPEN:
            # payload: cmd(1) + target descriptor
            if len(payload) < 1:
                return
            cmd = payload[0]
            target_desc = payload[1:]
            if self.on_open:
                try:
                    self.on_open(conn_id, cmd, target_desc)
                except Exception:
                    traceback.print_exc()

        elif msg_type == MT_OPEN_REPLY:
            status = payload[0] if len(payload) >= 1 else 1
            if self.on_open_reply:
                try:
                    self.on_open_reply(conn_id, status, payload[1:])
                except Exception:
                    traceback.print_exc()

        elif msg_type == MT_DATA:
            # send ACK back
            ack = struct.pack('>I', seq)
            self.send_function(pack_frame(MT_ACK, conn_id, 0, ack, self.MAX_PAYLOAD_SIZE))
            # deliver to upper layer
            if self.on_data:
                try:
                    self.on_data(conn_id, payload)
                except Exception:
                    traceback.print_exc()

        elif msg_type == MT_ACK:
            # payload: 4-byte seq acknowledged
            if len(payload) >= 4:
                ack_seq = struct.unpack('>I', payload[:4])[0]
                st.acknowledge(ack_seq)

        elif msg_type == MT_CLOSE:
            # remote closed
            if self.on_close:
                try:
                    self.on_close(conn_id)
                except Exception:
                    traceback.print_exc()

        elif msg_type == MT_PING:
            self.send_function(pack_frame(MT_PONG, conn_id, 0, b'', self.MAX_PAYLOAD_SIZE))

        elif msg_type == MT_PONG:
            pass

    def send_open(self, conn_id: int, cmd: int, target_desc: bytes):
        # OPEN uses seq=0, no ACKing, immediate
        payload = bytes([cmd]) + target_desc
        frame = pack_frame(MT_OPEN, conn_id, 0, payload, self.MAX_PAYLOAD_SIZE)
        self.send_function(frame)

    def send_open_reply(self, conn_id: int, status: int, message: bytes = b''):
        pay = bytes([status]) + (message or b'')
        self.send_function(pack_frame(MT_OPEN_REPLY, conn_id, 0, pay, self.MAX_PAYLOAD_SIZE))

    def send_close(self, conn_id: int):
        self.send_function(pack_frame(MT_CLOSE, conn_id, 0, b'', self.MAX_PAYLOAD_SIZE))

    def send_data(self, conn_id: int, data: bytes, timeout=TRANSPORT_SEND_TIMEOUT):
        """Chunk data into frames and send reliably (stop-and-wait).
        Raises IOError if connection is broken (no infinite retries)."""
        st = self.conns.setdefault(conn_id, ConnectionState(conn_id))
        # split
        i = 0
        while i < len(data):
            chunk = data[i:i + self.MAX_PAYLOAD_SIZE]
            seq = st.next_seq()
            frame = pack_frame(MT_DATA, conn_id, seq, chunk, self.MAX_PAYLOAD_SIZE)
            # send and wait for ack
            with st.outgoing_lock:
                st.last_sent_seq = seq
                st.last_sent_time = time.time()
                try:
                    self.send_function(frame)
                except Exception as e:
                    raise IOError(f"send failed for conn {conn_id}: {e}")
                # wait
                acknowledged = st.wait_for_ack(seq, timeout=timeout)
                if not acknowledged:
                    # retransmit once (as per user requirement: channel is reliable, but handle breaks)
                    print(f"retransmit conn {conn_id} seq {seq}")
                    try:
                        self.send_function(frame)
                    except Exception as e:
                        raise IOError(f"retransmit failed for conn {conn_id}: {e}")
                    acknowledged = st.wait_for_ack(seq, timeout=timeout)
                    if not acknowledged:
                        raise IOError(f"failed to get ack for seq {seq} on conn {conn_id}")
            i += len(chunk)


class ConnectionState:
    def __init__(self, conn_id):
        self.conn_id = conn_id
        self._seq = 1
        self.outgoing_lock = threading.Lock()
        self.last_sent_seq = 0
        self.last_sent_time = 0
        self._acked = set()
        self._ack_cond = threading.Condition()

    def next_seq(self):
        v = self._seq
        self._seq += 1
        if self._seq >= 2**31:
            self._seq = 1
        return v

    def acknowledge(self, seq):
        with self._ack_cond:
            self._acked.add(seq)
            self._ack_cond.notify_all()

    def wait_for_ack(self, seq, timeout=10.0):
        with self._ack_cond:
            end = time.time() + timeout
            while seq not in self._acked:
                remaining = end - time.time()
                if remaining <= 0:
                    return False
                self._ack_cond.wait(remaining)
            return True


# ---------- RemoteAgent: receives frames and connects to target hosts ----------

class RemoteAgent:
    def __init__(self, send_function, max_message_size: int = 3000):
        self.transport = Transport(send_function, max_message_size)
        self.transport.on_open = self._on_open  # type: ignore
        self.transport.on_data = self._on_data  # type: ignore
        self.transport.on_close = self._on_close  # type: ignore
        # conn_id -> socket or dict with bind info
        self.sockets = {}
        self.lock = threading.Lock()

    def _parse_target_descriptor(self, payload: bytes):
        # Format produced by local agent: ATYP(1) + address + port(2)
        # ATYP: 1=IPv4(4 bytes), 3=domain (1-byte len + name), 4=IPv6(16 bytes)
        try:
            if len(payload) < 1:
                return None
            atyp = payload[0]
            idx = 1
            if atyp == 1:
                if len(payload) < idx + 4 + 2:
                    return None
                addr = socket.inet_ntop(socket.AF_INET, payload[idx:idx + 4])
                idx += 4
            elif atyp == 3:
                domain_len = payload[idx]
                idx += 1
                addr = payload[idx:idx + domain_len].decode('utf-8')
                idx += domain_len
            elif atyp == 4:
                addr = socket.inet_ntop(socket.AF_INET6, payload[idx:idx + 16])
                idx += 16
            else:
                return None
            port = struct.unpack('>H', payload[idx:idx + 2])[0]
            return (addr, port)
        except Exception:
            traceback.print_exc()
            return None

    def _on_open(self, conn_id, cmd, target_desc):
        if cmd == SOCKS_CMD_CONNECT:
            self._handle_connect(conn_id, target_desc)
        elif cmd == SOCKS_CMD_BIND:
            self._handle_bind(conn_id, target_desc)
        elif cmd == SOCKS_CMD_UDP_ASSOCIATE:
            self._handle_udp_associate(conn_id, target_desc)
        else:
            self.transport.send_open_reply(conn_id, SOCKS_REP_COMMAND_NOT_SUPPORTED, b'unsupported command')

    def _handle_connect(self, conn_id, target_desc):
        target = self._parse_target_descriptor(target_desc)
        if target is None:
            self.transport.send_open_reply(conn_id, SOCKS_REP_ADDRESS_TYPE_NOT_SUPPORTED, b'invalid target')
            return
        addr, port = target
        try:
            s = socket.socket(socket.AF_INET if ':' not in addr else socket.AF_INET6, socket.SOCK_STREAM)
            s.settimeout(SOCKET_CONNECT_TIMEOUT)
            s.connect((addr, port))
            s.settimeout(SOCKET_RECV_TIMEOUT)
            with self.lock:
                self.sockets[conn_id] = s
            # start reader thread
            t = threading.Thread(target=self._socket_reader, args=(conn_id, s), daemon=True)
            t.start()
            # Send success reply with bound address (use target address)
            bound_addr = self._encode_address(addr, port)
            self.transport.send_open_reply(conn_id, SOCKS_REP_SUCCESS, bound_addr)
        except socket.timeout:
            self.transport.send_open_reply(conn_id, SOCKS_REP_TTL_EXPIRED, b'connection timeout')
        except socket.gaierror:
            self.transport.send_open_reply(conn_id, SOCKS_REP_HOST_UNREACHABLE, b'host not found')
        except ConnectionRefusedError:
            self.transport.send_open_reply(conn_id, SOCKS_REP_CONNECTION_REFUSED, b'connection refused')
        except OSError as e:
            if e.errno == 101:  # Network unreachable
                self.transport.send_open_reply(conn_id, SOCKS_REP_NETWORK_UNREACHABLE, str(e).encode('utf-8'))
            else:
                self.transport.send_open_reply(conn_id, SOCKS_REP_GENERAL_FAILURE, str(e).encode('utf-8'))
        except Exception as e:
            self.transport.send_open_reply(conn_id, SOCKS_REP_GENERAL_FAILURE, str(e).encode('utf-8'))

    def _handle_bind(self, conn_id, target_desc):
        # BIND is not fully supported in this tunnel architecture
        # We can't bind to a specific address on remote side easily
        # Return error for now
        self.transport.send_open_reply(conn_id, SOCKS_REP_COMMAND_NOT_SUPPORTED, b'BIND not supported')

    def _handle_udp_associate(self, conn_id, target_desc):
        # UDP ASSOCIATE is not supported in this TCP-only tunnel
        self.transport.send_open_reply(conn_id, SOCKS_REP_COMMAND_NOT_SUPPORTED, b'UDP ASSOCIATE not supported')

    def _encode_address(self, addr, port):
        """Encode address and port into SOCKS5 format."""
        try:
            # Try IPv4 first
            addr_bytes = socket.inet_pton(socket.AF_INET, addr)
            return bytes([1]) + addr_bytes + struct.pack('>H', port)
        except OSError:
            try:
                # Try IPv6
                addr_bytes = socket.inet_pton(socket.AF_INET6, addr)
                return bytes([4]) + addr_bytes + struct.pack('>H', port)
            except OSError:
                # Domain name
                addr_bytes = addr.encode('utf-8')
                return bytes([3]) + bytes([len(addr_bytes)]) + addr_bytes + struct.pack('>H', port)

    def _socket_reader(self, conn_id, sock: socket.socket):
        try:
            sock.settimeout(SOCKET_RECV_TIMEOUT)
            while True:
                try:
                    data = sock.recv(4096)
                    if not data:
                        break
                    # send back via transport
                    try:
                        self.transport.send_data(conn_id, data, timeout=TRANSPORT_SEND_TIMEOUT)
                    except IOError as e:
                        # Transport failed, connection broken
                        print(f"transport send failed for conn {conn_id}: {e}")
                        break
                except socket.timeout:
                    # Timeout on recv - check if socket is still alive
                    # Continue waiting
                    continue
                except (ConnectionResetError, BrokenPipeError, OSError):
                    # Connection closed or broken
                    break
        except Exception as e:
            # connection closed or error
            pass
        finally:
            try:
                sock.close()
            except:
                pass
            with self.lock:
                if conn_id in self.sockets:
                    del self.sockets[conn_id]
            try:
                self.transport.send_close(conn_id)
            except:
                pass

    def _on_data(self, conn_id, data):
        with self.lock:
            s = self.sockets.get(conn_id)
        if not s:
            # ignore
            return
        try:
            s.settimeout(SOCKET_SEND_TIMEOUT)
            s.sendall(data)
        except (socket.timeout, ConnectionResetError, BrokenPipeError, OSError):
            # Connection broken
            try:
                s.close()
            except:
                pass
            with self.lock:
                if conn_id in self.sockets:
                    del self.sockets[conn_id]
            try:
                self.transport.send_close(conn_id)
            except:
                pass
        except Exception:
            try:
                s.close()
            except:
                pass
            with self.lock:
                if conn_id in self.sockets:
                    del self.sockets[conn_id]
            try:
                self.transport.send_close(conn_id)
            except:
                pass

    def _on_close(self, conn_id):
        with self.lock:
            s = self.sockets.pop(conn_id, None)
        if s:
            try:
                s.close()
            except:
                pass

    def get_process_message_callback(self):
        return self.transport.handle_incoming


# ---------- LocalAgent: SOCKS5 server that tunnels connections over Transport ----------

class LocalAgent:
    def __init__(self, send_message_function, max_message_size=3000, listen_host='127.0.0.1', listen_port=1080):
        self.transport = Transport(send_message_function, max_message_size=max_message_size)
        self.transport.on_open_reply = self._on_open_reply  # type: ignore
        self.transport.on_data = self._on_data  # type: ignore
        self.transport.on_close = self._on_close  # type: ignore
        self.next_conn_id = 1
        self.conn_lock = threading.Lock()
        # map conn_id -> local socket + state
        self.sockets = {}
        self.listen_host = listen_host
        self.listen_port = listen_port
        self._stop = threading.Event()

    def start_socks_interface(self):
        t = threading.Thread(target=self._serve_socks, daemon=True)
        t.start()

    def _serve_socks(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.listen_host, self.listen_port))
        srv.listen(128)
        print(f"SOCKS5 listening on {self.listen_host}:{self.listen_port}")
        while not self._stop.is_set():
            try:
                c, addr = srv.accept()
            except Exception:
                continue
            t = threading.Thread(target=self._handle_client, args=(c,), daemon=True)
            t.start()

    def _handle_client(self, sock: socket.socket):
        try:
            sock.settimeout(30.0)  # Overall handshake timeout
            # SOCKS5 handshake
            data = sock.recv(2)
            if len(data) < 2:
                sock.close()
                return
            ver, nmethods = data[0], data[1]
            if ver != 5:
                sock.close()
                return
            if nmethods == 0:
                sock.close()
                return
            methods = sock.recv(nmethods)
            if len(methods) < nmethods:
                sock.close()
                return

            # Check for NO AUTH (0x00) or USERNAME/PASSWORD (0x02)
            auth_method = 0xFF
            if 0x00 in methods:
                auth_method = 0x00
            elif 0x02 in methods:
                auth_method = 0x02

            # Reply with selected method
            sock.sendall(bytes([0x05, auth_method]))

            # Handle authentication if needed
            if auth_method == 0x02:
                # Username/Password authentication
                auth_data = sock.recv(2)
                if len(auth_data) < 2:
                    sock.close()
                    return
                ulen = auth_data[1]
                username = sock.recv(ulen)
                if len(username) < ulen:
                    sock.close()
                    return
                plen_data = sock.recv(1)
                if len(plen_data) < 1:
                    sock.close()
                    return
                plen = plen_data[0]
                password = sock.recv(plen)
                if len(password) < plen:
                    sock.close()
                    return
                # Accept any credentials for now (can be made configurable)
                sock.sendall(bytes([0x01, 0x00]))
            elif auth_method == 0xFF:
                # No acceptable method
                sock.close()
                return

            # Request
            req = sock.recv(4)
            if len(req) < 4:
                sock.close()
                return
            ver, cmd, rsv, atyp = req[0], req[1], req[2], req[3]
            if ver != 5:
                sock.sendall(b"\x05\x07\x00\x01\x00\x00\x00\x00\x00\x00")
                sock.close()
                return

            # Parse address
            if atyp == 1:  # IPv4
                addr_raw = sock.recv(4)
                if len(addr_raw) < 4:
                    sock.sendall(b"\x05\x08\x00\x01\x00\x00\x00\x00\x00\x00")
                    sock.close()
                    return
                addr = socket.inet_ntop(socket.AF_INET, addr_raw)
            elif atyp == 3:  # Domain name
                l_data = sock.recv(1)
                if len(l_data) < 1:
                    sock.sendall(b"\x05\x08\x00\x01\x00\x00\x00\x00\x00\x00")
                    sock.close()
                    return
                l = l_data[0]
                addr = sock.recv(l).decode('utf-8')
                if len(addr) < l:
                    sock.sendall(b"\x05\x08\x00\x01\x00\x00\x00\x00\x00\x00")
                    sock.close()
                    return
            elif atyp == 4:  # IPv6
                addr_raw = sock.recv(16)
                if len(addr_raw) < 16:
                    sock.sendall(b"\x05\x08\x00\x01\x00\x00\x00\x00\x00\x00")
                    sock.close()
                    return
                addr = socket.inet_ntop(socket.AF_INET6, addr_raw)
            else:
                sock.sendall(b"\x05\x08\x00\x01\x00\x00\x00\x00\x00\x00")
                sock.close()
                return

            port_raw = sock.recv(2)
            if len(port_raw) < 2:
                sock.sendall(b"\x05\x08\x00\x01\x00\x00\x00\x00\x00\x00")
                sock.close()
                return
            port = struct.unpack('>H', port_raw)[0]

            # Build target descriptor for remote side
            if atyp == 1:
                descriptor = bytes([1]) + socket.inet_pton(socket.AF_INET, addr) + struct.pack('>H', port)
            elif atyp == 3:
                dname = addr.encode('utf-8')
                descriptor = bytes([3]) + bytes([len(dname)]) + dname + struct.pack('>H', port)
            else:
                descriptor = bytes([4]) + socket.inet_pton(socket.AF_INET6, addr) + struct.pack('>H', port)

            # allocate conn_id
            with self.conn_lock:
                conn_id = self.next_conn_id
                self.next_conn_id += 1
            # register local socket
            self.sockets[conn_id] = {
                'sock': sock,
                'state': 'opening',
                'cmd': cmd,
            }
            # send OPEN frame with command
            self.transport.send_open(conn_id, cmd, descriptor)
            # wait for open_reply handled by _on_open_reply
            # now the socket reader: read local application data and send via transport
            self._local_socket_reader(conn_id, sock)
        except (socket.timeout, ConnectionResetError, BrokenPipeError, OSError) as e:
            try:
                sock.close()
            except:
                pass
        except Exception as e:
            traceback.print_exc()
            try:
                sock.close()
            except:
                pass

    def _local_socket_reader(self, conn_id, sock: socket.socket):
        try:
            sock.settimeout(SOCKET_RECV_TIMEOUT)
            while True:
                try:
                    data = sock.recv(4096)
                    if not data:
                        break
                    # send over transport
                    try:
                        self.transport.send_data(conn_id, data, timeout=TRANSPORT_SEND_TIMEOUT)
                    except IOError as e:
                        # Transport failed, connection broken - don't retry infinitely
                        print(f'transport send data failed for conn {conn_id}: {e}')
                        break
                except socket.timeout:
                    # Timeout on recv - continue waiting
                    continue
                except (ConnectionResetError, BrokenPipeError, OSError):
                    # Connection closed or broken
                    break
        except Exception as e:
            pass
        finally:
            # close locally and notify remote
            try:
                sock.close()
            except:
                pass
            try:
                self.transport.send_close(conn_id)
            except:
                pass
            with self.conn_lock:
                if conn_id in self.sockets:
                    del self.sockets[conn_id]

    def _on_open_reply(self, conn_id, status, extra):
        st = self.sockets.get(conn_id)
        if not st:
            return
        sock = st['sock']
        cmd = st.get('cmd', SOCKS_CMD_CONNECT)

        if status == SOCKS_REP_SUCCESS:
            # success: reply to socks client
            try:
                if cmd == SOCKS_CMD_CONNECT:
                    # For CONNECT, use BND.ADDR from extra if provided, else 0.0.0.0:0
                    # SOCKS5 reply format: VER(1) REP(1) RSV(1) ATYP(1) BND.ADDR BND.PORT(2)
                    if len(extra) >= 7:  # ATYP(1) + addr(4 or 16) + port(2)
                        # Use provided bound address (extra already contains ATYP + addr + port)
                        reply = bytes([0x05, 0x00, 0x00]) + extra
                    else:
                        # Default: 0.0.0.0:0
                        reply = b"\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00"
                    sock.sendall(reply)
                elif cmd == SOCKS_CMD_BIND:
                    # For BIND, extra should contain bound address
                    if len(extra) >= 7:
                        reply = bytes([0x05, 0x00, 0x00]) + extra
                    else:
                        reply = b"\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00"
                    sock.sendall(reply)
                elif cmd == SOCKS_CMD_UDP_ASSOCIATE:
                    # For UDP ASSOCIATE, extra should contain server address
                    if len(extra) >= 7:
                        reply = bytes([0x05, 0x00, 0x00]) + extra
                    else:
                        reply = b"\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00"
                    sock.sendall(reply)
                st['state'] = 'open'
            except (ConnectionResetError, BrokenPipeError, OSError):
                try:
                    sock.close()
                except:
                    pass
                with self.conn_lock:
                    if conn_id in self.sockets:
                        del self.sockets[conn_id]
        else:
            # failure -> reply with appropriate error code
            # Map internal status to SOCKS5 reply code
            socks_rep = status if status <= 0x08 else SOCKS_REP_GENERAL_FAILURE
            try:
                # Use default BND.ADDR for error replies
                reply = bytes([0x05, socks_rep, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00])
                sock.sendall(reply)
            except:
                pass
            try:
                sock.close()
            except:
                pass
            with self.conn_lock:
                if conn_id in self.sockets:
                    del self.sockets[conn_id]

    def _on_data(self, conn_id, data):
        st = self.sockets.get(conn_id)
        if not st:
            # maybe the connection has been closed locally; ignore
            return
        sock = st['sock']
        try:
            sock.settimeout(SOCKET_SEND_TIMEOUT)
            sock.sendall(data)
        except (socket.timeout, ConnectionResetError, BrokenPipeError, OSError):
            # Connection broken
            try:
                sock.close()
            except:
                pass
            with self.conn_lock:
                if conn_id in self.sockets:
                    del self.sockets[conn_id]
        except Exception:
            try:
                sock.close()
            except:
                pass
            with self.conn_lock:
                if conn_id in self.sockets:
                    del self.sockets[conn_id]

    def _on_close(self, conn_id):
        with self.conn_lock:
            st = self.sockets.pop(conn_id, None)
        if st:
            try:
                st['sock'].close()
            except:
                pass

    def get_process_message_callback(self):
        return self.transport.handle_incoming
