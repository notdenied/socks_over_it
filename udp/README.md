# UDP Transport Configuration

## Usage

The code automatically loads environment variables from a `.env` file.

### Server

Run the UDP server (typically on a remote machine):

```bash
python3 -m udp.server
```

### Client

Run the client locally:

```bash
python3 -m udp.client
```

## Environment Variables

Create a .env file in the `udp/` directory with the following variables:

### Server Configuration

-   `UDP_SERVER_HOST` - Host address to bind the UDP server (default: 127.0.0.1).
-   `UDP_SERVER_PORT` - Port to bind the UDP server to (default: 8888).

### Client Configuration

-   `UDP_SERVER_HOST` - Host address of the UDP server to connect to (default: 127.0.0.1).
-   `UDP_SERVER_PORT` - Port of the UDP server (default: 8888)
-   `UDP_SOCKS_HOST` - Local host for the SOCKS5 proxy (default: 127.0.0.1)
-   `UDP_SOCKS_PORT` - Local port for the SOCKS5 proxy (default: 1337)

### Common Configuration

-   `UDP_MAX_MESSAGE_SIZE` - Maximum message size in bytes (default: 3000)

## Example .env file

```
# For local testing
UDP_SERVER_HOST=127.0.0.1
UDP_SERVER_PORT=8888
UDP_SOCKS_HOST=127.0.0.1
UDP_SOCKS_PORT=1337
UDP_MAX_MESSAGE_SIZE=3000
```

## Remote Server Example

If the UDP server is running on a remote machine:

```
UDP_SERVER_HOST=192.168.1.100  # Remote server IP
UDP_SERVER_PORT=8888
UDP_SOCKS_HOST=127.0.0.1
UDP_SOCKS_PORT=1337
UDP_MAX_MESSAGE_SIZE=3000
```
