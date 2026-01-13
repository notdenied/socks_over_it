# VK Transport Configuration

## Usage

-   Create two VK groups. Create a group chat in each of them, add the opposite group to the other chat, and enable the Long Poll API (v5.131) with the “incoming message” event.
-   Fill in the `.env` file with the correct settings.
-   Start the server (on a remote machine or server):

```
python3 -m vk.server
```

-   Start the client locally:

```
python3 -m vk.client
```

-   Enjoy your proxy!

## Environment Variables

Create a `.env` file in the `vk/` directory with the following variables:

### Client Configuration

-   `VK_CLIENT_TOKEN` – VK API token for the client bot.
-   `VK_CLIENT_GROUP_ID` – VK group ID for the client.
-   `VK_CLIENT_CHAT_ID` – VK chat ID for client communication.
-   `VK_SOCKS_HOST` – Local SOCKS5 host (default: 127.0.0.1).
-   `VK_SOCKS_PORT` – Local SOCKS5 port (default: 1337).

### Server Configuration

-   `VK_SERVER_TOKEN` – VK API token for the server bot.
-   `VK_SERVER_GROUP_ID` – VK group ID for the server.
-   `VK_SERVER_CHAT_ID` – VK chat ID for server communication.

### Common Configuration

-   `VK_MAX_MESSAGE_SIZE` – Maximum message size in bytes (default: 3000).  
    This ensures that the Base64-encoded payload stays below VK’s maximum message length (4096 bytes), including transport overhead.

### Example `.env` file

```
VK_CLIENT_TOKEN=your_client_token_here
VK_CLIENT_GROUP_ID=123
VK_CLIENT_CHAT_ID=2000000001
VK_SOCKS_HOST=127.0.0.1
VK_SOCKS_PORT=1337

VK_SERVER_TOKEN=your_server_token_here
VK_SERVER_GROUP_ID=456
VK_SERVER_CHAT_ID=2000000002

VK_MAX_MESSAGE_SIZE=3000
```
