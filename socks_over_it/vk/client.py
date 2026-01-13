import os

from core import LocalAgent
from vk.transport import VKTransport


def main():
    # Load environment variables from .env file
    from dotenv import load_dotenv
    load_dotenv()

    # Initialize VK transport
    transport = VKTransport(is_client=True)

    # Create local agent
    listen_host = os.getenv('VK_SOCKS_HOST', '127.0.0.1')
    listen_port = int(os.getenv('VK_SOCKS_PORT', '1337'))
    client = LocalAgent(
        transport.send_message,
        listen_host=listen_host,
        listen_port=listen_port,
        max_message_size=transport.max_message_size
    )
    client.start_socks_interface()

    # Set callback to handle incoming messages
    transport.set_process_message_callback(client.get_process_message_callback())

    # Run transport loop
    transport.run()


if __name__ == '__main__':
    main()
