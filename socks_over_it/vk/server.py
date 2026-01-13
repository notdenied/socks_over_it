from core import RemoteAgent
from vk.transport import VKTransport


def main():
    # Load environment variables from .env file
    from dotenv import load_dotenv
    load_dotenv()

    # Initialize VK transport
    transport = VKTransport(is_client=False)

    # Create remote agent
    server = RemoteAgent(
        transport.send_message,
        max_message_size=transport.max_message_size
    )

    # Set callback to handle incoming messages
    transport.set_process_message_callback(server.get_process_message_callback())

    # Run transport loop
    transport.run()


if __name__ == '__main__':
    main()
