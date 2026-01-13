import vk_api
import time
import random
import base64
import os

from vk_api.bot_longpoll import VkBotLongPoll, VkBotEventType


class VKTransport:
    """Common VK transport for both client and server"""

    def __init__(self, is_client: bool = True):
        """
        Initialize VK transport

        Args:
            is_client: True for client (sends 'c' prefix), False for server (sends 's' prefix)
        """
        self.is_client = is_client

        # Load configuration from environment
        if is_client:
            token = os.getenv('VK_CLIENT_TOKEN')
            group_id = int(os.getenv('VK_CLIENT_GROUP_ID', '0'))
            chat_id = int(os.getenv('VK_CLIENT_CHAT_ID', '0'))
            send_prefix = 'c'  # Client sends messages with 'c' prefix
            receive_prefix = 's'  # Client receives messages with 's' prefix
        else:
            token = os.getenv('VK_SERVER_TOKEN')
            group_id = int(os.getenv('VK_SERVER_GROUP_ID', '0'))
            chat_id = int(os.getenv('VK_SERVER_CHAT_ID', '0'))
            send_prefix = 's'  # Server sends messages with 's' prefix
            receive_prefix = 'c'  # Server receives messages with 'c' prefix

        if not token:
            raise ValueError(f"VK {'CLIENT' if is_client else 'SERVER'}_TOKEN environment variable not set")
        if group_id == 0:
            raise ValueError(f"VK {'CLIENT' if is_client else 'SERVER'}_GROUP_ID environment variable not set")
        if chat_id == 0:
            raise ValueError(f"VK {'CLIENT' if is_client else 'SERVER'}_CHAT_ID environment variable not set")

        self.token = token
        self.group_id = group_id
        self.chat_id = chat_id
        self.send_prefix = send_prefix
        self.receive_prefix = receive_prefix
        self.max_message_size = int(os.getenv('VK_MAX_MESSAGE_SIZE', '3000'))

        # Initialize VK API
        self.vk_session = vk_api.vk_api.VkApiGroup(token=self.token)
        self.longpoll = VkBotLongPoll(self.vk_session, self.group_id)
        self.vk = self.vk_session.get_api()

        self.process_message_callback = None

    def set_process_message_callback(self, callback):
        """Set callback function to handle incoming messages"""
        self.process_message_callback = callback

    def send_message(self, data: bytes):
        """Send message via VK"""
        assert len(data) <= self.max_message_size, f'attempt to send too big message: {len(data)} > {self.max_message_size}'
        encoded = base64.b64encode(data).decode()
        self.vk.messages.send(
            peer_id=self.chat_id,
            random_id=random.getrandbits(63),
            message=self.send_prefix + encoded
        )

    def process_message(self, text: str):
        """Process incoming message"""
        if not text:
            return
        if text[0] == self.receive_prefix:
            try:
                decoded = base64.b64decode(text[1:].encode())
                if self.process_message_callback:
                    self.process_message_callback(decoded)
            except Exception as e:
                print(f"Error processing message: {e}")

    def run(self):
        """Run the transport loop"""
        while True:
            try:
                for event in self.longpoll.listen():
                    if event.type == VkBotEventType.MESSAGE_NEW:
                        text: str = event.obj['message']['text']
                        print(f'{"[client]" if self.is_client else "[server]"} get message "{text[:50]}..."')
                        self.process_message(text)
            except Exception as err:
                print(f"Error in VK transport: {err}")
                time.sleep(0.1)
