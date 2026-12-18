import json
import sys
import types
import unittest
from unittest import mock

sys.path.insert(0, str(__import__('pathlib').Path(__file__).resolve().parents[1]))
import bus
import message_publisher


class MessagePublisherTests(unittest.TestCase):
    def setUp(self):
        self.channel = mock.Mock()
        self.channel.basic_publish.return_value = None
        self.connection = mock.Mock(is_open=True)
        self.connection.channel.return_value = self.channel
        self.params = types.SimpleNamespace()
        self.pika = types.SimpleNamespace(
            PlainCredentials=mock.Mock(return_value='private-credentials'),
            ConnectionParameters=mock.Mock(return_value=self.params),
            BlockingConnection=mock.Mock(return_value=self.connection),
            BasicProperties=lambda **kwargs: types.SimpleNamespace(**kwargs),
        )
        self.message = {
            'version': 1,
            'message_id': '12345678-1234-5678-1234-567812345678',
            'correlation_id': '12345678-1234-5678-1234-567812345678',
            'sender': 'alice', 'recipient': 'bob', 'kind': 'request',
            'text': 'hello', 'timestamp': '2026-12-17T00:00:00+00:00',
        }

    def test_publish_uses_only_local_gateway_identity_and_confirms_route(self):
        with mock.patch.object(message_publisher.PikaMessagePublisher, '_pika', return_value=self.pika):
            publisher = message_publisher.PikaMessagePublisher('gateway-secret')
            self.assertTrue(publisher.publish(self.message))
        self.pika.PlainCredentials.assert_called_once_with(bus.HTTP_GATEWAY_USER, 'gateway-secret')
        params = self.pika.ConnectionParameters.call_args.kwargs
        self.assertEqual((params['host'], params['port'], params['virtual_host']),
                         ('127.0.0.1', 5672, 'hermes'))
        self.assertEqual(params['credentials'], 'private-credentials')
        self.channel.confirm_delivery.assert_called_once_with()
        publish = self.channel.basic_publish.call_args.kwargs
        self.assertEqual((publish['exchange'], publish['routing_key'], publish['mandatory']),
                         ('agents.messages', 'agent.bob', True))
        self.assertEqual(json.loads(publish['body']), self.message)
        self.assertEqual(publish['properties'].user_id, bus.HTTP_GATEWAY_USER)
        self.assertEqual(publish['properties'].app_id, 'alice')
        self.assertEqual(publish['properties'].delivery_mode, 2)
        self.connection.close.assert_called_once_with()

    def test_broker_nack_fails_and_closes_connection(self):
        class NackError(Exception):
            pass

        self.channel.basic_publish.side_effect = NackError('broker rejected publish')
        with mock.patch.object(message_publisher.PikaMessagePublisher, '_pika', return_value=self.pika):
            publisher = message_publisher.PikaMessagePublisher('gateway-secret')
            with self.assertRaises(NackError):
                publisher.publish(self.message)

        self.connection.close.assert_called_once_with()

    def test_oversized_serialized_message_never_connects(self):
        with mock.patch.object(message_publisher.PikaMessagePublisher, '_pika', return_value=self.pika):
            publisher = message_publisher.PikaMessagePublisher('gateway-secret')
            with self.assertRaises(message_publisher.MessagePublishError):
                publisher.publish(dict(self.message, text='x' * (256 * 1024)))

        self.pika.BlockingConnection.assert_not_called()


if __name__ == '__main__':
    unittest.main()
