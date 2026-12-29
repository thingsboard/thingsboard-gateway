#     Copyright 2026. ThingsBoard
#
#     Licensed under the Apache License, Version 2.0 (the "License");
#     you may not use this file except in compliance with the License.
#     You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#     Unless required by applicable law or agreed to in writing, software
#     distributed under the License is distributed on an "AS IS" BASIS,
#     WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#     See the License for the specific language governing permissions and
#     limitations under the License.

from os import path
from queue import Queue
from unittest.mock import MagicMock, patch

from tests.unit.connectors.mqtt.mqtt_base_test import MqttBaseTest
from thingsboard_gateway.tb_utility.tb_utility import TBUtility

OVERLAP_CASES = [
    ('sensor/data/#', 'sensor/data'),
    ('sensor/data/#', 'sensor/data/SN-001/response/1'),
    ('sensor/+/response', 'sensor//response'),
    ('sensor/+/response', 'sensor/SN-001/response'),
    ('sensor/response', 'sensor/response'),
    ('other/#', 'sensor/SN-001/response/1'),
]


class MqttRpcResponseDispatchTest(MqttBaseTest):
    def setUp(self):
        super().setUp()
        self.connector._on_message_queue = Queue()
        self.connector._MqttConnector__rpc_requests_in_progress = {}
        self.connector._MqttConnector__mapping_sub_topics = {}
        self.connector._MqttConnector__connect_requests_sub_topics = {}
        self.connector._MqttConnector__disconnect_requests_sub_topics = {}
        self.connector._MqttConnector__attribute_requests_sub_topics = {}
        self.connector._MqttConnector__gateway.add_device = MagicMock()
        self.connector.put_data_to_convert = MagicMock(return_value=True)

    def _map(self, topic_filter):
        self.connector._MqttConnector__mapping_sub_topics = {TBUtility.topic_to_regex(topic_filter): [MagicMock()]}

    def _wait_for_response(self, topic):
        response_queue = Queue(maxsize=1)
        self.connector._MqttConnector__rpc_requests_in_progress[topic] = response_queue
        return response_queue

    def _dispatch(self, *messages):
        for topic, payload in messages:
            message = MagicMock()
            message.topic = topic
            message.payload = payload
            message.properties = []
            message.qos = 0
            self.connector._on_message_queue.put((self.connector._client, None, message))

        def stop(_):
            self.connector._MqttConnector__stopped = True

        self.connector._MqttConnector__stopped = False
        with patch('thingsboard_gateway.connectors.mqtt.mqtt_connector.sleep', side_effect=stop):
            self.connector._process_on_message()

    def test_pending_rpc_response_is_not_taken_by_overlapping_mapping(self):
        for topic_filter, response_topic in OVERLAP_CASES:
            with self.subTest(topic_filter=topic_filter, response_topic=response_topic):
                self.connector.put_data_to_convert.reset_mock()
                self.connector._MqttConnector__rpc_requests_in_progress = {}
                self._map(topic_filter)
                response_queue = self._wait_for_response(response_topic)

                self._dispatch((response_topic, b'{"answer": "ok"}'))

                self.assertEqual(list(response_queue.queue), ['{"answer": "ok"}'])
                self.connector.put_data_to_convert.assert_not_called()
                self.assertEqual(self.connector._MqttConnector__rpc_requests_in_progress, {})

    def test_next_message_on_response_topic_goes_to_mapping(self):
        self._map('sensor/data/#')
        response_queue = self._wait_for_response('sensor/data')

        self._dispatch(('sensor/data', b'{"answer": "ok"}'), ('sensor/data', b'{"temperature": 21}'))

        self.assertEqual(list(response_queue.queue), ['{"answer": "ok"}'])
        self.connector.put_data_to_convert.assert_called_once()
        _, message, payload = self.connector.put_data_to_convert.call_args.args
        self.assertEqual(message.topic, 'sensor/data')
        self.assertEqual(payload, b'{"temperature": 21}')

    def test_message_without_pending_rpc_goes_to_mapping(self):
        self._map('sensor/data/#')

        self._dispatch(('sensor/data', b'{"temperature": 21}'))

        self.connector.put_data_to_convert.assert_called_once()

    def test_pending_rpc_response_is_not_treated_as_connect_request(self):
        connect_request = self.convert_json(
            path.join(self.CONFIG_PATH, 'connect_requests/on_connect_mqtt_config_topic_device_section.json'))
        self.connector._MqttConnector__connect_requests_sub_topics = {
            TBUtility.topic_to_regex(connect_request['topicFilter']): connect_request
        }
        response_queue = self._wait_for_response('sensor/SN-001/connect')

        self._dispatch(('sensor/SN-001/connect', b'{"answer": "ok"}'))

        self.assertEqual(list(response_queue.queue), ['{"answer": "ok"}'])
        self.connector._MqttConnector__gateway.add_device.assert_not_called()
