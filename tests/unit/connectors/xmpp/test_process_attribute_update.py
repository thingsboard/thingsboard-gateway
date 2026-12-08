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

from unittest.mock import MagicMock

from tests.unit.BaseUnitTest import BaseUnitTest
from thingsboard_gateway.connectors.xmpp.xmpp_connector import XMPPConnector
from thingsboard_gateway.connectors.xmpp.device import Device

DEVICE_NAME = 'XMPP_DEVICE_1'
DEVICE_JID = 'device@localhost'

VALUE_EXPRESSION = '{"${attributeKey}":"${attributeValue}"}'


class TestProcessAttributeUpdate(BaseUnitTest):

    def setUp(self):
        super().setUp()
        self.connector = XMPPConnector.__new__(XMPPConnector)
        self.connector._XMPPConnector__log = MagicMock()
        self.connector._connected = True
        self.connector._available_device = {DEVICE_NAME: DEVICE_JID}
        self.connector._devices = {
            DEVICE_JID: Device(
                jid=DEVICE_JID,
                device_name_expression='',
                device_type_expression='',
                attributes=[],
                timeseries=[],
                attribute_updates=[
                    {'attributeOnThingsBoard': 'shared', 'valueExpression': VALUE_EXPRESSION},
                ],
                server_side_rpc=[]
            )
        }
        self.connector._send_message = MagicMock()

    @staticmethod
    def make_content(data):
        return {'device': DEVICE_NAME, 'data': data}

    def test_string_attribute_is_sent(self):
        self.connector.on_attributes_update(self.make_content({'shared': 'bar'}))

        self.connector._send_message.assert_called_once_with(DEVICE_JID, '{"shared":"bar"}')

    def test_integer_attribute_is_sent_without_raising(self):
        self.connector.on_attributes_update(self.make_content({'shared': 42}))

        self.connector._send_message.assert_called_once_with(DEVICE_JID, '{"shared":"42"}')

    def test_boolean_attribute_is_sent_without_raising(self):
        self.connector.on_attributes_update(self.make_content({'shared': True}))

        self.connector._send_message.assert_called_once_with(DEVICE_JID, '{"shared":"True"}')

    def test_unknown_device_does_not_raise_and_skips_sending(self):
        content = {'device': 'UNKNOWN_DEVICE', 'data': {'shared': 'bar'}}

        self.connector.on_attributes_update(content)

        self.connector._send_message.assert_not_called()

    def test_unmatched_attribute_key_is_logged_and_skipped(self):
        self.connector.on_attributes_update(self.make_content({'foo': 'bar'}))

        self.connector._send_message.assert_not_called()
        self.connector._XMPPConnector__log.debug.assert_any_call(
            'No attribute update configuration found for key %s', 'foo')
