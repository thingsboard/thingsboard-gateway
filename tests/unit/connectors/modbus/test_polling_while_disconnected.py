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

import asyncio
import logging
from queue import Queue
from threading import Thread
from unittest import TestCase
from unittest.mock import AsyncMock, Mock, patch

from pymodbus.exceptions import ModbusIOException
from tb_gateway_mqtt import TBGatewayMqttClient

from thingsboard_gateway.connectors.modbus.modbus_connector import AsyncModbusConnector
from thingsboard_gateway.gateway import tb_gateway_service as service


class TestModbusPollingWhilePlatformDisconnected(TestCase):
    def setUp(self):
        log_patch = patch.object(service, 'log', logging.getLogger(__name__))
        log_patch.start()
        self.addCleanup(log_patch.stop)

        # A client that never connected; stopping it on cleanup releases a thread left waiting on it.
        client = TBGatewayMqttClient('localhost', 1883, 'token')
        self.addCleanup(setattr, client, 'stopped', True)
        gateway = service.TBGatewayService.__new__(service.TBGatewayService)
        gateway.tb_client = Mock(client=client, is_connected=client.is_connected)
        gateway._TBGatewayService__connected_devices = {'meter': {}}
        gateway._TBGatewayService__renamed_devices = {}
        gateway._TBGatewayService__saved_devices = {'meter': {}}
        gateway._TBGatewayService__added_devices = {'meter': {}}
        gateway._TBGatewayService__devices_shared_attributes = {}
        gateway._TBGatewayService__save_persistent_devices = Mock()
        self.gateway = gateway

        connector = AsyncModbusConnector.__new__(AsyncModbusConnector)
        connector._AsyncModbusConnector__log = logging.getLogger(__name__)
        connector._AsyncModbusConnector__gateway = gateway
        connector._AsyncModbusConnector__data_to_convert = Queue(-1)
        self.connector = connector

        slave = Mock(device_name='meter')
        slave.connect = AsyncMock(return_value=True)
        slave.read = AsyncMock(side_effect=[ModbusIOException('no response'), 42])
        slave.master.connected.return_value = True
        slave.uplink_converter_config.attributes = []
        slave.uplink_converter_config.telemetry = [{'tag': 'power', 'functionCode': 3, 'address': 0,
                                                    'objectsCount': 1}]
        self.slave = slave

    def test_polling_goes_on_after_a_read_error_while_disconnected_from_platform(self):
        poll = self.connector._AsyncModbusConnector__poll_device

        async def poll_twice():
            await poll(self.slave)
            await poll(self.slave)

        errors = []

        def run():
            try:
                asyncio.run(poll_twice())
            except BaseException as e:
                errors.append(e)

        worker = Thread(target=run, daemon=True)
        worker.start()
        worker.join(timeout=2)

        self.assertFalse(worker.is_alive(), 'the polling loop waited for the platform connection')
        self.assertEqual(errors, [])
        self.assertNotIn('meter', self.gateway.get_devices())
        self.assertEqual(self.connector._AsyncModbusConnector__data_to_convert.get_nowait(),
                         (self.slave, {'telemetry': {'power': [42]}, 'attributes': {}}))
