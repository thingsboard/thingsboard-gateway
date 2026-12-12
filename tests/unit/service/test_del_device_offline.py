# Copyright 2026. ThingsBoard
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

import logging
from threading import Thread
from unittest import TestCase
from unittest.mock import Mock, patch

from tb_gateway_mqtt import TBGatewayMqttClient
from thingsboard_gateway.gateway import tb_gateway_service as service


class TestDelDeviceWhileDisconnected(TestCase):
    def setUp(self):
        log_patch = patch.object(service, 'log', logging.getLogger(__name__))
        log_patch.start()
        self.addCleanup(log_patch.stop)
        gateway = service.TBGatewayService.__new__(service.TBGatewayService)
        gateway._TBGatewayService__connected_devices = {'meter': {}}
        gateway._TBGatewayService__renamed_devices = {}
        gateway._TBGatewayService__saved_devices = {'meter': {}}
        gateway._TBGatewayService__added_devices = {'meter': {}}
        gateway._TBGatewayService__devices_shared_attributes = {}
        gateway._TBGatewayService__save_persistent_devices = Mock()
        self.gateway = gateway

    def test_del_device_returns_while_disconnected_from_platform(self):
        # A client that never connected; stopping it on cleanup releases a thread left waiting on it.
        client = TBGatewayMqttClient('localhost', 1883, 'token')
        self.addCleanup(setattr, client, 'stopped', True)
        self.gateway.tb_client = Mock(client=client)
        errors = []

        def run():
            try:
                self.gateway.del_device('meter')
            except BaseException as e:
                errors.append(e)

        worker = Thread(target=run, daemon=True)
        worker.start()
        worker.join(timeout=2)

        self.assertFalse(worker.is_alive(), 'del_device waited for the platform connection')
        self.assertEqual(errors, [])
        self.assertNotIn('meter', self.gateway._TBGatewayService__connected_devices)
        self.assertNotIn('meter', self.gateway._TBGatewayService__saved_devices)

    def test_del_device_tells_platform_while_connected(self):
        self.gateway.tb_client = Mock()
        self.gateway.tb_client.client.is_connected.return_value = True

        self.gateway.del_device('meter')

        self.gateway.tb_client.client.gw_disconnect_device.assert_called_once_with('meter')
