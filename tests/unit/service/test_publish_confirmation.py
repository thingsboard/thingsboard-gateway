# Copyright 2026. ThingsBoard
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

import logging
from concurrent.futures import ThreadPoolExecutor
from queue import SimpleQueue
from threading import Event
from unittest import TestCase
from unittest.mock import Mock, patch

from paho.mqtt.client import MQTTMessageInfo, MQTT_ERR_NO_CONN
from tb_device_mqtt import TBPublishInfo
from thingsboard_gateway.gateway import tb_client, tb_gateway_service as service
from thingsboard_gateway.storage.memory.memory_event_storage import MemoryEventStorage


class TestPublishConfirmation(TestCase):
    def setUp(self):
        logger = logging.getLogger(__name__)
        self.log_patch = patch.object(service, 'log', logger)
        self.log_patch.start()
        self.addCleanup(self.log_patch.stop)

    @staticmethod
    def message(mid=1, acknowledged=False):
        info = MQTTMessageInfo(mid)
        if acknowledged:
            info._set_as_published()
        return info

    def confirm(self, message):
        return service.TBGatewayService._TBGatewayService__process_published_event(TBPublishInfo(message))

    def test_successful_publish_call_is_not_a_broker_acknowledgement(self):
        info = self.message()
        self.assertEqual(info.rc, TBPublishInfo.TB_ERR_SUCCESS)
        self.assertFalse(self.confirm(info))

    def test_acknowledged_message_is_confirmed(self):
        self.assertTrue(self.confirm(self.message(acknowledged=True)))

    def test_every_split_message_must_be_acknowledged(self):
        messages = [self.message(1, True), self.message(2)]
        self.assertFalse(self.confirm(messages))
        messages[1]._set_as_published()
        self.assertTrue(self.confirm(messages))

    def test_failed_publish_is_not_confirmed(self):
        info = self.message()
        info.rc = MQTT_ERR_NO_CONN
        self.assertFalse(self.confirm(info))

    def gateway_with_stored_event(self, event, acknowledged=False):
        gateway = service.TBGatewayService.__new__(service.TBGatewayService)
        gateway.stopped = False
        gateway.stop_event = Event()
        gateway.name = 'test-gateway'
        gateway.quality_of_service = 1
        gateway._published_events = SimpleQueue()
        gateway._TBGatewayService__remote_configurator = None
        gateway._TBGatewayService__rpc_reply_sent = False
        gateway._TBGatewayService__latency_debug_mode = False
        gateway._TBGatewayService__renamed_devices = {}
        gateway.tb_client = self.connected_client(acknowledged=acknowledged)
        gateway._event_storage = MemoryEventStorage({}, logging.getLogger(__name__), gateway.stop_event)
        self.assertTrue(gateway._event_storage.put(event))
        return gateway

    def connected_client(self, acknowledged=False, fail_on_puback_error=False):
        client = Mock(fail_on_puback_error=fail_on_puback_error)
        client.is_connected.return_value = True
        client.client.quality_of_service = 1
        client.client.gw_send_telemetry.return_value = TBPublishInfo(self.message(acknowledged=acknowledged))
        return client

    def check_storage(self, acknowledged):
        event = '{"deviceName":"meter","telemetry":[{"ts":1,"values":{"voltage":24}}]}'
        gateway = self.gateway_with_stored_event(event, acknowledged)
        handle = gateway._TBGatewayService__handle_published_events

        def finish_iteration():
            try:
                return handle()
            finally:
                gateway.stopped = True

        with ThreadPoolExecutor(max_workers=1) as executor:
            gateway._TBGatewayService__messages_confirmation_executor = executor
            with patch.object(gateway, '_TBGatewayService__handle_published_events', finish_iteration):
                gateway._TBGatewayService__read_data_from_storage()
        gateway.tb_client.client.gw_send_telemetry.assert_called_once()
        self.assertEqual(gateway._event_storage.get_event_pack(), [] if acknowledged else [event])

    def test_storage_retains_unacknowledged_telemetry(self):
        self.check_storage(False)

    def test_storage_releases_acknowledged_telemetry(self):
        self.check_storage(True)

    def test_failed_pack_is_resent_after_a_pause_only_with_the_option_on(self):
        event = '{"deviceName":"meter","telemetry":[{"ts":1,"values":{"voltage":24}}]}'
        gateway = self.gateway_with_stored_event(event)
        gateway.stop_event = Mock()
        # Remote configuration can replace the client while the send loop is running.
        clients = [self.connected_client(fail_on_puback_error=enabled) for enabled in (False, True, False)]
        pauses_before_attempt = []

        def fail():
            pauses_before_attempt.append(gateway.stop_event.wait.call_count)
            gateway.tb_client = clients[len(pauses_before_attempt) - 1]
            gateway.stopped = len(pauses_before_attempt) == len(clients)
            return False

        with patch.object(gateway, '_TBGatewayService__handle_published_events', fail):
            gateway._TBGatewayService__read_data_from_storage()

        self.assertEqual(pauses_before_attempt, [0, 0, 1])
        gateway.stop_event.wait.assert_called_once_with(1)
        self.assertEqual(gateway._event_storage.get_event_pack(), [event])

    def test_refusal_option_reaches_the_mqtt_client_only_as_a_boolean(self):
        for option, expected, warnings in (({}, False, 0), ({'failOnPubackError': False}, False, 0),
                                           ({'failOnPubackError': True}, True, 0),
                                           ({'failOnPubackError': 'true'}, False, 1),
                                           ({'failOnPubackError': 1}, False, 1),
                                           ({'failOnPubackError': None}, False, 1)):
            config = {'host': '127.0.0.1', 'security': {'accessToken': 'token'}, 'rateLimits': '10:1', **option}
            logger = Mock()
            with self.subTest(option=option), \
                    patch.object(tb_client, 'TBGatewayMqttClient', autospec=True) as mqtt_client, \
                    patch.object(tb_client.TBClient, 'start'):
                mqtt_client.return_value._client = Mock()
                client = tb_client.TBClient(config, '', logger)
                passed = mqtt_client.call_args.kwargs
                self.assertIs(passed['fail_on_puback_error'], expected)
                self.assertIn('10:1', passed.values())
                self.assertIs(client.fail_on_puback_error, expected)
                self.assertEqual(logger.warning.call_count, warnings)

    def test_confirmation_waits_for_a_real_loopback_puback(self):
        import socket
        from threading import Thread
        from paho.mqtt.client import Client, CallbackAPIVersion, MQTTv311

        connected, received, acknowledge = Event(), Event(), Event()
        failures = []

        def packet(stream):
            kind = stream.read(1)
            length, multiplier = 0, 1
            while True:
                byte = stream.read(1)[0]
                length += (byte & 127) * multiplier
                if not byte & 128:
                    break
                multiplier *= 128
            return kind[0], stream.read(length)

        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)

            def broker():
                try:
                    conn, _ = listener.accept()
                    with conn, conn.makefile('rb') as stream:
                        conn.settimeout(5)
                        self.assertEqual(packet(stream)[0], 0x10)
                        conn.sendall(b'\x20\x02\x00\x00')
                        kind, body = packet(stream)
                        self.assertEqual(kind, 0x32)  # QoS 1 PUBLISH
                        topic_length = int.from_bytes(body[:2], 'big')
                        mid = body[2 + topic_length:4 + topic_length]
                        received.set()
                        if not acknowledge.wait(5):
                            raise TimeoutError('test did not release PUBACK')
                        conn.sendall(b'\x40\x02' + mid)
                        packet(stream)  # DISCONNECT, after the client observes PUBACK
                except Exception as err:
                    failures.append(err)

            worker = Thread(target=broker, daemon=True)
            worker.start()
            client = Client(CallbackAPIVersion.VERSION2, protocol=MQTTv311)
            client.on_connect = lambda *_: connected.set()
            try:
                client.connect('127.0.0.1', listener.getsockname()[1])
                client.loop_start()
                self.assertTrue(connected.wait(3))
                info = client.publish('v1/gateway/telemetry', '{"meter":[{"voltage":24}]}', qos=1)
                self.assertTrue(received.wait(3))
                self.assertFalse(info.is_published())
                self.assertFalse(self.confirm(info))
                acknowledge.set()
                info.wait_for_publish(timeout=3)
                self.assertTrue(info.is_published())
                self.assertTrue(self.confirm(info))
            finally:
                acknowledge.set()
                client.disconnect()
                client.loop_stop()
                worker.join(6)
            self.assertFalse(worker.is_alive())
            self.assertEqual(failures, [])
