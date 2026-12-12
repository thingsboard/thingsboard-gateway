# Copyright 2026. ThingsBoard
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

import logging
from queue import SimpleQueue
from threading import Event
from time import monotonic, sleep, time
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from thingsboard_gateway.gateway.entities.converted_data import ConvertedData
from thingsboard_gateway.gateway.entities.datapoint_key import DatapointKey
from thingsboard_gateway.gateway.entities.report_strategy_config import ReportStrategyConfig
from thingsboard_gateway.gateway.entities.telemetry_entry import TelemetryEntry
from thingsboard_gateway.gateway.report_strategy import report_strategy_service

CONNECTOR_NAME = "connector"
CONNECTOR_ID = "connector-id"
DEVICE_NAME = "device"
REPORT_PERIOD_MS = 300


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now

    def advance(self, ms):
        self.now += ms / 1000


class TestReportStrategyResendTimestamp(TestCase):
    def setUp(self):
        self.clock = FakeClock()
        clock_patch = patch.object(report_strategy_service, "monotonic", self.clock)
        clock_patch.start()
        self.addCleanup(clock_patch.stop)
        self.gateway = SimpleNamespace(stop_event=Event())
        self.queue = SimpleQueue()
        self.service = report_strategy_service.ReportStrategyService({}, self.gateway, self.queue,
                                                                     logging.getLogger(__name__))
        self.addCleanup(self.stop_service)
        self.first_read_ts = int(time() * 1000) - 60000

    def stop_service(self):
        self.service.stop_event.set()
        self.gateway.stop_event.set()
        self.service._report_strategy_data_cache.stop()

    def use_strategy(self, strategy, report_period=REPORT_PERIOD_MS, ttl=60):
        self.service.register_connector_report_strategy(
            CONNECTOR_NAME, CONNECTOR_ID,
            ReportStrategyConfig({"type": strategy, "reportPeriod": report_period, "ttl": ttl}))

    def read(self, value, ts):
        data = ConvertedData(DEVICE_NAME)
        data.add_to_telemetry(TelemetryEntry({DatapointKey("temperature"): value}, ts))
        self.service.filter_data_and_send(data, CONNECTOR_NAME, CONNECTOR_ID)

    def sent(self, timeout=3):
        _, _, data = self.queue.get(timeout=timeout)
        self.assertEqual(len(data.telemetry), 1)
        entry = data.telemetry[0]
        return entry.ts, entry.to_dict()["values"]

    def assert_nothing_sent(self):
        self.assertTrue(self.queue.empty(), "a read was sent that the strategy should have held")

    def resend(self):
        self.clock.advance(REPORT_PERIOD_MS)
        return self.sent()

    def test_resend_of_a_still_value_carries_its_latest_read(self):
        self.use_strategy("ON_REPORT_PERIOD")
        self.read(21.5, self.first_read_ts)
        self.assertEqual(self.sent(), (self.first_read_ts, {"temperature": 21.5}))

        latest_read_ts = self.first_read_ts + 1000
        self.read(21.5, latest_read_ts)
        self.assert_nothing_sent()

        self.assertEqual(self.resend(), (latest_read_ts, {"temperature": 21.5}))

    def test_resend_after_reads_stop_keeps_the_last_read(self):
        self.use_strategy("ON_REPORT_PERIOD")
        self.read(21.5, self.first_read_ts)
        self.sent()

        self.assertEqual(self.resend(), (self.first_read_ts, {"temperature": 21.5}))
        self.assertEqual(self.resend(), (self.first_read_ts, {"temperature": 21.5}))

    def test_resend_after_a_change_carries_the_latest_read(self):
        self.use_strategy("ON_CHANGE_OR_REPORT_PERIOD")
        self.read(21.5, self.first_read_ts)
        self.sent()

        change_ts = self.first_read_ts + 1000
        self.read(22.0, change_ts)
        self.assertEqual(self.sent(), (change_ts, {"temperature": 22.0}))

        latest_read_ts = change_ts + 1000
        self.read(22.0, latest_read_ts)
        self.assert_nothing_sent()

        self.assertEqual(self.resend(), (latest_read_ts, {"temperature": 22.0}))

    def test_reading_a_still_value_does_not_extend_its_ttl(self):
        # The cache's clock ticks once a second, so a ttl of 2 s outlives a tick and only a change refreshes it.
        self.use_strategy("ON_REPORT_PERIOD", report_period=3600000, ttl=2)
        self.read(21.5, self.first_read_ts)
        self.sent()

        deadline = monotonic() + 6
        read_ts = self.first_read_ts
        while self.queue.empty() and monotonic() < deadline:
            sleep(0.1)
            read_ts += 100
            self.read(21.5, read_ts)
        self.assertFalse(self.queue.empty(), "an unchanged key was still cached after its ttl, so reads extended it")
        self.assertEqual(self.sent(), (read_ts, {"temperature": 21.5}))
