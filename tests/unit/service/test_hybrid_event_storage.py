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

import sqlite3
from contextlib import closing
from logging import getLogger
from os import path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep
from unittest import TestCase
from unittest.mock import call, patch

from thingsboard_gateway.storage.hybrid.hybrid_event_storage import HybridEventStorage
from thingsboard_gateway.storage.sqlite.database_connector import DatabaseConnector
from thingsboard_gateway.storage.sqlite.sqlite_event_storage import SQLiteEventStorage

LOG = getLogger("TEST")
LOG.trace = LOG.debug


class TestHybridEventStorage(TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.connected = True
        self.stop_event = Event()
        self.storages = []

    def tearDown(self):
        self.stop_event.set()
        for storage in self.storages:
            storage.stop()
        self.directory.cleanup()

    def new_storage(self, **config):
        storage_config = {
            "type": "hybrid",
            "data_file_path": self.directory.name + "/",
            "max_records_count": 100,
            "read_records_count": 5,
            "max_read_records_count": 5,
        }
        storage_config.update(config)
        storage = HybridEventStorage(storage_config, LOG, self.stop_event, is_connected=lambda: self.connected)
        self.storages.append(storage)
        return storage

    def hold_writes(self):
        """SQLite's writer takes its next batch off the queue, sets `holding`, and writes it on `release`."""
        holding, release = Event(), Event()
        write = DatabaseConnector.execute_many_write

        def held_write(connector, *args):
            holding.set()
            release.wait(5)
            return write(connector, *args)

        patcher = patch.object(DatabaseConnector, "execute_many_write", held_write)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(release.set)
        return holding, release

    def connect_to_disk(self):
        return closing(sqlite3.connect(path.join(self.directory.name, "data.db")))

    def rows_on_disk(self):
        with self.connect_to_disk() as connection:
            return connection.execute("SELECT COUNT(*) FROM messages").fetchone()[0]

    def wait_for_rows_on_disk(self, count, timeout=5):
        deadline = monotonic() + timeout
        while self.rows_on_disk() != count and monotonic() < deadline:
            sleep(0.05)
        self.assertEqual(self.rows_on_disk(), count)

    @staticmethod
    def read_all(storage):
        events = []
        while pack := list(storage.get_event_pack()):
            events.extend(pack)
            storage.event_pack_processing_done()
        return events

    @staticmethod
    def events(first, last):
        return [str(number) for number in range(first, last + 1)]

    def test_connected_events_stay_in_memory(self):
        storage = self.new_storage()
        # SQLite commits its table and TTL cleanup on start; only commits after that count.
        sleep(1)
        with self.connect_to_disk() as connection:
            version = connection.execute("PRAGMA data_version").fetchone()[0]
            for event in self.events(0, 11):
                self.assertTrue(storage.put(event))
            sleep(0.5)

            self.assertEqual(connection.execute("PRAGMA data_version").fetchone()[0], version)
        self.assertEqual(self.read_all(storage), self.events(0, 11))

    def test_disconnected_events_go_to_disk_and_are_read_first(self):
        storage = self.new_storage()
        self.connected = False
        for event in self.events(0, 9):
            storage.put(event)
        self.wait_for_rows_on_disk(10)

        self.connected = True
        for event in self.events(10, 12):
            storage.put(event)

        self.assertEqual(self.read_all(storage), self.events(0, 12))
        self.assertEqual(self.rows_on_disk(), 0)

    def test_read_waits_for_events_still_being_written(self):
        storage = self.new_storage()
        holding, release = self.hold_writes()
        self.connected = False
        for event in self.events(0, 2):
            storage.put(event)
        self.assertTrue(holding.wait(5))

        self.connected = True
        for event in self.events(3, 4):
            storage.put(event)
        self.assertEqual(storage.get_event_pack(), [])

        release.set()
        self.wait_for_rows_on_disk(3)
        self.assertEqual(self.read_all(storage), self.events(0, 4))

    def test_empty_disk_read_with_rows_left_does_not_serve_memory(self):
        storage = self.new_storage()
        self.connected = False
        for event in self.events(0, 2):
            storage.put(event)
        self.wait_for_rows_on_disk(3)

        self.connected = True
        for event in self.events(3, 4):
            storage.put(event)
        # SQLite returns an empty pack on the read that switches database files, and on a read error.
        with patch.object(SQLiteEventStorage, "get_event_pack", return_value=[]):
            self.assertEqual(storage.get_event_pack(), [])

        self.assertEqual(self.read_all(storage), self.events(0, 4))

    def test_failed_disk_count_does_not_serve_memory(self):
        storage = self.new_storage()
        for event in self.events(0, 4):
            storage.put(event)
        # SQLite counts -1 when the count query of its only database file fails.
        with patch.object(SQLiteEventStorage, "len", return_value=-1):
            self.assertEqual(storage.get_event_pack(), [])

        self.assertEqual(self.read_all(storage), self.events(0, 4))

    def test_disconnect_moves_memory_to_disk_and_survives_restart(self):
        storage = self.new_storage()
        for event in self.events(0, 9):
            storage.put(event)
        self.assertEqual(storage.get_event_pack(), self.events(0, 4))

        self.connected = False
        self.wait_for_rows_on_disk(10)
        storage.stop()

        self.connected = True
        self.assertEqual(self.read_all(self.new_storage()), self.events(0, 9))

    def test_disconnected_put_moves_memory_to_disk_first(self):
        storage = self.new_storage()
        for event in self.events(0, 4):
            storage.put(event)

        self.connected = False
        storage.put("5")
        self.wait_for_rows_on_disk(6)

        self.connected = True
        self.assertEqual(self.read_all(storage), self.events(0, 5))

    def test_full_memory_moves_to_disk_instead_of_dropping(self):
        storage = self.new_storage(max_records_count=5)
        for event in self.events(0, 4):
            storage.put(event)
        self.assertEqual(storage.get_event_pack(), self.events(0, 4))
        for event in self.events(5, 11):
            self.assertTrue(storage.put(event))
        self.wait_for_rows_on_disk(11)

        self.assertEqual(self.read_all(storage), self.events(0, 11))

    def test_pack_being_sent_stays_ahead_of_newer_events(self):
        storage = self.new_storage(max_records_count=5)
        for event in self.events(0, 4):
            storage.put(event)
        self.assertEqual(storage.get_event_pack(), self.events(0, 4))
        for event in self.events(5, 10):
            storage.put(event)

        self.connected = False
        self.wait_for_rows_on_disk(11)

        self.connected = True
        self.assertEqual(self.read_all(storage), self.events(0, 10))

    def test_events_the_disk_refuses_stay_in_memory(self):
        storage = self.new_storage()
        for event in self.events(0, 4):
            storage.put(event)

        self.connected = False
        with patch.object(SQLiteEventStorage, "put", side_effect=lambda event: event != "0") as put:
            self.assertFalse(storage.put("5"))
            self.assertNotIn(call("5"), put.call_args_list)
            self.assertEqual(storage.len(), 5)
            self.connected = True

        self.assertEqual(self.read_all(storage), self.events(0, 4))

    def test_stop_waits_until_memory_is_on_disk(self):
        storage = self.new_storage()
        for event in self.events(0, 9):
            storage.put(event)
        self.assertEqual(storage.get_event_pack(), self.events(0, 4))

        holding, release = self.hold_writes()
        stopping = Thread(target=storage.stop)
        stopping.start()
        self.assertTrue(holding.wait(5))
        sleep(0.2)
        self.assertTrue(stopping.is_alive())
        release.set()
        stopping.join(5)

        self.assertEqual(self.rows_on_disk(), 10)
        self.assertFalse(storage.put("10"))
        self.assertEqual(self.read_all(self.new_storage()), self.events(0, 9))

    def test_disk_pack_is_deleted_only_when_done(self):
        storage = self.new_storage()
        self.connected = False
        for event in self.events(0, 4):
            storage.put(event)
        self.wait_for_rows_on_disk(5)

        self.connected = True
        self.assertEqual(storage.get_event_pack(), self.events(0, 4))
        self.assertEqual(storage.get_event_pack(), self.events(0, 4))
        self.assertEqual(self.rows_on_disk(), 5)
        storage.event_pack_processing_done()
        self.assertEqual(self.rows_on_disk(), 0)
        self.assertEqual(storage.get_event_pack(), [])
