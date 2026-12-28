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

from collections import deque
from logging import getLogger
from threading import Event, Lock, Thread
from time import monotonic, sleep

from thingsboard_gateway.storage.event_storage import EventStorage
from thingsboard_gateway.storage.sqlite.sqlite_event_storage import SQLiteEventStorage


class HybridEventStorage(EventStorage):
    """
    Keeps events in memory while the platform is connected and in SQLite while it is not, so a
    connected gateway does not write each event to disk. Everything on disk is older than
    everything queued in memory, so the disk tier is read first.
    """

    STOP_FLUSH_TIMEOUT = 5

    def __init__(self, config, logger, main_stop_event, *, is_connected):
        super().__init__(config, logger, main_stop_event)
        self.__log = logger
        self.__is_connected = is_connected
        self.__queue = deque()
        self.__max_records_count = config.get("max_records_count", 10000)
        self.__read_records_count = config.get("read_records_count", 1000)
        self.__memory_pack = []
        self.__serving_disk = False
        # True until SQLite counts zero events (it counts -1 for each file whose count fails); a previous run may
        # have left events there.
        self.__disk_may_hold_events = True
        self.__disk = SQLiteEventStorage(config, logger, main_stop_event)
        self.__lock = Lock()
        self.__stopped = Event()
        Thread(target=self.__spill_while_disconnected, name="Hybrid storage spill", daemon=True).start()

    def put(self, event):
        with self.__lock:
            if self.__stopped.is_set():
                self.__log.error("Storage is stopped!")
                return False
            if self.__is_connected():
                if len(self.__queue) < self.__max_records_count:
                    self.__queue.append(event)
                    return True
                self.__log.warning("Memory is full, moving %d events to disk",
                                   len(self.__memory_pack) + len(self.__queue))
            if self.__memory_pack or self.__queue:
                self.__spill()
            if self.__queue:
                # The disk refused older events, so this one may not pass them.
                return False
            return self.__put_on_disk(event)

    def get_event_pack(self):
        with self.__lock:
            if self.__memory_pack:
                self.__serving_disk = False
                return self.__memory_pack
            pack = self.__disk.get_event_pack()
            self.__serving_disk = bool(pack)
            if pack or self.__disk_holds_events():
                return pack
            count = min(self.__read_records_count, len(self.__queue))
            self.__memory_pack = [self.__queue.popleft() for _ in range(count)]
            return self.__memory_pack

    def event_pack_processing_done(self):
        with self.__lock:
            if self.__serving_disk:
                self.__disk.event_pack_processing_done()
                self.__serving_disk = False
            else:
                self.__memory_pack = []

    def stop(self):
        with self.__lock:
            # The remote configurator stops a storage twice; the second call must not wait again.
            if self.__stopped.is_set():
                return
            self.__stopped.set()
            self.__spill()
            # SQLite writes asynchronously and drops whatever it has not committed once it is stopped.
            deadline = monotonic() + self.STOP_FLUSH_TIMEOUT
            while self.__disk.write_queue.unfinished_tasks and monotonic() < deadline:
                sleep(0.05)
            lost = self.__disk.write_queue.unfinished_tasks + len(self.__queue)
            if lost:
                self.__log.error("Stopped before %d events reached disk", lost)
            self.__disk.stop()

    def len(self):
        return len(self.__queue) + len(self.__memory_pack) + self.__disk.len()

    def update_logger(self):
        self.__log = getLogger("storage")
        self.__disk.update_logger()

    def __put_on_disk(self, event):
        self.__disk_may_hold_events = True
        return self.__disk.put(event)

    def __disk_holds_events(self):
        # Events still being written, or left out of an empty read (SQLite returns one when it switches
        # database files and on a read error), are older than the memory queue.
        if self.__disk.write_queue.unfinished_tasks:
            return True
        if self.__disk_may_hold_events:
            self.__disk_may_hold_events = self.__disk.len() != 0
        return self.__disk_may_hold_events

    def __spill(self):
        # The pack being sent moves first, so no newer event passes it; if its send succeeds anyway, it is sent again.
        events = self.__memory_pack + list(self.__queue)
        self.__memory_pack = []
        self.__queue.clear()
        for moved, event in enumerate(events):
            if not self.__put_on_disk(event):
                self.__queue.extendleft(reversed(events[moved:]))
                return

    def __spill_while_disconnected(self):
        while not self.__stopped.wait(1):
            with self.__lock:
                if self.__stopped.is_set() or not (self.__memory_pack or self.__queue) or self.__is_connected():
                    continue
                self.__log.info("Disconnected, moving %d events to disk", len(self.__queue) + len(self.__memory_pack))
                self.__spill()
