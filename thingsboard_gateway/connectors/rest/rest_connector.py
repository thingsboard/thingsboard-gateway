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
import json
from queue import Queue
from random import choice
from re import fullmatch
from string import ascii_lowercase
from threading import Thread
from time import time, sleep
import ssl
import os

from simplejson import dumps
from requests.auth import HTTPBasicAuth as HTTPBasicAuthRequest
from requests.exceptions import RequestException, JSONDecodeError

from thingsboard_gateway.connectors.rest.backward_compatibility_adapter import BackwardCompatibilityAdapter
from thingsboard_gateway.connectors.rest.constants import (
    RESERVED_GET_RPC_SCHEMA,
    RESERVED_SET_RPC_SCHEMA,
    RESERVED_GET_RPC_PATTERN,
    RESERVED_SET_RPC_PATTERN
)
from thingsboard_gateway.gateway.entities.converted_data import ConvertedData
from thingsboard_gateway.gateway.entities.rpc_request import RPCType
from thingsboard_gateway.gateway.entities.rpc_response import RPCResponse
from thingsboard_gateway.gateway.statistics.statistics_service import StatisticsService
from thingsboard_gateway.tb_utility.tb_loader import TBModuleLoader
from thingsboard_gateway.tb_utility.tb_utility import TBUtility
from thingsboard_gateway.connectors.connector import Connector
from thingsboard_gateway.tb_utility.tb_logger import init_logger

try:
    from requests import Timeout, request as regular_request
except ImportError:
    print("Requests library not found - installing...")
    TBUtility.install_package("requests", "2.34.2")
    from requests import Timeout, request as regular_request
from thingsboard_gateway.tb_utility.tb_oauth2_auth import OAuth2ClientCredentialsAuth

from aiohttp import web, BasicAuth, hdrs


class RESTConnector(Connector, Thread):
    def __init__(self, gateway, config, connector_type):
        super().__init__()
        self._default_converters = {
            "uplink": "JsonRESTUplinkConverter",
            "downlink": "JsonRESTDownlinkConverter"
        }
        self._events_type = {
            'STATISTICS_MESSAGE_RECEIVED': self.statistic_message_received,
            'STATISTICS_MESSAGE_SEND': self.statistic_message_send
        }
        self.__gateway = gateway
        self.name = config.get("name", 'REST Connector ' + ''.join(choice(ascii_lowercase) for _ in range(5)))
        self.__enable_remote_logging = config.get('enableRemoteLogging', False)
        self.__log = init_logger(self.__gateway, self.name, config.get('logLevel', 'INFO'),
                                 enable_remote_logging=self.__enable_remote_logging, is_connector_logger=True)
        self.__converter_log = init_logger(self.__gateway, self.name + '_converter',
                                           config.get('logLevel', 'INFO'),
                                           enable_remote_logging=self.__enable_remote_logging,
                                           is_converter_logger=True, attr_name=self.name)
        if BackwardCompatibilityAdapter.is_old_config(config):
            self.__backward_compatibility_adapter = BackwardCompatibilityAdapter(config, self.__log)
            self.__config = self.__backward_compatibility_adapter.convert()
        else:
            self.__config = config

        self.__id = self.__config.get('id')
        self.__server_config = self.__config['server']
        self.__requests_config = self.__config.get('requestsMapping', [])
        self._connector_type = connector_type
        self.statistics = {'MessagesReceived': 0,
                           'MessagesSent': 0}
        self._default_downlink_converter = TBModuleLoader.import_module(self._connector_type,
                                                                        self._default_converters['downlink'])
        self._default_uplink_converter = TBModuleLoader.import_module(self._connector_type,
                                                                      self._default_converters['uplink'])
        self.__USER_DATA = {}
        self._loop = None
        self._app = None
        self._runner = None
        self._connected = False
        self.__stopped = False
        self.daemon = True
        self.__attribute_type = {}
        self.__rpc_requests = []
        self.__attribute_updates = []
        self.__fill_requests_from_TB()

    def load_endpoints(self):
        endpoints = {}
        for mapping in self.__config.get("mapping"):
            converter = TBModuleLoader.import_module(self._connector_type,
                                                     mapping['converter'].get("extension",
                                                                              self._default_converters["uplink"]))
            endpoints.update({mapping['endpoint']: {"config": mapping, "converter": converter}})

        # configuring Attribute Request endpoints
        if len(self.__requests_config.get('attributeRequests', [])):
            while self.__gateway.tb_client is None and not hasattr(self.__gateway.tb_client, 'client'):
                self.__log.info('Waiting for ThingsBoard client to be initialized...')
                sleep(1)

            self.__attribute_type = {
                'client': self.__gateway.tb_client.client.gw_request_client_attributes,
                'shared': self.__gateway.tb_client.client.gw_request_shared_attributes
            }

            for attr in self.__requests_config['attributeRequests']:
                config = {
                    'type': 'attributeRequest',
                    'function': self.__attribute_type[attr['type']],
                    'config': attr,
                }
                endpoints.update({attr['endpoint']: config})

        self.__log.info("Added endpoints: %s", list(endpoints.keys()))

        return endpoints

    def load_handlers(self):
        data_handlers = {
            "basic": BasicDataHandler,
            "anonymous": AnonymousDataHandler,
        }
        handlers = []
        mappings = self.__config.get("mapping", []) + self.__requests_config.get('attributeRequests', [])
        for mapping in mappings:
            try:
                security_type = "anonymous" if mapping.get("security") is None else mapping["security"]["type"].lower()
                if security_type != "anonymous":
                    Users.add_user(mapping['endpoint'],
                                   mapping['security']['username'],
                                   mapping['security']['password'])
                if 'GET' in mapping['HTTPMethods'] and 'HEAD' in mapping['HTTPMethods']:
                    self.__log.warning("GET and HEAD methods are not allowed together. HEAD method will be ignored.")
                    mapping['HTTPMethods'].remove('HEAD')
                for http_method in mapping['HTTPMethods']:
                    handler = data_handlers[security_type](self.collect_statistic_and_send, self.get_name(),
                                                           self.get_id(), self.endpoints[mapping["endpoint"]],
                                                           self.__converter_log, self.__log, provider=self.__event_provider)
                    handlers.append(web.route(http_method, mapping['endpoint'], handler))
            except Exception as e:
                self.__log.error("Error on creating handlers - %s", str(e))
        self._app.add_routes(handlers)

    def open(self):
        self.__stopped = False
        self.start()

    async def __run_server(self):
        self.endpoints = self.load_endpoints()

        self._app = web.Application(debug=self.__config.get('debugMode', False), logger=self.__log)

        ssl_context = None
        cert = None
        key = None
        if self.__server_config.get('SSL', False):
            if not self.__server_config.get('security'):
                if not os.path.exists('domain_srv.crt'):
                    from thingsboard_gateway.connectors.rest.ssl_generator import SSLGenerator
                    n = SSLGenerator(self.__server_config['host'])
                    n.generate_certificate()

                cert = 'domain_srv.crt'
                key = 'domain_srv.key'
            else:
                try:
                    cert = self.__server_config['security']['cert']
                    key = self.__server_config['security']['key']
                except KeyError as e:
                    self.__log.error('Provide certificate and key path!\n %s', e)

            ssl_context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            ssl_context.load_cert_chain(cert, key)

        self.load_handlers()
        self._runner = web.AppRunner(self._app)
        await self._runner.setup()
        if os.name == 'nt':
            self.__log.info('REST connector started at %s',
                            self.__server_config['host'] + ':' + str(self.__server_config.get('port', 5000)))
            site = web.TCPSite(self._runner, host=self.__server_config['host'], port=int(self.__server_config.get('port', 5000)),
                               ssl_context=ssl_context)
        else:
            site = web.TCPSite(self._runner, host=self.__server_config['host'], port=int(self.__server_config.get('port', 5000)),
                               ssl_context=ssl_context, reuse_port=True, reuse_address=True)
        await site.start()
        self.__log.info('REST connector started at %s',
                        self.__server_config['host'] + ':' + str(self.__server_config.get('port', 5000)))

    def run(self):
        self._connected = True

        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        self._loop.run_until_complete(self.__run_server())
        try:
            self._loop.run_forever()
        finally:
            self._loop.run_until_complete(self.stop_server())
            self._loop.close()

    async def stop_server(self):
        await self._runner.cleanup()

        tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def close(self):
        self.__stopped = True
        self._connected = False
        if not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._loop.stop)
        self.__log.info('REST connector stopped.')
        self.__log.stop()
        self.join()

    def get_id(self):
        return self.__id

    def get_name(self):
        return self.name

    def get_type(self):
        return self._connector_type

    def is_connected(self):
        return self._connected

    def is_stopped(self):
        return self.__stopped

    def get_config(self):
        return self.__config

    def on_attributes_update(self, content):
        try:
            for attribute_request in self.__attribute_updates:
                if fullmatch(attribute_request["deviceNameFilter"], content["device"]) and \
                        fullmatch(attribute_request["attributeFilter"], list(content["data"].keys())[0]):
                    converted_data = attribute_request["downlink_converter"].convert(attribute_request, content)
                    response_queue = Queue(1)
                    request_dict = {"config": {**attribute_request,
                                               **converted_data},
                                    "request": regular_request}
                    attribute_update_request_thread = Thread(target=self.__send_request,
                                                             args=(request_dict, response_queue),
                                                             daemon=True,
                                                             name="Attribute request to %s" % (
                                                                 converted_data["url"]))
                    attribute_update_request_thread.start()
                    if not response_queue.empty():
                        response = response_queue.get_nowait()
                        self.__log.debug(response)
                    del response_queue

            # ONLY if initialized "response" section for endpoint
            # check if attribute update relates to some responseAttribute
            for endpoint in self.__config['mapping']:
                response_attribute = endpoint.get('response', {}).get('responseAttribute')
                if list(content['data'].keys())[0] == response_attribute:
                    BaseDataHandler.responses_queue.put(content['data'][response_attribute])
        except Exception as e:
            self.__log.exception(e)

    def server_side_rpc_handler(self, rpc_request) -> RPCResponse:
        self.__log.debug('Received RPC request: %s', rpc_request)

        try:
            if rpc_request.rpc_type == RPCType.DEVICE:
                return self._process_rpc_to_device(rpc_request)
            elif rpc_request.rpc_type == RPCType.RESERVED:
                return self._process_reserved_rpc(rpc_request)
            elif rpc_request.rpc_type == RPCType.CONNECTOR:
                return self._process_rpc_to_connector(rpc_request)
            else:
                return self.__rpc_error_response(rpc_request, f'Invalid RPC type request: {rpc_request}')
        except Exception as e:
            return self.__rpc_error_response(rpc_request, f'Error processing RPC request {rpc_request}: {e}')

    def __rpc_error_response(self, rpc_request, error_msg) -> RPCResponse:
        self.__log.error(error_msg)
        response = RPCResponse(rpc_request.id, device=rpc_request.device_name)
        response.set_error_msg(error_msg)
        return response

    def _process_rpc_to_connector(self, rpc_request) -> RPCResponse:
        return self._process_rpc(rpc_request, rpc_request.params)

    def _process_reserved_rpc(self, rpc_request) -> RPCResponse:
        if not rpc_request.params:
            return self.__rpc_error_response(
                rpc_request, f"No 'params' found in reserved RPC request '{rpc_request.method_name}'")

        is_set = rpc_request.method_name.lower() == 'set'
        pattern = RESERVED_SET_RPC_PATTERN if is_set else RESERVED_GET_RPC_PATTERN
        match = fullmatch(pattern, rpc_request.params)
        if match is None:
            expected_schema = RESERVED_SET_RPC_SCHEMA if is_set else RESERVED_GET_RPC_SCHEMA
            return self.__rpc_error_response(
                rpc_request, f"The requested RPC does not match with the schema: {expected_schema}")

        rpc_config = self.__build_reserved_rpc_config(match.groupdict())
        return self._process_rpc(rpc_request, rpc_config)

    def _process_rpc_to_device(self, rpc_request) -> RPCResponse:
        rpc_config = self.__find_rpc_config(rpc_request)
        if rpc_config is None:
            return self.__rpc_error_response(
                rpc_request, f'Neither of configured device rpc methods match with {rpc_request.method_name}')

        return self._process_rpc(rpc_request, rpc_config, rpc_config['downlink_converter'])

    def _process_rpc(self, rpc_request, rpc_config, downlink_converter=None) -> RPCResponse:
        missing_params = [key for key in ('requestUrlExpression', 'valueExpression') if rpc_config.get(key) is None]
        if missing_params:
            return self.__rpc_error_response(
                rpc_request, f"RPC '{rpc_request.method_name}' requires {', '.join(missing_params)} param(s)")

        downlink_converter = downlink_converter or self._default_downlink_converter(rpc_config, self.__log)
        converted_data = downlink_converter.convert(config=rpc_config, data=self.__build_converter_data(rpc_request))
        request_dict = {'config': {**rpc_config, **converted_data}, 'request': regular_request}

        return self.__send_rpc_request(rpc_request, request_dict)

    def __find_rpc_config(self, rpc_request):
        for rpc_config in self.__rpc_requests:
            if (fullmatch(rpc_config["deviceNameFilter"], rpc_request.device_name)
                    and fullmatch(rpc_config["methodFilter"], rpc_request.method_name)):
                return rpc_config
        return None

    @staticmethod
    def __build_reserved_rpc_config(groups):
        rpc_config = {key: value for key, value in groups.items() if value is not None}
        rpc_config['valueExpression'] = rpc_config.pop('value', '')
        return rpc_config

    @staticmethod
    def __build_converter_data(rpc_request):
        return {'device': rpc_request.device_name or '',
                'data': {'id': rpc_request.id, 'method': rpc_request.method_name, 'params': rpc_request.params}}

    def __send_rpc_request(self, rpc_request, request_dict) -> RPCResponse:
        response = self.__send_request(request_dict, Queue(1), with_queue=False)
        self.__log.debug('Response from RPC request: %s', response)

        if response is None:
            return self.__rpc_error_response(rpc_request, f'Cannot form request for RPC {rpc_request}')

        result = response[0]
        if isinstance(result, dict) and 'error' in result:
            code = f" (code: {result['code']})" if 'code' in result else ''
            return self.__rpc_error_response(rpc_request, f"{result['error']}{code}")

        result = result.decode('utf-8') if isinstance(result, bytes) else result
        rpc_response = RPCResponse(rpc_request.id, device=rpc_request.device_name)
        rpc_response.set_message(result)
        return rpc_response

    def __event_provider(self, event_type):
        try:
            self._events_type[event_type]()
        except KeyError:
            self.__log.error('Unresolved event type')

    def statistic_message_received(self):
        self.statistics["MessagesReceived"] = self.statistics["MessagesReceived"] + 1

    def statistic_message_send(self):
        self.statistics["MessagesSent"] = self.statistics["MessagesSent"] + 1

    def collect_statistic_and_send(self, connector_name, connector_id, data):
        self.statistics["MessagesReceived"] = self.statistics["MessagesReceived"] + 1
        self.__gateway.send_to_storage(connector_name, connector_id, data)
        self.statistics["MessagesSent"] = self.statistics["MessagesSent"] + 1

    def __fill_requests_from_TB(self):
        requests_from_tb = {
            "attributeUpdates": self.__attribute_updates,
            "serverSideRpc": self.__rpc_requests,
        }
        for request_section in requests_from_tb:
            for request_config_object in self.__requests_config.get(request_section, []):

                uplink_imported_class = TBModuleLoader.import_module(self._connector_type, request_config_object.get("extension", self._default_converters["uplink"]))
                uplink_converter = uplink_imported_class(request_config_object, self.__log)

                downlink_imported_class = TBModuleLoader.import_module(self._connector_type, request_config_object.get("extension", self._default_converters["downlink"]))
                downlink_converter = downlink_imported_class(request_config_object, self.__log)

                request_dict = {**request_config_object,
                                "uplink_converter": uplink_converter,
                                "downlink_converter": downlink_converter,
                                }
                security_config = request_config_object.get("security", {})
                security_type = security_config.get("type", "anonymous").lower()
                if security_type == "oauth2":
                    request_dict["auth"] = OAuth2ClientCredentialsAuth.from_config(
                        security_config, self.__log, request_config_object.get("SSLVerify", True))
                elif security_type not in ("anonymous", "basic", "cert"):
                    self.__log.warning("Unknown security type '%s', anonymous authentication will be used",
                                       security_type)
                requests_from_tb[request_section].append(request_dict)
        self.__log.debug("Requests from TB: %s", requests_from_tb)
        self.__rpc_requests = requests_from_tb["serverSideRpc"]
        self.__attribute_updates = requests_from_tb["attributeUpdates"]

    def __form_request_from_content_type(self, request_dict):
        url = ""
        try:
            request_dict["next_time"] = time() + request_dict["config"].get("scanPeriod", 10)
            raw_url = str(request_dict["config"]["url"])
            if raw_url.lower().startswith("http"):
                url = raw_url
            else:
                url = "http://" + raw_url
            self.__log.debug("Forming request to URL: %s", url)

            security = None
            security_configuration = request_dict["config"].get("security", {})
            security_type = security_configuration.get("type", "anonymous").lower()
            if security_type == "basic":
                security = HTTPBasicAuthRequest(
                    security_configuration["username"],
                    security_configuration["password"],
                )
            elif security_type == "oauth2":
                security = request_dict["config"].get("auth")

            cert = None
            if security_type == "cert":
                if security_configuration.get("key", ""):
                    cert = (security_configuration["cert"], security_configuration["key"])
                else:
                    cert = security_configuration["cert"]

            request_timeout = request_dict["config"].get("timeout", 10)
            configuration = request_dict["config"]

            base_params = {
                "method": configuration.get("HTTPMethod", configuration.get("httpMethod", "GET")),
                "url": url,
                "timeout": request_timeout,
                "allow_redirects": configuration.get("allowRedirects", False),
                "verify": configuration.get("SSLVerify", True),
                "auth": security,
                "cert": cert,
            }

            headers = configuration.get("httpHeaders", {})
            if not isinstance(headers, dict):
                headers = json.loads(headers)

            content_type = headers.get("Content-Type", None)
            data = configuration.get("data", None)

            if content_type == "multipart/form-data":
                files = self.__form_multipart_files(data)
                base_params["files"] = files

                headers_copy = headers.copy()
                headers_copy.pop("Content-Type", None)

                if headers_copy:
                    base_params["headers"] = headers_copy
                self.__log.trace("Formed multipart/form-data request with files: %s and headers: %s", files, headers_copy)
                return base_params

            if content_type == "application/json":
                if headers:
                    base_params["headers"] = headers
                try:
                    data = json.loads(data)

                except json.JSONDecodeError as e:
                    self.__log.error("Failed to decode JSON data. %s", e)

                except Exception as e:
                    self.__log.error("Unexpected error occurred %s", e)
                    self.__log.debug("Unexpected error occurred: %s", exc_info=e)

                finally:
                    base_params["json"] = data
                self.__log.trace("Formed application/json request with data: %s and headers: %s", data, headers)

                return base_params

            if headers:
                base_params["headers"] = headers

            if data is not None:
                if isinstance(data, (dict, list)):
                    base_params["data"] = json.dumps(data)
                    base_params.setdefault("headers", {})
                    base_params["headers"]["Content-Type"] = "application/json"
                else:
                    base_params["data"] = data
                return base_params

        except Exception as e:
            self.__log.error("Failed to form request - %s", str(e))

    def __form_multipart_files(self, data: str) -> list:
        files = []
        try:
            json_data = json.loads(data)
            if not isinstance(json_data, dict):
                self.__log.warning(
                    "Multipart data is not a dict: %r", data
                )
                return files

            for field_name, field_value in json_data.items():
                files.append((field_name, (None, str(field_value))))
            return files
        except json.JSONDecodeError as err:
            self.__log.error(
                "Failed to build multipart files. Check that HTTP method is not "
                "GET and the payload is valid JSON. Error: %s",
                err,
            )
            return files

    def __send_request(self, request_dict, converter_queue, with_queue=True):
        self.__log.debug("Received data from ThingsBoard %s", request_dict)
        params = self.__form_request_from_content_type(request_dict)
        if not params:
            self.__log.error("Cannot form request from given configuration. %s", json.dumps(request_dict))
            return None
        url = params.get("url", "")
        response = None
        data_to_storage = []
        try:
            if "data" in params and isinstance(params["data"], str):
                params["data"] = params["data"].encode("utf-8")
            self.__log.debug("Sending request to URL: %s with params %s", url, params)
            response = request_dict["request"](**params)

        except Timeout:
            self.__log.error("Timeout error on request %s.", url)
            data_to_storage.append({"error": "Timeout", "code": 408})
        except RequestException as e:
            self.__log.error("Cannot connect to %s. Request exception.", url)
            data_to_storage.append({"error": str(e)})
            self.__log.debug(e)
        except ConnectionError:
            self.__log.error("Cannot connect to %s. Connection error.", url)
            data_to_storage.append({"error": f"Cannot connect to target url: {url}"})

        if response and response.ok:
            try:
                response_value = response.json()
                data_to_storage.append(response_value)
                self.__log.debug("Obtained the response from the server %s with status %s", response_value, response.status_code)
            except UnicodeDecodeError:
                data_to_storage.append(response.content)
            except JSONDecodeError:
                data_to_storage.append(response.content)

            if len(data_to_storage) == 3 and with_queue and not converter_queue.full():
                converter_queue.put(data_to_storage)
                self.statistics["MessagesReceived"] = self.statistics["MessagesReceived"] + 1
        else:
            if response is not None:
                self.__log.error("Request to URL: %s finished with code: %i. Cat information: http://http.cat/%i",
                             url,
                             response.status_code,
                             response.status_code)
                self.__log.debug("Response: %r", response.text)
                data_to_storage.append({"error": response.reason, "code": response.status_code})

            if with_queue:
                converter_queue.put(data_to_storage)

            self.statistics["MessagesReceived"] = self.statistics["MessagesReceived"] + 1

        if not with_queue:
            return data_to_storage


class BaseDataHandler:
    responses_queue = Queue()
    response_attribute_request = Queue()

    def __init__(self, send_to_storage, name, id, endpoint, converter_logger, connector_logger, provider=None):
        self.converter_logger = converter_logger
        self.connector_logger = connector_logger
        self.send_to_storage = send_to_storage
        self.connector_id = id
        self.__name = name
        self.__endpoint = endpoint
        self.__provider = provider

        self.success_response = self.__endpoint['config'].get('response', {}).get('successResponse')
        self.unsuccessful_response = self.__endpoint['config'].get('response', {}).get('unsuccessfulResponse')
        self.response_expected = self.__endpoint['config'].get('response', {}).get('responseExpected', False)

    @property
    def name(self):
        return self.__name

    @property
    def endpoint(self):
        return self.__endpoint

    async def _handle_multipart_data(self, request, result):
        reader = await request.multipart()
        async for part in reader:
            if part.filename:
                self.connector_logger.info(
                    "File uploads via multipart/form-data are not supported. "
                    "Field %s, filename %s will be ignored",
                    part.name,
                    part.filename,
                )
                await part.read(decode=False)
                continue

            field_name = part.name
            content_type = part.headers.get(hdrs.CONTENT_TYPE, "")

            if content_type.startswith("application/json"):
                try:
                    value = await part.json()
                except json.decoder.JSONDecodeError as exc:
                    self.connector_logger.warning(
                        "Failed to parse JSON multipart field %s: %s",
                        field_name,
                        exc,
                    )
                    value = await part.text()
                except Exception as exc:
                    self.connector_logger.warning(
                        "Unexpected error during JSON parse for field %s: %s",
                        field_name,
                        exc,
                    )
                    value = await part.text()
            else:
                value = await part.text()

            result[field_name] = value

        return result

    async def _convert_data_from_request(self, request):
        result = dict(request.match_info)
        result.update(dict(request.query))

        if request.content_type == "multipart/form-data":
            multipart_result = await self._handle_multipart_data(request, result)
            return multipart_result

        if request.method != "GET":
            try:
                json_data = await request.json()
                if isinstance(json_data, list):
                    json_data = json_data[0]
            except json.decoder.JSONDecodeError:
                data = await request.post()
                if len(data):
                    json_data = dict(data)
                else:
                    json_data = {"text": await request.text()}

            result.update(json_data)

        return result

    @staticmethod
    def modify_data_for_remote_response(data, modify):
        if modify:
            if isinstance(data, ConvertedData):
                response_expected_key = TBUtility.convert_key_to_datapoint_key('responseExpected', None, {}, None)
                data.attributes.update({response_expected_key: True})
            else:
                data['attributes'].append({'responseExpected': True})

    def get_response(self):
        if self.response_expected:
            time_point = time()
            while not time() - time_point >= self.endpoint['config'].get('response', {}).get('timeout', 120):
                if not BaseDataHandler.responses_queue.empty():
                    response = BaseDataHandler.responses_queue.get()
                    return web.Response(body=str(response), status=200)

                sleep(.2)

            return web.Response(body=str(self.unsuccessful_response) if self.unsuccessful_response else None,
                                status=408)

        return web.Response(body=str(self.success_response) if self.success_response else None, status=200)

    def process_attribute_request(self, data):
        if self.processed_attribute_request(data):
            time_point = time()
            while not time() - time_point >= self.endpoint['config']['timeout']:
                if not BaseDataHandler.response_attribute_request.empty():
                    self.__provider('STATISTICS_MESSAGE_SEND')
                    return web.Response(body=BaseDataHandler.response_attribute_request.get())

                sleep(.2)

            return web.Response(status=408)

    @staticmethod
    def attribute_request_callback(content, _):
        BaseDataHandler.response_attribute_request.put(dumps(content))

    def processed_attribute_request(self, data):
        if self.__endpoint.get('type') == 'attributeRequest':
            device_name_tags = TBUtility.get_values(self.__endpoint['config'].get("deviceNameExpression"), data,
                                                    get_tag=True)
            device_name_values = TBUtility.get_values(self.__endpoint['config'].get("deviceNameExpression"), data,
                                                      expression_instead_none=True)

            device_name = self.__endpoint['config'].get("deviceNameExpression")
            for (device_name_tag, device_name_value) in zip(device_name_tags, device_name_values):
                is_valid_key = "${" in self.__endpoint['config'].get("deviceNameExpression") and "}" in \
                               self.__endpoint['config'].get("deviceNameExpression")
                device_name = device_name.replace('${' + str(device_name_tag) + '}',
                                                  str(device_name_value)) \
                    if is_valid_key else device_name_tag

            if not device_name or device_name == '':
                return False

            found_attribute_names = list(filter(lambda x: x is not None,
                                                TBUtility.get_values(
                                                    self.__endpoint['config'].get("attributeNameExpression"),
                                                    data)))

            if found_attribute_names is None:
                return False

            self.__endpoint['function'](device_name, found_attribute_names, self.attribute_request_callback)
            self.__provider('STATISTICS_MESSAGE_RECEIVED')
            return True

        return False


class AnonymousDataHandler(BaseDataHandler):
    async def __call__(self, request: web.Request):
        json_data = await self._convert_data_from_request(request)

        if not json_data and not len(request.query):
            return web.Response(body=str(self.unsuccessful_response) if self.unsuccessful_response else None,
                                status=415)

        endpoint_config = self.endpoint['config']
        if request.method.upper() not in [method.upper() for method in endpoint_config['HTTPMethods']]:
            return web.Response(body=str(self.unsuccessful_response) if self.unsuccessful_response else None,
                                status=405)

        json_data.update(dict(request.query))
        data = json_data

        # check if request is Attribute Request type
        result = self.process_attribute_request(data)
        if isinstance(result, web.Response):
            return result

        try:
            self.connector_logger.info("CONVERTER CONFIG: %r", endpoint_config['converter'])
            converted_config = endpoint_config['converter']
            converted_config.update({'reportStrategy': endpoint_config.get('reportStrategy')})
            converter = self.endpoint['converter'](converted_config, self.converter_logger)
            converted_data: ConvertedData = converter.convert(config=endpoint_config['converter'], data=data)

            self.modify_data_for_remote_response(converted_data, self.response_expected)

            if (converted_data and
                    (converted_data.attributes_datapoints_count > 0 or
                     converted_data.telemetry_datapoints_count > 0)):
                self.send_to_storage(self.name, self.connector_id, converted_data)
                self.connector_logger.info("CONVERTED_DATA: %r", converted_data)
            return self.get_response()
        except Exception as e:
            self.connector_logger.exception("Error while post to anonymous handler: %s", e)
            return web.Response(body=str(self.success_response) if self.success_response else None, status=500)


class BasicDataHandler(BaseDataHandler):
    def verify(self, username, password):
        if not username and password:
            return False
        return Users.validate_user_credentials(self.endpoint['config']['endpoint'], username, password)

    async def __call__(self, request: web.Request):
        if request.headers.get('Authorization') is None:
            return web.Response(body=str(self.unsuccessful_response) if self.unsuccessful_response else None,
                                status=401)

        auth = BasicAuth.decode(request.headers['Authorization'])
        if self.verify(auth.login, auth.password):
            json_data = await self._convert_data_from_request(request)

            if not json_data:
                return web.Response(body=str(self.unsuccessful_response) if self.unsuccessful_response else None,
                                    status=415)

            endpoint_config = self.endpoint['config']

            if request.method.upper() not in [method.upper() for method in endpoint_config['HTTPMethods']]:
                return web.Response(body=str(self.unsuccessful_response) if self.unsuccessful_response else None,
                                    status=405)

            json_data.update(dict(request.query))
            data = json_data

            # check if request is Attribute Request type
            result = self.process_attribute_request(data)
            if isinstance(result, web.Response):
                return result

            try:
                StatisticsService.count_connector_message(self.name, stat_parameter_name='connectorMsgsReceived')
                StatisticsService.count_connector_bytes(self.name, data, stat_parameter_name='connectorBytesReceived')

                self.connector_logger.info("CONVERTER CONFIG: %r", endpoint_config['converter'])

                converter_config = endpoint_config['converter']
                converter_config.update({'reportStrategy': endpoint_config.get('reportStrategy')})

                converter = self.endpoint['converter'](converter_config, self.converter_logger)
                converted_data: ConvertedData = converter.convert(config=endpoint_config['converter'], data=data)

                self.modify_data_for_remote_response(converted_data, self.response_expected)

                if (converted_data and
                        (converted_data.attributes_datapoints_count > 0 or
                         converted_data.telemetry_datapoints_count > 0)):
                    self.send_to_storage(self.name, self.connector_id, converted_data)
                    self.connector_logger.info("CONVERTED_DATA: %r", converted_data)

                return self.get_response()
            except Exception as e:
                self.connector_logger.exception("Error while post to basic handler: %s", e)
                return web.Response(body=str(self.unsuccessful_response) if self.unsuccessful_response else None,
                                    status=500)

        return web.Response(body=str(self.unsuccessful_response) if self.unsuccessful_response else None, status=401)


class Users:
    USER_DATA = {}

    @classmethod
    def add_user(cls, endpoint, username, password):
        cls.USER_DATA.update({endpoint: {username: password}})

    @classmethod
    def validate_user_credentials(cls, endpoint, username, password):
        result = False
        if cls.USER_DATA.get(endpoint) is not None and cls.USER_DATA[endpoint].get(username) == password:
            result = True
        return result
