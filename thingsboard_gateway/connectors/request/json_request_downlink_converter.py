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

from ast import literal_eval
from urllib.parse import quote

from simplejson import dumps, JSONDecodeError

from thingsboard_gateway.connectors.request.request_converter import RequestConverter
from thingsboard_gateway.gateway.statistics.decorators import CollectStatistics
from thingsboard_gateway.tb_utility.tb_utility import TBUtility


class JsonRequestDownlinkConverter(RequestConverter):
    def __init__(self, config, logger):
        self.__log = logger
        self.__config = config

    @CollectStatistics(start_stat_type='allReceivedBytesFromTB',
                       end_stat_type='allBytesSentToDevices')
    def convert(self, config, data):
        try:
            if data["data"].get("id") is None:
                attribute_key = list(data["data"].keys())[0]
                attribute_value = list(data["data"].values())[0]

                request_value_expression = self.__config.get(
                    "requestValueExpression", '{"${attributeKey}":"${attributeValue}"}')

                result = {
                    "url": self.__config["requestUrlExpression"].replace("${attributeKey}", quote(attribute_key))
                    .replace("${attributeValue}", quote(str(attribute_value)))
                    .replace("${deviceName}", quote(data.get("device", ""))),
                    "data": request_value_expression.replace("${attributeKey}", attribute_key)
                    .replace("${attributeValue}", str(attribute_value))
                    .replace("${deviceName}", quote(data.get("device", ""))),
                }
            else:
                request_id = str(data["data"]["id"])
                method_name = data["data"]["method"]

                request_value_expression = self.__config.get("requestValueExpression", "${params}")

                result = {
                    "url": self.__config["requestUrlExpression"].replace("${requestId}", request_id)
                    .replace("${methodName}", method_name)
                    .replace("${deviceName}", quote(data.get("device", ""))),
                    "data": request_value_expression.replace("${requestId}", request_id)
                    .replace("${methodName}", method_name)
                    .replace("${deviceName}", quote(data.get("device", ""))),
                }

            result['url'] = TBUtility.replace_params_tags(result['url'], data)

            data_tags = TBUtility.get_values(request_value_expression, data['data'], 'params',
                                             get_tag=True)
            data_values = TBUtility.get_values(request_value_expression, data['data'], 'params',
                                               expression_instead_none=True)

            for (tag, value) in zip(data_tags, data_values):
                result['data'] = result["data"].replace('${' + tag + '}', str(value))

            try:
                result["data"] = dumps(literal_eval(result["data"]))
                return result

            except (JSONDecodeError, SyntaxError, ValueError) as e:
                self.__log.debug(
                    "The given object can not be converted to python dict using literal eval and dumps - %s", str(e))
                return result
        except Exception as e:
            self.__log.exception(e)
