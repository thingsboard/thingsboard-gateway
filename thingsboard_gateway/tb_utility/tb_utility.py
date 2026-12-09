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

import datetime
from getpass import getuser
from logging import getLogger, setLoggerClass
from os import environ
from platform import system as platform_system
from re import escape as re_escape, search, findall
from time import monotonic, sleep
from typing import Union, TYPE_CHECKING, Any
from uuid import uuid4

from cachetools import TTLCache
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from dateutil import parser
from jsonpath_rw import parse
from orjson import JSONDecodeError, dumps, loads, OPT_NON_STR_KEYS

from thingsboard_gateway.gateway.constants import SECURITY_VAR, REPORT_STRATEGY_PARAMETER
from thingsboard_gateway.gateway.entities.datapoint_key import DatapointKey
from thingsboard_gateway.gateway.entities.report_strategy_config import ReportStrategyConfig
from thingsboard_gateway.tb_utility.tb_logger import TbLogger

if TYPE_CHECKING:
    from thingsboard_gateway.gateway.entities.converted_data import ConvertedData

setLoggerClass(TbLogger)
log = getLogger("service")


class TBUtility:
    JSONPATH_EXPRESSION_CACHE = TTLCache(maxsize=10000, ttl=30)

    # Data conversion methods

    @staticmethod
    def decode(message, return_raw=False):
        if return_raw:
            return getattr(message, 'payload', message)

        payload = message if isinstance(message, bytes) else getattr(message, 'payload', None)
        if payload is None:
            return message

        if isinstance(payload, bytes):
            try:
                return loads(payload.decode("utf-8", "ignore"))
            except JSONDecodeError:
                try:
                    return payload.decode("utf-8")
                except UnicodeDecodeError:
                    return payload
        else:
            try:
                return loads(payload)
            except JSONDecodeError:
                return payload

    @staticmethod
    def validate_converted_data(data: Union[dict, 'ConvertedData']):
        from thingsboard_gateway.gateway.entities.converted_data import ConvertedData

        errors = []
        if isinstance(data, ConvertedData):
            if data.device_name is None:
                errors.append('deviceName is empty')
            if not data.telemetry and not data.attributes:
                errors.append('No telemetry and attributes')
        else:
            if not data.get('deviceName'):
                errors.append('deviceName is empty')

            got_attributes = False
            got_telemetry = False

            if data.get("attributes") is not None and len(data.get("attributes")) > 0:
                got_attributes = True

            if data.get("telemetry") is not None:
                for entry in data.get("telemetry"):
                    if (entry.get("ts") is not None and len(entry.get("values")) > 0) or entry.get("ts") is None:
                        got_telemetry = True
                        break

            if got_attributes is False and got_telemetry is False:
                errors.append('No telemetry and attributes')

        if errors:
            json_data = dumps(data.to_dict(), option=OPT_NON_STR_KEYS) if isinstance(data, ConvertedData) else dumps(data, option=OPT_NON_STR_KEYS)
            if isinstance(json_data, bytes):
                log.error("Found errors: " + str(errors) + " in data: " + json_data.decode("UTF-8"))
            else:
                log.error("Found errors: " + str(errors) + " in data: " + json_data)
            return False
        return True

    @staticmethod
    def topic_to_regex(topic):
        return re_escape(topic).replace(r'\+', '[^/]+').replace(r'\#', '.+')

    @staticmethod
    def regex_to_topic(regex):
        return regex.replace('[^/]+', '+').replace('.+', '#')

    @staticmethod
    def get_value(expression, body=None, value_type="string", get_tag=False, expression_instead_none=False):
        if isinstance(body, str):
            body = loads(body)
        if not expression:
            return ''
        positions = search(r'\${(?:(.*))}', expression)
        if positions is not None:
            p1 = positions.regs[-1][0]
            p2 = positions.regs[-1][1]
        else:
            p1 = 0
            p2 = len(expression)
        target_str = str(expression[p1:p2])
        if get_tag:
            return target_str
        full_value = None
        try:
            if isinstance(body, dict) and target_str.split()[0] in body:
                if value_type.lower() == "string":
                    full_value = (str(expression[0: max(p1 - 2, 0)]) +
                                  str(body[target_str.split()[0]]) +
                                  str(expression[p2 + 1:len(expression)]))
                else:
                    full_value = body.get(target_str.split()[0])
            elif isinstance(body, (dict, list)):
                try:
                    if " " in target_str:
                        target_str = '.'.join('"' + section_key + '"' if " " in section_key else section_key for section_key in target_str.split('.'))  # noqa
                    jsonpath_expression = TBUtility.JSONPATH_EXPRESSION_CACHE.get(target_str)
                    if jsonpath_expression is None:
                        jsonpath_expression = parse(target_str)
                        TBUtility.JSONPATH_EXPRESSION_CACHE[target_str] = jsonpath_expression
                    jsonpath_match = jsonpath_expression.find(body)
                    if jsonpath_match:
                        full_value = jsonpath_match[0].value
                except Exception as e:
                    log.debug(e)
            elif isinstance(body, (str, bytes)):
                search_result = search(expression, body)
                if search_result.groups():
                    full_value = search_result.group(0)
            if expression_instead_none and full_value is None:
                full_value = expression
        except Exception as e:
            log.exception(e)
        return full_value

    @staticmethod
    def get_values(expression, body=None, value_type="string", get_tag=False, expression_instead_none=False):
        expression_arr = findall(r'\$\{[${A-Za-z0-9. ^\]\[*_:"-]*\}', expression)

        values = [TBUtility.get_value(exp, body, value_type=value_type, get_tag=get_tag,
                                      expression_instead_none=expression_instead_none) for exp in expression_arr]

        if '${' not in expression:
            values.append(expression)

        return values

    @staticmethod
    def substitute_env_placeholders(value):
        missing_variables = []
        if '${' not in value:
            return value, missing_variables

        for variable in TBUtility.get_values(value, get_tag=True):
            variable_value = environ.get(variable)
            if variable_value is None:
                if variable not in missing_variables:
                    missing_variables.append(variable)
                continue
            value = value.replace('${' + variable + '}', variable_value)

        return value, missing_variables

    @staticmethod
    def replace_params_tags(text, data):
        if '${' in text:
            for item in text.split('/'):
                if '${' in item:
                    tag = '${' + TBUtility.get_value(item, data['data'], 'params', get_tag=True) + '}'
                    value = TBUtility.get_value(item, data['data'], 'params', expression_instead_none=True)
                    text = text.replace(tag, str(value))
        return text

    @staticmethod
    def replace_params_tags_from_rpc_request(text, rpc_request):
        data = {'data': rpc_request.params}
        return TBUtility.replace_params_tags(text, data)

    @staticmethod
    def get_dict_key_by_value(dictionary: dict, value):
        try:
            return next(key for key, val in dictionary.items() if val == value)
        except StopIteration:
            return None

    @staticmethod
    def str_to_bool(val) -> bool:
        if isinstance(val, bool):
            return val

        if isinstance(val, int):
            if val in (0, 1):
                return bool(val)
            raise ValueError(f"Invalid truth value (int): {val!r}")

        try:
            s = str(val).strip().lower()
        except Exception:
            raise ValueError(f"Cannot convert {val!r} to boolean")

        true_vals = {"y", "yes", "t", "true", "on", "1"}
        false_vals = {"n", "no", "f", "false", "off", "0"}

        if s in true_vals:
            return True
        if s in false_vals:
            return False

        raise ValueError(f"Invalid truth value: {val!r}")

    @staticmethod
    def convert_data_type(data, new_type, use_eval=False):
        current_type = type(data)
        # use 'in' check instead of equality for such case like 'str' and 'string'
        new_type = new_type.lower()
        if current_type.__name__ in new_type:
            return data

        evaluated_data = eval(data, globals(), {}) if use_eval else data
        try:
            if 'int' in new_type or 'long' in new_type:
                try:
                    # Going through float first would round integers above 2**53
                    return int(evaluated_data)
                except ValueError:
                    return int(float(evaluated_data))
            elif 'float' == new_type or 'double' == new_type:
                return float(evaluated_data)
            elif 'bool' in new_type:
                return TBUtility.str_to_bool(evaluated_data)
            else:
                return str(evaluated_data)
        except ValueError:
            return str(evaluated_data)

    @staticmethod
    def convert_key_to_datapoint_key(key, device_report_strategy, key_config, logger=None):
        key_report_strategy = None
        if device_report_strategy is not None:
            key_report_strategy = device_report_strategy
        if key_config.get(REPORT_STRATEGY_PARAMETER) is not None:
            try:
                key_report_strategy = ReportStrategyConfig(key_config.get(REPORT_STRATEGY_PARAMETER))
            except ValueError:
                if logger is not None:
                    logger.trace("Report strategy config is not specified for key %s", key)
        return DatapointKey(key, key_report_strategy)

    # Service methods

    @staticmethod
    def install_package(package, version="upgrade", force_install=False):
        from sys import executable, prefix, base_prefix, modules
        from subprocess import check_call
        import site
        from importlib import invalidate_caches, reload

        result = False
        installation_sign = "==" if ">=" not in version else ""

        if prefix != base_prefix:
            if force_install:
                result = check_call([executable, '-m', 'pip', 'install', package + '==' + version,
                                     '--timeout', '10', '--retries', '1', '--disable-pip-version-check'])
            elif version.lower() == "upgrade":
                result = check_call([executable, "-m", "pip", "install", package, "--upgrade"])
            else:
                if TBUtility.get_package_version(package) is None:
                    result = check_call([executable, "-m", "pip", "install", package + installation_sign + version])
        else:
            if force_install:
                result = check_call([executable, '-m', 'pip', 'install', package + '==' + version, "--user",
                                     '--timeout', '10', '--retries', '1', '--disable-pip-version-check'])
            elif version.lower() == "upgrade":
                result = check_call([executable, "-m", "pip", "install", package, "--upgrade", "--user"])
            else:
                if TBUtility.get_package_version(package) is None:
                    result = check_call(
                        [executable, "-m", "pip", "install", package + installation_sign + version, "--user"])

        # Because `pip` is running in a subprocess the newly installed modules and libraries are
        # not immediately available to the current runtime.
        # Refreshing sys.path fixes this. See:
        # https://stackoverflow.com/questions/4271494/what-sets-up-sys-path-with-python-and-when
        reload(site)
        reload(site)
        invalidate_caches()
        if package in modules:
            del modules[package]

        return result

    @staticmethod
    def get_package_version(package):
        from importlib.metadata import version
        try:
            return version(package)
        except Exception:
            return None

    @staticmethod
    def install_package_version(package, required_version):
        from importlib.metadata import distributions, packages_distributions
        from sys import modules
        from packaging.requirements import InvalidRequirement, Requirement
        from packaging.utils import canonicalize_name
        from packaging.version import InvalidVersion, Version

        installed_version = TBUtility.get_package_version(package)
        try:
            if installed_version is not None and Version(installed_version) == Version(required_version):
                return
        except InvalidVersion:
            pass

        package_name = canonicalize_name(package)
        if installed_version is not None:
            dependents = set()
            for distribution in distributions():
                for requirement_text in distribution.requires or []:
                    try:
                        requirement = Requirement(requirement_text)
                    except InvalidRequirement:
                        continue
                    if canonicalize_name(requirement.name) != package_name:
                        continue
                    if requirement.marker is not None and not requirement.marker.evaluate({'extra': ''}):
                        continue
                    if not requirement.specifier.contains(required_version, prereleases=True):
                        dependents.add(f"{distribution.metadata['Name']} ({requirement})")
            if dependents:
                log.error("%s %s is required, but installed packages need another version: %s - "
                          "installed version %s will be used",
                          package, required_version, ', '.join(sorted(dependents)), installed_version)
                return

        log.warning("%s %s is required, installed version: %s - installing...",
                    package, required_version, installed_version)
        try:
            TBUtility.install_package(package, required_version, force_install=installed_version is not None)
        except Exception as e:
            if installed_version is None:
                log.error("Failed to install %s %s, please check access to PyPI (internet connection or proxy): %s",
                          package, required_version, e)
                raise
            log.error("Failed to install %s %s, installed version %s will be used: %s",
                      package, required_version, installed_version, e)
            return

        top_level_modules = {name for name, dist_names in packages_distributions().items()
                             if package_name in map(canonicalize_name, dist_names)}
        for module_name in list(modules):
            if module_name.split('.')[0] in top_level_modules:
                del modules[module_name]

    @staticmethod
    def get_or_create_connector_id(connector_conf):
        connector_id = str(uuid4())
        if isinstance(connector_conf, dict):
            if connector_conf.get('id') is not None:
                connector_id = connector_conf['id']
        elif isinstance(connector_conf, str):
            start_find = connector_conf.find("{id_var_start}")
            end_find = connector_conf.find("{id_var_end}")
            if start_find > -1 and end_find > -1:
                connector_id = connector_conf[start_find + 13:end_find]
        return connector_id

    @staticmethod
    def generate_certificate(old_certificate_path, old_key_path, old_certificate=None):
        key = ec.generate_private_key(ec.SECP256R1())
        public_key = key.public_key()
        builder = x509.CertificateBuilder()
        builder = builder.subject_name(old_certificate.subject if old_certificate else x509.Name(
            [x509.NameAttribute(NameOID.COMMON_NAME, u'localhost'), ]))
        builder = builder.issuer_name(old_certificate.issuer if old_certificate else x509.Name(
            [x509.NameAttribute(NameOID.COMMON_NAME, u'localhost'), ]))
        builder = builder.not_valid_before(datetime.datetime.today() - datetime.timedelta(days=1))
        builder = builder.not_valid_after(datetime.datetime.today() + (datetime.timedelta(1, 0, 0) * 365))
        builder = builder.serial_number(x509.random_serial_number())
        builder = builder.public_key(public_key)
        certificate = builder.sign(private_key=key, algorithm=hashes.SHA256())

        cert = certificate.public_bytes(serialization.Encoding.PEM)
        with open(old_certificate_path, 'wb+') as f:
            f.write(cert)

        key = key.private_bytes(encoding=serialization.Encoding.PEM,
                                format=serialization.PrivateFormat.TraditionalOpenSSL,
                                encryption_algorithm=serialization.NoEncryption())
        with open(old_key_path, 'wb+') as f:
            f.write(key)

        return cert

    @staticmethod
    def check_certificate(certificate, key=None, generate_new=True, days_left=3):
        cert_detail = x509.load_pem_x509_certificate(open(certificate, 'rb').read())

        if cert_detail.not_valid_after - datetime.datetime.now() <= datetime.timedelta(days=days_left):
            if generate_new:
                return TBUtility.generate_certificate(certificate, key, cert_detail)
            else:
                return True

    @staticmethod
    def get_data_size(data):
        return len(dumps(data, option=OPT_NON_STR_KEYS))

    @staticmethod
    def update_main_config_with_env_variables(config):
        env_variables = TBUtility.get_service_environmental_variables()
        config['thingsboard'] = {**config['thingsboard'], **env_variables}
        return config

    @staticmethod
    def resolve_different_ts_formats(data: dict[str, Any] | list[dict[str, Any]], config: dict, logger, default_ts: bool = True):
        ts_field_expression = config.get('tsField')
        if ts_field_expression is not None:
            ts_field_full_path = None
            try:
                ts_field_full_path = TBUtility.get_value(ts_field_expression, data, get_tag=True)
                ts_field_key = ts_field_full_path.split('.')[-1]
                ts_field_key_value = TBUtility.find_ts_field_value(ts_field_key, data)

                if ts_field_key_value is not None:
                    parsed_configuration_data = parser.parse(ts_field_key_value, dayfirst=config.get('dayfirst', False),
                                                             yearfirst=config.get('yearfirst', False))
                    return int(parsed_configuration_data.timestamp() * 1000)
                return data.get(ts_field_expression)


            except Exception as e:
                logger.debug("Error while parsing timestamp %s: %s with configured tsField: %s",
                             ts_field_full_path, e, config['tsField'])

        if not default_ts:
            return None

        if isinstance(data, list):
            if not data:
                return None
            first = data[0]
            return first.get("ts", first.get("timestamp"))

        return data.get("ts", data.get("timestamp"))

    @staticmethod
    def find_ts_field_value(ts_field_name: str, data: dict):
        if data.get(ts_field_name) is not None:
            return data.get(ts_field_name)
        for key, value in data.items():
            if isinstance(value, dict):
                result = TBUtility.find_ts_field_value(ts_field_name, value)
                if result is not None:
                    return result

    @staticmethod
    def get_service_environmental_variables():
        env_variables = {
            'host': environ.get('host'),
            'port': int(environ.get('port')) if environ.get('port') else None,
            'type': environ.get('type'),
            'accessToken': environ.get('accessToken'),
            'caCert': environ.get('caCert'),
            'privateKey': environ.get('privateKey'),
            'cert': environ.get('cert'),
            'clientId': environ.get('clientId'),
            'password': environ.get('password'),
            'proxy_host': environ.get('proxy_host'),
            'proxy_port': int(environ.get('proxy_port')) if environ.get('proxy_port') else None
        }

        if platform_system() != 'Windows':
            env_variables['username'] = environ.get('username')
        elif environ.get('username') is not None and getuser().lower() != environ.get('username').lower():
            env_variables['username'] = environ.get('username')
        if environ.get('TB_GW_HOST'):
            env_variables['host'] = environ.get('TB_GW_HOST')
        if environ.get('TB_GW_PORT'):
            env_variables['port'] = int(environ.get('TB_GW_PORT'))
        if environ.get('TB_GW_PROXY_HOST'):
            env_variables['proxy_host'] = environ.get('TB_GW_PROXY_HOST')
        if environ.get('TB_GW_PROXY_PORT'):
            env_variables['proxy_port'] = int(environ.get('TB_GW_PROXY_PORT'))
        if environ.get('TB_GW_SECURITY_TYPE'):
            env_variables['type'] = environ.get('TB_GW_SECURITY_TYPE')
        if environ.get('TB_GW_ACCESS_TOKEN'):
            env_variables['accessToken'] = environ.get('TB_GW_ACCESS_TOKEN')
        if environ.get('TB_GW_CA_CERT'):
            env_variables['caCert'] = environ.get('TB_GW_CA_CERT')
        if environ.get('TB_GW_PRIVATE_KEY'):
            env_variables['privateKey'] = environ.get('TB_GW_PRIVATE_KEY')
        if environ.get('TB_GW_CERT'):
            env_variables['cert'] = environ.get('TB_GW_CERT')
        if environ.get('TB_GW_CLIENT_ID'):
            env_variables['clientId'] = environ.get('TB_GW_CLIENT_ID')
        if environ.get('TB_GW_USERNAME'):
            env_variables['username'] = environ.get('TB_GW_USERNAME')
        if environ.get('TB_GW_PASSWORD'):
            env_variables['password'] = environ.get('TB_GW_PASSWORD')

        if environ.get('TB_GW_RATE_LIMITS'):
            env_variables['rateLimits'] = environ.get('TB_GW_RATE_LIMITS')
            env_variables['messagesRateLimits'] = environ.get('TB_GW_RATE_LIMITS')
            env_variables['deviceMessagesRateLimits'] = environ.get('TB_GW_RATE_LIMITS')
            env_variables['deviceRateLimits'] = environ.get('TB_GW_RATE_LIMITS')
        if environ.get('TB_GW_DP_RATE_LIMITS'):
            env_variables['dpRateLimits'] = environ.get('TB_GW_DP_RATE_LIMITS')
            env_variables['deviceDpRateLimits'] = environ.get('TB_GW_DP_RATE_LIMITS')

        if environ.get('TB_GW_MESSAGES_RATE_LIMITS'):
            env_variables['messagesRateLimits'] = environ.get('TB_GW_MESSAGES_RATE_LIMITS')
        if environ.get('TB_GW_DEVICE_MESSAGES_RATE_LIMIT'):
            env_variables['deviceMessagesRateLimits'] = environ.get('TB_GW_DEVICE_MESSAGES_RATE_LIMIT')
        if environ.get('TB_GW_DEVICE_RATE_LIMITS'):
            env_variables['deviceRateLimits'] = environ.get('TB_GW_DEVICE_RATE_LIMITS')
        if environ.get('TB_GW_DEVICE_DP_RATE_LIMITS'):
            env_variables['deviceDpRateLimits'] = environ.get('TB_GW_DEVICE_DP_RATE_LIMITS')

        converted_env_variables = {}

        for (key, value) in env_variables.items():
            if value is not None:
                if key in SECURITY_VAR:
                    if not converted_env_variables.get('security'):
                        converted_env_variables['security'] = {}

                    converted_env_variables['security'][key] = value
                else:
                    converted_env_variables[key] = value

        return converted_env_variables

    @staticmethod
    def get_provisioning_configuration_from_envs() -> dict:
        provision_request = {}
        provisioning_device_key = environ.get('TB_GW_PROVISIONING_DEVICE_KEY')
        provisioning_device_secret = environ.get('TB_GW_PROVISIONING_DEVICE_SECRET')
        if provisioning_device_key and provisioning_device_secret:
            provision_request['provisionDeviceKey'] = provisioning_device_key
            provision_request['provisionDeviceSecret'] = provisioning_device_secret

            provisioning_device_name = environ.get('TB_GW_PROVISIONING_DEVICE_NAME')
            provisioning_device_access_token = environ.get('TB_GW_PROVISIONING_DEVICE_ACCESS_TOKEN')
            provisioning_device_username = environ.get('TB_GW_PROVISIONING_DEVICE_USERNAME')
            provisioning_device_password = environ.get('TB_GW_PROVISIONING_DEVICE_PASSWORD')
            provisioning_device_client_id = environ.get('TB_GW_PROVISIONING_DEVICE_CLIENT_ID')
            provisioning_device_ca_cert_filename = environ.get('TB_GW_PROVISIONING_DEVICE_CA_CERT_FILENAME')

            if provisioning_device_name is not None:
                provision_request["deviceName"] = provisioning_device_name

            if provisioning_device_access_token is not None:
                provision_request["access_token"] = provisioning_device_access_token
                provision_request["type"] = "ACCESS_TOKEN"
            elif (provisioning_device_username is not None
                  or provisioning_device_password is not None
                  or provisioning_device_client_id is not None):
                provision_request["username"] = provisioning_device_username
                provision_request["password"] = provisioning_device_password
                provision_request["client_id"] = provisioning_device_client_id
                provision_request["type"] = "MQTT_BASIC"
            elif provisioning_device_ca_cert_filename is not None:
                provision_request["caCert"] = provisioning_device_ca_cert_filename
                provision_request["type"] = "X509_CERTIFICATE"
        else:
            log.debug("Provisioning device key or secret is not set. Skipping provisioning credentials.")
        return provision_request

    @staticmethod
    def while_thread_alive(thread, timeout=10) -> bool:
        start_time = monotonic()

        while thread.is_alive():
            if monotonic() - start_time > timeout:
                return True

            sleep(.1)

        return False

    @staticmethod
    def kebab_case_to_camel_case(snake_str: str) -> str:
        components = snake_str.split('-')
        return components[0] + ''.join(x.title() for x in components[1:]) if len(components) > 1 else components[0]
