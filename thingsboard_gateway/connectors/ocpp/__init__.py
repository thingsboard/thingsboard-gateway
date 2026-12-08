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

from sys import version_info

from thingsboard_gateway.tb_utility.tb_utility import TBUtility

if version_info < (3, 11):
    raise ImportError(f"OCPP connector requires Python 3.11 or higher, "
                      f"current version is {version_info[0]}.{version_info[1]}")

TBUtility.install_package_version('ocpp', '2.1.0')
TBUtility.install_package_version('websockets', '17.1')
