from re import fullmatch
from unittest import TestCase, main

from paho.mqtt.client import topic_matches_sub

from thingsboard_gateway.tb_utility.tb_utility import TBUtility

CASES = [
    ('sensor/data/#', 'sensor/data/room1', True),
    ('sensor/data/#', 'sensor/data/room1/temp', True),
    ('sensor/data/#', 'sensor/data/', True),
    ('sensor/data/#', 'sensor/data', True),
    ('sensor/data/#', 'sensor/database', False),
    ('sensor/data/#', 'sensor/dat', False),
    ('sensor/#', 'sensor', True),
    ('sensor/#', 'sensors', False),
    ('#', 'sensor/data', True),
    ('#', '/', True),
    ('+/#', 'sensor', True),
    ('+/#', '/data', True),
    ('sensor/+/data', 'sensor/room1/data', True),
    ('sensor/+/data', 'sensor//data', True),
    ('sensor/+/data', 'sensor/room1/temp/data', False),
    ('sensor/+/data', 'sensor/data', False),
    ('sensor/+', 'sensor/', True),
    ('sensor/+', 'sensor', False),
    ('+', 'sensor', True),
    ('+', '/sensor', False),
    ('/+', '/sensor', True),
    ('sensor (1)/data.raw/#', 'sensor (1)/data.raw', True),
    ('sensor (1)/data.raw/#', 'sensor (1)/dataXraw/room1', False),
    ('$share/gateways/sensor/data/#', 'sensor/data', True),
    ('$share/gateways/sensor/data/#', 'sensor/data/', True),
    ('$share/gateways/+/data', 'sensor/data', True),
]


class TestTopicToRegex(TestCase):

    def test_filters_match_topics_as_mqtt_specification_requires(self):
        for topic_filter, topic, expected in CASES:
            with self.subTest(topic_filter=topic_filter, topic=topic):
                self.assertEqual(fullmatch(TBUtility.topic_to_regex(topic_filter), topic) is not None, expected)

    def test_expected_results_agree_with_paho_matcher(self):
        for topic_filter, topic, expected in CASES:
            plain_filter = topic_filter.split('/', 2)[2] if topic_filter.startswith('$share/') else topic_filter
            with self.subTest(topic_filter=topic_filter, topic=topic):
                self.assertEqual(topic_matches_sub(plain_filter, topic), expected)


if __name__ == '__main__':
    main()
