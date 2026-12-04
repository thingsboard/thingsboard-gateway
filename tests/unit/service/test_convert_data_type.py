from unittest import TestCase, main

from thingsboard_gateway.tb_utility.tb_utility import TBUtility


class TestConvertDataType(TestCase):

    def test_large_integer_string_keeps_precision(self):
        self.assertEqual(TBUtility.convert_data_type('9007199254740993', 'int'), 9007199254740993)

    def test_int64_max_string_is_not_rounded_up(self):
        self.assertEqual(TBUtility.convert_data_type('9223372036854775807', 'long'), 9223372036854775807)

    def test_large_integer_value_keeps_precision(self):
        self.assertEqual(TBUtility.convert_data_type(9007199254740993, 'long'), 9007199254740993)

    def test_decimal_string_is_truncated_to_int(self):
        self.assertEqual(TBUtility.convert_data_type('1.5', 'int'), 1)

    def test_exponent_string_is_converted_to_int(self):
        self.assertEqual(TBUtility.convert_data_type('1e3', 'int'), 1000)

    def test_not_a_number_falls_back_to_string(self):
        self.assertEqual(TBUtility.convert_data_type('abc', 'int'), 'abc')


if __name__ == '__main__':
    main()
