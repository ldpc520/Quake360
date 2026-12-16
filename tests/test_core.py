"""单元测试：覆盖配置校验、Quake 频道解析、ISP 翻译、播放列表判定。

运行方式（在项目根目录，使用已装依赖的 venv）：
    venv/Scripts/python.exe -m unittest discover -s tests -v
或直接：
    venv/Scripts/python.exe tests/test_core.py
"""
import configparser
import os
import sys
import unittest

# 将项目根目录加入模块搜索路径，便于 import 业务模块
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import config_manager
import quake_scraper
import validator


class TestConfigManager(unittest.TestCase):
    def test_validate_multicast_ok(self):
        self.assertEqual(
            config_manager._validate_multicast('239.77.0.129:5146'),
            '239.77.0.129:5146',
        )

    def test_validate_multicast_non_multicast_ip(self):
        with self.assertRaises(ValueError):
            config_manager._validate_multicast('8.8.8.8:80')

    def test_validate_multicast_no_colon(self):
        with self.assertRaises(ValueError):
            config_manager._validate_multicast('239.77.0.129')

    def test_validate_multicast_port_out_of_range(self):
        with self.assertRaises(ValueError):
            config_manager._validate_multicast('239.77.0.129:70000')

    def test_validate_multicast_bad_ip(self):
        with self.assertRaises(ValueError):
            config_manager._validate_multicast('256.0.0.1:80')

    def test_normalize_validate_hours_single(self):
        self.assertEqual(config_manager._normalize_validate_hours('3'), '3')

    def test_normalize_validate_hours_multi(self):
        self.assertEqual(
            config_manager._normalize_validate_hours('3,8,16'), '3,8,16'
        )

    def test_normalize_validate_hours_dedup(self):
        self.assertEqual(
            config_manager._normalize_validate_hours('3,3,8'), '3,8'
        )

    def test_normalize_validate_hours_non_digit(self):
        with self.assertRaises(ValueError):
            config_manager._normalize_validate_hours('a')

    def test_normalize_validate_hours_out_of_range(self):
        with self.assertRaises(ValueError):
            config_manager._normalize_validate_hours('25')

    def test_normalize_validate_hours_empty(self):
        with self.assertRaises(ValueError):
            config_manager._normalize_validate_hours('')

    def test_parse_int_setting_in_range(self):
        self.assertEqual(
            config_manager._parse_int_setting(
                {'x': '5'}, 'x', '标签', 1, 10
            ),
            5,
        )

    def test_parse_int_setting_below_min(self):
        with self.assertRaises(ValueError):
            config_manager._parse_int_setting({'x': '0'}, 'x', '标签', 1, 10)

    def test_parse_int_setting_above_max(self):
        with self.assertRaises(ValueError):
            config_manager._parse_int_setting({'x': '11'}, 'x', '标签', 1, 10)

    def test_parse_int_setting_not_int(self):
        with self.assertRaises(ValueError):
            config_manager._parse_int_setting({'x': 'abc'}, 'x', '标签', 1, 10)

    def test_get_regions_new_format(self):
        cp = configparser.ConfigParser()
        cp.read_string('[regions]\n广东 = 239.77.0.129:5146\n')
        regions = config_manager.get_regions(cp)
        self.assertIn('广东', regions)
        self.assertEqual(regions['广东']['multicast'], '239.77.0.129:5146')

    def test_get_regions_legacy_format(self):
        cp = configparser.ConfigParser()
        cp.read_string('[regions]\n标签 = 四川 | 239.94.2.52:5140\n')
        regions = config_manager.get_regions(cp)
        self.assertIn('四川', regions)
        self.assertEqual(regions['四川']['multicast'], '239.94.2.52:5140')

    def test_get_sources_parsing(self):
        cp = configparser.ConfigParser()
        cp.read_string(
            '[sources]\n'
            '组播udpxy = 组播 | service.http.server:"udpxy" | | true\n'
            '智慧光迅 = 酒店 | response:"ZHGXTV" | http://{ip}:{port}/x.txt | false\n'
        )
        sources = config_manager.get_sources(cp)
        by_name = {s['name']: s for s in sources}
        self.assertEqual(by_name['组播udpxy']['type'], '组播')
        self.assertTrue(by_name['组播udpxy']['enabled'])
        self.assertEqual(
            by_name['智慧光迅']['channel_api'], 'http://{ip}:{port}/x.txt'
        )
        self.assertFalse(by_name['智慧光迅']['enabled'])


class TestQuakeScraper(unittest.TestCase):
    def test_build_query_with_province(self):
        self.assertEqual(
            quake_scraper.build_query('广东'),
            'service.http.server:"udpxy" AND province_cn:"广东"',
        )

    def test_build_query_empty(self):
        self.assertEqual(
            quake_scraper.build_query(''), 'service.http.server:"udpxy"'
        )

    def test_fill_query_substitutes(self):
        q = quake_scraper.fill_query(
            'response:"x" AND province_cn:"{province}"', province='广东'
        )
        self.assertEqual(q, 'response:"x" AND province_cn:"广东"')

    def test_fill_query_drops_unprovided_dimension(self):
        q = quake_scraper.fill_query(
            'response:"x" AND province_cn:"{province}" AND city_cn:"{city}"',
            province='广东',
        )
        self.assertEqual(q, 'response:"x" AND province_cn:"广东"')

    def test_fill_query_no_placeholder(self):
        q = quake_scraper.fill_query('service.http.server:"udpxy"', province='')
        self.assertEqual(q, 'service.http.server:"udpxy"')

    def test_parse_smartdesktop_list(self):
        obj = [{'name': 'CCTV1', 'url': 'http://a/1.m3u8'}]
        self.assertEqual(
            quake_scraper.parse_smartdesktop(obj),
            [('CCTV1', 'http://a/1.m3u8')],
        )

    def test_parse_smartdesktop_data_key(self):
        obj = {'data': [{'title': 'x', 'playurl': 'u'}]}
        self.assertEqual(quake_scraper.parse_smartdesktop(obj), [('x', 'u')])

    def test_parse_smartdesktop_empty(self):
        self.assertEqual(quake_scraper.parse_smartdesktop(None), [])
        self.assertEqual(quake_scraper.parse_smartdesktop('not a dict'), [])

    def test_parse_zhgxtv_comma(self):
        text = 'CCTV1,http://a/1.m3u8\n#comment\nCCTV2\thttp://b/2.m3u8'
        out = quake_scraper.parse_zhgxtv(text)
        self.assertIn(('CCTV1', 'http://a/1.m3u8'), out)
        self.assertIn(('CCTV2', 'http://b/2.m3u8'), out)

    def test_parse_zhgxtv_trailing_meta(self):
        text = 'CCTV1,type,http://a/1.m3u8'
        self.assertEqual(
            quake_scraper.parse_zhgxtv(text), [('CCTV1,type', 'http://a/1.m3u8')]
        )

    def test_norm_channel_url_relative(self):
        self.assertEqual(
            quake_scraper._norm_channel_url('/udp/x', '1.2.3.4', '8080'),
            'http://1.2.3.4:8080/udp/x',
        )

    def test_norm_channel_url_default_host(self):
        self.assertEqual(
            quake_scraper._norm_channel_url(
                'http://10.8.8.200:8080/udp/x', '1.2.3.4', '8080'
            ),
            'http://1.2.3.4:8080/udp/x',
        )

    def test_norm_channel_url_protocol_relative(self):
        self.assertEqual(
            quake_scraper._norm_channel_url('//h/x', '1.2.3.4', '8080'),
            'http://h/x',
        )

    def test_norm_channel_url_passthrough(self):
        self.assertEqual(
            quake_scraper._norm_channel_url(
                'http://1.2.3.4:8080/y', '1.2.3.4', '8080'
            ),
            'http://1.2.3.4:8080/y',
        )

    def test_translate_isp_mapped(self):
        self.assertEqual(quake_scraper._translate_isp('China Telecom'), '中国电信')
        self.assertEqual(quake_scraper._translate_isp('China Mobile'), '中国移动')

    def test_translate_isp_unmapped_latin(self):
        self.assertEqual(quake_scraper._translate_isp('Tencent Cloud'), '')

    def test_translate_isp_chinese_passthrough(self):
        self.assertEqual(quake_scraper._translate_isp('中国电信'), '中国电信')

    def test_translate_isp_empty(self):
        self.assertEqual(quake_scraper._translate_isp(''), '')


class TestValidator(unittest.TestCase):
    def test_is_playlist_url_by_suffix(self):
        self.assertTrue(validator._is_playlist_url('http://a/1.m3u8', 'text/plain'))

    def test_is_playlist_url_by_ctype(self):
        self.assertTrue(
            validator._is_playlist_url(
                'http://a/x', 'application/vnd.apple.mpegurl'
            )
        )

    def test_is_playlist_url_negative(self):
        self.assertFalse(
            validator._is_playlist_url('http://a/x', 'text/plain')
        )


if __name__ == '__main__':
    unittest.main(verbosity=2)
