import ast
from abc import ABC, abstractmethod
import asyncio
import base64
from datetime import datetime, timedelta, timezone
import logging
from pathlib import Path
import re
import sys
import unittest
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup
from curl_cffi import AsyncSession
import yaml
import curl_cffi

BASE = 'https://quasarzone.com/bbs/qb_saleinfo'
ROOT = Path(__file__).resolve().parent if '__file__' in globals() and __file__ != '<stdin>' else Path.cwd()
LIVE = '--live' in sys.argv
if LIVE:
    sys.argv.remove('--live')


def load_component(folder):
    # Load the production classes without initializing Redis, dotenv or file logs.
    path = ROOT / folder / (folder + '.py')
    tree = ast.parse(path.read_text(encoding='utf-8'))
    definitions = [node for node in tree.body if getattr(node, 'name', '') in
                   ('PAGES', 'QUASAR_ZONE', 'normalize_comment_count')]
    scope = dict(globals(), SELECTORS=yaml.safe_load((path.parent / 'selectors.yaml').read_text()),
                 QUASAR_ZONE_LINK=BASE, logger=logging.getLogger(folder))
    exec(compile(ast.Module(body=definitions, type_ignores=[]), str(path), 'exec'), scope)
    return scope['QUASAR_ZONE']()


def soup(html):
    return BeautifulSoup(html, 'html.parser')


class QuasarZoneTest(unittest.TestCase):
    def test_scanner_extracts_deals_and_trends_but_not_promoted_rows(self):
        scanner = load_component('scanner')
        scanner.get_bs4_soup = lambda _: soup('''<div class="v2-list">
          <div class="v2-list-row v2-list-row--hotdeal"><a class="subject-link" href="/bbs/qb_saleinfo/views/101">Deal</a><span class="ctn-count qc-count-comment">30</span></div>
          <div class="v2-list-row v2-list-row--hotdeal"><a class="subject-link" href="/bbs/qb_saleinfo/views/102">Deal</a></div>
          <div class="v2-list-row v2-list-row--hotdeal v2-partner-row"><a class="subject-link" href="/bbs/qb_partnersaleinfo/views/103">Partner</a></div></div>''')
        scanner.get_item_links()
        self.assertEqual(scanner.item_link_list, [BASE + '/views/101', BASE + '/views/102'])
        self.assertEqual(scanner.trend_item_link_list, [BASE + '/views/101'])

    def test_scanner_reports_unrecognized_markup_as_failure(self):
        scanner = load_component('scanner')
        scanner.get_bs4_soup = lambda _: soup('<html><title>Unexpected response</title></html>')
        with self.assertRaisesRegex(ValueError, 'QuasarZone'):
            scanner.get_item_links()

    def test_scanner_reports_http_failure_before_parsing(self):
        from types import SimpleNamespace
        from unittest.mock import patch
        scanner = load_component('scanner')
        with patch.object(curl_cffi, 'get', return_value=SimpleNamespace(status_code=503, text='<html></html>')):
            with self.assertRaisesRegex(ValueError, 'QuasarZone HTTP 503'):
                scanner.get_item_links()

    def test_crawler_extracts_updated_detail_markup(self):
        link = BASE + '/views/101'
        title = '[디지털] 샘플 상품'
        encoded = base64.b64encode(b'https://example.com/product').decode()
        html = f'''<meta property="og:title" content="{title}">
          <span class="v2-view-head__time">6분 전</span>
          <table class="market-info-view-table"><tr><th>링크</th><td><a href="javascript:goToLink('{encoded}');">Link</a></td></tr>
          <tr><th>판매처</th><td>예시몰</td></tr><tr><th>가격</th><td>￦ 12,000</td></tr>
          <tr><th>배송/직배</th><td>무료</td></tr></table><div class="view-content">상세 설명</div>'''
        result = self.crawl(link, soup(html))
        self.assertEqual({k: result[k] for k in ('item_name','category','shopping_mall','shopping_mall_link','price','delivery','content')},
                         dict(item_name='샘플 상품', category='디지털', shopping_mall='예시몰',
                              shopping_mall_link='https://example.com/product', price='￦ 12,000', delivery='무료', content='상세 설명'))
        self.assertNotIn('.', result['created_at'])  # The Discord bot normalizes dots to hyphens.
        elapsed = datetime.now(timezone.utc) - datetime.fromisoformat(result['created_at'])
        self.assertTrue(timedelta(minutes=5) <= elapsed <= timedelta(minutes=7), elapsed)

    def test_crawler_does_not_fetch_quasarzone_details_concurrently(self):
        crawler = load_component('crawler')
        pending = []

        async def fetch(url):
            self.assertFalse(pending, 'QuasarZone should not receive concurrent detail requests')
            pending.append(url)
            await asyncio.sleep(0)
            pending.pop()

        crawler.get_bs4_soup = fetch
        asyncio.run(crawler.crawling([BASE + '/views/101', BASE + '/views/102']))

    def crawl(self, link, document):
        crawler = load_component('crawler')
        output = []
        async def fetch(_):
            return document
        async def capture(payload):
            output.append(payload)
        crawler.get_bs4_soup = fetch
        crawler.pub_item_links = capture
        asyncio.run(crawler.crawling([link]))
        self.assertEqual(len(output), 1)
        return output[0]

    @unittest.skipUnless(LIVE, 'manual public HTML probe')
    def test_live_list_and_detail_without_publishing(self):
        scanner = load_component('scanner')
        scanner.get_item_links()
        self.assertGreater(len(scanner.item_link_list), 0)
        self.assertTrue(all('/qb_saleinfo/views/' in urlsplit(u).path for u in scanner.item_link_list))
        crawler = load_component('crawler')
        output = []

        async def capture(payload):
            output.append(payload)

        async def crawl_details():
            crawler.pub_item_links = capture
            async with crawler:
                await crawler.crawling(scanner.item_link_list[:3])

        asyncio.run(crawl_details())
        self.assertEqual(len(output), 3)
        for data in output:
            self.assertNotIn('err', (data['item_name'], data['created_at'], data['category']))
            self.assertNotEqual(data['content'], 'err')
        print(f'Live: {len(scanner.item_link_list)} deals, {len(scanner.trend_item_link_list)} trends, 3 details parsed; no publish')


if __name__ == '__main__':
    unittest.main(verbosity=2)
