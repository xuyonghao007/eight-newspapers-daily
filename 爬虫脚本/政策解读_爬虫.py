# -*- coding: utf-8 -*-
"""
中国政府网「政策解读」子模块（独立运行，也可由八大报纸日报自动调用）

数据源:
    列表  https://www.gov.cn/zhengce/jiedu/ZCJD_QZ.json   （全量清单，实时）
    正文  https://www.gov.cn/zhengce/YYYYMM/content_xxxx.htm 的 #UCAP-CONTENT

存储:
    数据/政策解读/2026/2026-12-02.csv     # 按发布日期每日一张表

字段:
    标题 / 副标题 / 发布日期 / 来源 / 摘要 / 正文 / 字数 / 链接 / 采集时间

用法:
    python 政策解读_爬虫.py                        # 抓今天新增
    python 政策解读_爬虫.py --date 2026-12-01
    python 政策解读_爬虫.py --days 30              # 补最近 30 天
    python 政策解读_爬虫.py --since 2026-01-01     # 从某天补到昨天（历史回填）
    python 政策解读_爬虫.py --no-body              # 只存标题，不抓正文
"""
import os
import sys
import csv
import re
import time
import json
import argparse
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from bs4 import BeautifulSoup

sys.dont_write_bytecode = True

LIST_URL = 'https://www.gov.cn/zhengce/jiedu/ZCJD_QZ.json'
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_DIR = os.path.join(BASE_DIR, '数据', '政策解读')
FIELDS = ['标题', '副标题', '发布日期', '来源', '摘要', '正文', '字数', '链接', '采集时间']
HEADERS = {
    'User-Agent': ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                   '(KHTML, like Gecko) Chrome/120.0 Safari/537.36'),
    'Referer': 'https://www.gov.cn/zhengce/jiedu/index.htm',
}
DROP_LINES = {'扫一扫在手机打开当前页', '打印', '字号：', '默认', '大', '超大', '|'}
JOBS = 8


def log(msg, *args):
    print(datetime.now().strftime('%H:%M:%S') + ' ' + (msg % args if args else msg), flush=True)


def fetch(url, tries=3, timeout=30):
    for i in range(tries):
        try:
            r = requests.get(url, headers=HEADERS, timeout=timeout)
            if r.status_code == 200:
                r.encoding = r.apparent_encoding if 'charset' not in r.headers.get('Content-Type', '') else 'utf-8'
                return r.text
        except Exception:
            pass
        if i + 1 < tries:
            time.sleep(1 + i)
    return ''


def clean(s):
    return re.sub(r'\s+', ' ', (s or '')).strip()


def clean_body(text):
    lines = [x.strip() for x in (text or '').split('\n') if x.strip()]
    lines = [x for x in lines if x not in DROP_LINES]
    return '\n'.join(lines).strip()


def is_article(url):
    return bool(url) and url.endswith('.htm') and 'index.htm' not in url and '/zhuanti/' not in url


def load_list():
    raw = fetch(LIST_URL, tries=3, timeout=60)
    if not raw:
        log('列表拉取失败')
        return []
    try:
        return json.loads(raw)
    except Exception:
        return []


def parse_item(item, with_body=True):
    url = item.get('URL') or ''
    title = clean(item.get('TITLE'))
    if not title:
        return None
    rec = {
        '标题': title,
        '副标题': clean(item.get('SUB_TITLE')),
        '发布日期': (item.get('DOCRELPUBTIME') or '')[:10],
        '来源': '',
        '摘要': '',
        '正文': '',
        '字数': 0,
        '链接': url,
        '采集时间': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
    }
    if not with_body or not is_article(url):
        return rec
    html = fetch(url)
    if not html:
        return rec
    soup = BeautifulSoup(html, 'html.parser')

    node = soup.select_one('#UCAP-CONTENT') or soup.select_one('.pages_content')
    if node:
        for tag in node.find_all(['script', 'style', 'iframe']):
            tag.decompose()
        rec['正文'] = clean_body(node.get_text('\n', strip=True))
        rec['字数'] = len(rec['正文'])
        rec['摘要'] = rec['正文'][:150]

    meta = soup.select_one('.pages-date')
    if meta:
        txt = clean(meta.get_text(' ', strip=True))
        m = re.search(r'来源[：:]\s*(.+?)\s*(?:字号|打印|\|)', txt)
        if m:
            rec['来源'] = clean(m.group(1))
        elif re.search(r'\d{4}-\d{2}-\d{2}', txt):
            rec['来源'] = '中国政府网'
    return rec


def read_existing(path):
    if not os.path.exists(path):
        return []
    try:
        with open(path, encoding='utf-8-sig', newline='') as fh:
            return list(csv.DictReader(fh))
    except Exception:
        return []


def write_day(day, new_rows):
    path = os.path.join(OUT_DIR, day[:4], f'{day}.csv')
    rows = read_existing(path)
    seen = {r.get('链接') for r in rows}
    added = [r for r in new_rows if r['链接'] not in seen]
    if not added:
        return 0
    rows.extend(added)
    rows.sort(key=lambda r: (r.get('发布日期') or '', r.get('标题') or ''))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8-sig', newline='') as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS, extrasaction='ignore')
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, '') for k in FIELDS})
    os.replace(tmp, path)
    return len(added)


def main():
    p = argparse.ArgumentParser(description='中国政府网政策解读抓取')
    p.add_argument('--date', help='抓指定日期（YYYY-MM-DD），默认今天')
    p.add_argument('--days', type=int, default=0, help='补最近 N 天（含今天）')
    p.add_argument('--until', help='配合 --days 使用，指定区间的结束日（默认今天）')
    p.add_argument('--since', help='从该日期补到昨天（历史回填）')
    p.add_argument('--no-body', action='store_true', help='只存标题，不抓正文')
    p.add_argument('--jobs', type=int, default=JOBS)
    args = p.parse_args()

    with_body = not args.no_body
    today = datetime.now().strftime('%Y-%m-%d')
    anchor = datetime.strptime(args.until or today, '%Y-%m-%d')

    if args.since:
        start = datetime.strptime(args.since, '%Y-%m-%d')
        end = anchor - timedelta(days=1)
    elif args.days:
        start = anchor - timedelta(days=args.days - 1)
        end = anchor
    else:
        start = end = datetime.strptime(args.date or today, '%Y-%m-%d')
    start_s, end_s = start.strftime('%Y-%m-%d'), end.strftime('%Y-%m-%d')

    items = load_list()
    if not items:
        return 1
    picked = [x for x in items if start_s <= (x.get('DOCRELPUBTIME') or '')[:10] <= end_s]
    log('清单 %s 条，区间 %s ~ %s 命中 %s 条', len(items), start_s, end_s, len(picked))
    if not picked:
        return 0

    records = []
    with ThreadPoolExecutor(max_workers=max(1, args.jobs)) as pool:
        futures = [pool.submit(parse_item, x, with_body) for x in picked]
        for fut in as_completed(futures):
            try:
                r = fut.result()
                if r and r['发布日期']:
                    records.append(r)
            except Exception:
                pass

    by_day = {}
    for r in records:
        by_day.setdefault(r['发布日期'], []).append(r)

    total = 0
    for day in sorted(by_day):
        n = write_day(day, by_day[day])
        total += n
        if n:
            log('%s 新增 %s 条', day, n)
    log('完成：区间 %s ~ %s 新增 %s 条', start_s, end_s, total)
    return 0


if __name__ == '__main__':
    sys.exit(main())
