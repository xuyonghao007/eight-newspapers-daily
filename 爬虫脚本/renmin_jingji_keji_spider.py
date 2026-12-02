# -*- coding: utf-8 -*-
"""
人民网 经济·科技 频道爬虫（历史回溯 + 每日增量）
频道首页: http://finance.people.com.cn/index1.html#fy01

两种发现方式:
1. search  检索接口 search.people.cn 按日全量拉取，再按域名过滤 finance.people.com.cn / scitech.people.com.cn
           —— 用于历史回溯，索引覆盖约 2021-11 至今
2. list    频道列表页 index1~6.html 的 滚动/经济/科技 栏目 + 经济频道 GB/70846/index1~12
           —— 用于每日增量补充（栏目归类更准）

统一行为:
  * 抓取正文全文（标题/发布时间/来源/责编/正文）
  * 按发布日期分日存储: 数据/日度/YYYY/YYYY-MM-DD.csv
  * 汇总表: 数据/汇总_全部.csv
  * 已入库链接自动跳过（可反复运行，幂等）

用法:
    # 历史回溯（默认 2021-11-01 ~ 今天）
    python renmin_jingji_keji_spider.py --mode history
    python renmin_jingji_keji_spider.py --mode history --start 2024-01-01 --end 2024-12-31

    # 每日增量（当日 + 前一日，同时用检索接口与列表页，二者取并集）
    python renmin_jingji_keji_spider.py --mode daily

    # 其他参数
    --no-body        只存标题/摘要，不抓正文（速度极快）
    --jobs 6         正文抓取并发数
    --pages 6        列表页分页数量
    --lookback 2     每日增量回溯天数
"""

import argparse
import csv
import logging
import os
import re
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta

import requests
from bs4 import BeautifulSoup

BASE_URL = 'http://finance.people.com.cn/'
SEARCH_API = 'http://search.people.cn/search-platform/front/search'
HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
    'Connection': 'keep-alive',
}
SEARCH_HEADERS = {**HEADERS, 'Accept': 'application/json, text/plain, */*',
                  'Content-Type': 'application/json;charset=UTF-8',
                  'Origin': 'http://search.people.cn', 'Referer': 'http://search.people.cn/'}

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DAILY_DIR = os.path.join(ROOT_DIR, '数据', '日度')
SUMMARY_CSV = os.path.join(ROOT_DIR, '数据', '汇总_全部.csv')

# 允许的域名（经济·科技 相关）
ALLOWED_DOMAINS = ('finance.people.com.cn', 'scitech.people.com.cn')

# 检索接口：中文新闻几乎必含「的」「年」，两词并集可覆盖全部频道文章
SEARCH_KEYWORDS = ['的', '年']
SEARCH_LIMIT = 1500          # 接口单页上限
HISTORY_START = '2021-11-01'  # 索引最早约 2021-11（更早为空）

FIELDS = ['发布日期', '发布时间', '标题', '栏目', '主题类别', '分类标签',
          '来源', '责编', '摘要', '正文', '链接', '发现方式', '采集时间']

# 列表页栏目顺序（headingNews 区块顺序）
TAB_NAMES = ['滚动', '经济', '科技', '生态', '美丽乡村']
KEEP_TABS = {'滚动', '经济', '科技'}
TAB_PRIORITY = {'经济': 3, '科技': 3, '滚动': 2, '生态': 1, '美丽乡村': 1}

TECH_KEYWORDS = [
    '科技', '技术', '人工智能', 'AI', '算力', '芯片', '半导体', '机器人', '数字化',
    '数字', '量子', '5G', '6G', '互联网', '软件', '通信', '卫星', '航天', '航空',
    '研发', '专利', '智能', '数据', '算法', '大模型', '创新',
]

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)
WRITE_LOCK = threading.Lock()

# 同时写入运行日志，便于计划任务无人值守时排查
LOG_FILE = os.path.join(ROOT_DIR, '数据', '运行日志.txt')
os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
_file_handler = logging.FileHandler(LOG_FILE, mode='a', encoding='utf-8')
_file_handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
logger.addHandler(_file_handler)


# ---------------------------------------------------------------- 基础工具
def fetch(url, retries=3, headers=None, timeout=30):
    for attempt in range(retries):
        try:
            resp = requests.get(url, headers=headers or HEADERS, timeout=timeout)
            if resp.status_code == 200:
                # 2024 年及以前的旧模板为 GB2312，2025 年起改为 UTF-8
                m = re.search(rb'charset=["\']?([\w-]+)', resp.content[:3000])
                enc = m.group(1).decode('ascii', 'ignore').lower() if m else 'utf-8'
                if enc in ('gb2312', 'gbk'):
                    enc = 'gb18030'
                return resp.content.decode(enc, errors='replace')
            logger.debug('HTTP %s: %s', resp.status_code, url)
        except Exception as exc:
            logger.debug('请求失败(%s/%s): %s - %s', attempt + 1, retries, url, exc)
            time.sleep(1.5 * (attempt + 1))
    return None


def normalize_url(href):
    if not href:
        return ''
    if href.startswith('//'):
        return 'http:' + href
    if href.startswith('http://') or href.startswith('https://'):
        return href
    return BASE_URL.rstrip('/') + '/' + href.lstrip('/')


def date_from_url(url):
    m = re.search(r'/n1/(\d{4})/(\d{2})(\d{2})/', url)
    return f'{m.group(1)}-{m.group(2)}-{m.group(3)}' if m else ''


def clean_text(text):
    if not isinstance(text, str):
        return ''
    return re.sub(r'<[^>]+>', '', text).replace('\u3000', ' ').strip()


def classify_theme(labels, text):
    """判定主题类别：经济 / 科技"""
    if '科技' in labels:
        return '科技'
    if '经济' in labels:
        return '经济'
    for kw in TECH_KEYWORDS:
        if kw in text:
            return '科技'
    return '经济'


def parse_labels(belongs_name, url):
    """把 belongsName（如 '经济·科技#科技#滚动'）解析为标签列表"""
    raw = (belongs_name or '').replace('#', '|')
    labels = [x for x in raw.split('|') if x and x not in ('经济·科技', '经济 科技')]
    if 'scitech.people.com.cn' in url and '科技' not in labels:
        labels.append('科技')
    return labels


def tab_from_labels(labels, url=''):
    if '科技' in labels or 'scitech.people.com.cn' in url:
        return '科技'
    if '经济' in labels:
        return '经济'
    if '滚动' in labels:
        return '滚动'
    return '经济·科技'


def ms_of(date_str):
    return int(datetime.strptime(date_str, '%Y-%m-%d').timestamp() * 1000)


# ---------------------------------------------------------------- 发现：检索接口
def search_day(date_str):
    """检索接口按日拉取，返回 {链接: item}"""
    start = ms_of(date_str)
    end = ms_of((datetime.strptime(date_str, '%Y-%m-%d') + timedelta(days=1)).strftime('%Y-%m-%d'))
    found = {}
    for key in SEARCH_KEYWORDS:
        page = 1
        while page <= 6:
            payload = {'key': key, 'page': page, 'limit': SEARCH_LIMIT, 'sortType': 2,
                       'startTime': start, 'endTime': end}
            try:
                resp = requests.post(SEARCH_API, json=payload, headers=SEARCH_HEADERS, timeout=120)
                data = (resp.json().get('data') or {})
            except Exception as exc:
                logger.warning('检索失败 %s key=%s page=%s: %s', date_str, key, page, exc)
                break
            records = data.get('records') or []
            for rec in records:
                url = rec.get('url') or ''
                if not url.startswith('http'):
                    continue
                if not any(d in url for d in ALLOWED_DOMAINS):
                    continue
                found[url] = {'链接': url, '检索项': rec}
            total = data.get('total') or 0
            if page * SEARCH_LIMIT >= total or not records:
                break
            page += 1
    return found


# ---------------------------------------------------------------- 发现：列表页
def parse_list_page(page):
    url = f'{BASE_URL}index{page}.html'
    html = fetch(url)
    if not html:
        return []
    soup = BeautifulSoup(html, 'lxml')
    sections = soup.select('div.left.w655 div.headingNews')
    items = []
    for idx, section in enumerate(sections):
        tab = TAB_NAMES[idx] if idx < len(TAB_NAMES) else f'栏目{idx + 1}'
        for news in section.select('div.hdNews'):
            link = news.select_one('h5 a')
            if not link or not link.get('href'):
                continue
            title = link.get_text(strip=True)
            item_url = normalize_url(link['href'])
            summary_node = news.select_one('em a')
            summary = summary_node.get_text(strip=True).strip('\u3000 ') if summary_node else ''
            labels = [a.get_text(strip=True) for a in news.select('h6 em.gray a')]
            labels_text = '|'.join(labels)
            items.append({
                '标题': title, '链接': item_url, '摘要': summary, '栏目': tab,
                '分类标签': labels_text,
                '主题类别': classify_theme(labels_text, title + summary),
            })
    return items


def parse_channel_pages(pages=6):
    """频道首页 + 经济频道滚动页（index1~12）"""
    items = []
    for page in range(1, pages + 1):
        items.extend(parse_list_page(page))
    for page in range(1, 13):
        url = f'{BASE_URL}GB/70846/index.html' if page == 1 else f'{BASE_URL}GB/70846/index{page}.html'
        html = fetch(url)
        if not html:
            continue
        soup = BeautifulSoup(html, 'lxml')
        for news in soup.select('div.hdNews'):
            link = news.select_one('h5 a') or news.select_one('a')
            if not link or not link.get('href'):
                continue
            item_url = normalize_url(link['href'])
            summary_node = news.select_one('em')
            items.append({
                '标题': link.get_text(strip=True), '链接': item_url,
                '摘要': summary_node.get_text(strip=True).strip('\u3000 ') if summary_node else '',
                '栏目': '经济', '分类标签': '经济', '主题类别': '经济',
            })
    return items


def channel_items(pages=6):
    """列表页发现结果去重（保留更具体栏目）"""
    collected = {}
    for item in parse_channel_pages(pages):
        if item['栏目'] not in KEEP_TABS:
            continue
        if not any(d in item['链接'] for d in ALLOWED_DOMAINS):
            continue
        old = collected.get(item['链接'])
        if old is None or TAB_PRIORITY.get(item['栏目'], 0) > TAB_PRIORITY.get(old['栏目'], 0):
            collected[item['链接']] = item
    return collected


# ---------------------------------------------------------------- 正文
def parse_article(url):
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'lxml')

    # 发布时间：新模板 #newstime 含时分；旧模板仅有 meta publishdate
    time_text = ''
    time_node = soup.select_one('#newstime')
    if time_node:
        time_text = time_node.get_text(strip=True)
    if not time_text:
        meta_date = soup.select_one('meta[name="publishdate"]')
        if meta_date and meta_date.get('content'):
            y, mth, d = meta_date['content'].split('-')
            time_text = f'{y}年{int(mth)}月{int(d)}日'

    # 来源：优先页面可见的「来源：xxx」，旧模板读 meta source
    source = ''
    channel_node = soup.select_one('.rm_txt .channel .col-1-1')
    if channel_node:
        m = re.search(r'来源[：:]\s*([^\s|]+)', channel_node.get_text(' ', strip=True))
        if m:
            source = m.group(1)
    if not source:
        meta_source = soup.select_one('meta[name="source"]')
        if meta_source and meta_source.get('content'):
            source = re.sub(r'来源[：:]|原创稿', '', meta_source['content']).strip()

    editor = ''
    edit_node = soup.select_one('.rm_txt .edit')
    if edit_node:
        editor = re.sub(r'^[\(（]|[\)）]$', '', edit_node.get_text(strip=True))

    body_nodes = soup.select('#rm_txt_zw p') or soup.select('.rm_txt_con p')
    paragraphs = [p.get_text(strip=True).replace('\u3000', '') for p in body_nodes]
    body = '\n'.join([p for p in paragraphs if p])
    return {'发布时间': time_text, '来源': source, '责编': editor, '正文': body}


# ---------------------------------------------------------------- 存储
def load_archived_links():
    links = set()
    if not os.path.isdir(DAILY_DIR):
        return links
    for year in os.listdir(DAILY_DIR):
        year_dir = os.path.join(DAILY_DIR, year)
        if not os.path.isdir(year_dir):
            continue
        for name in os.listdir(year_dir):
            if not name.endswith('.csv'):
                continue
            with open(os.path.join(year_dir, name), 'r', encoding='utf-8-sig', newline='') as f:
                for row in csv.DictReader(f):
                    if row.get('链接'):
                        links.add(row['链接'])
    return links


def load_daily(date):
    path = os.path.join(DAILY_DIR, date[:4], f'{date}.csv')
    if not os.path.exists(path):
        return {}
    with open(path, 'r', encoding='utf-8-sig', newline='') as f:
        return {row['链接']: row for row in csv.DictReader(f)}


def save_daily(date, records):
    folder = os.path.join(DAILY_DIR, date[:4])
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f'{date}.csv')
    with WRITE_LOCK:
        rows = load_daily(date)
        for record in records:
            old = rows.get(record['链接'], {})
            rows[record['链接']] = {f: record.get(f) or old.get(f, '') for f in FIELDS}
        ordered = sorted(rows.values(), key=lambda r: r.get('发布时间') or '', reverse=True)
        with open(path, 'w', encoding='utf-8-sig', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(ordered)
    return path, len(ordered)


def rebuild_summary():
    rows = {}
    if os.path.isdir(DAILY_DIR):
        for year in sorted(os.listdir(DAILY_DIR)):
            year_dir = os.path.join(DAILY_DIR, year)
            if not os.path.isdir(year_dir):
                continue
            for name in sorted(os.listdir(year_dir)):
                if name.endswith('.csv'):
                    with open(os.path.join(year_dir, name), 'r', encoding='utf-8-sig', newline='') as f:
                        for row in csv.DictReader(f):
                            rows[row['链接']] = row
    ordered = sorted(rows.values(), key=lambda r: (r.get('发布日期') or '', r.get('发布时间') or ''), reverse=True)
    os.makedirs(os.path.dirname(SUMMARY_CSV), exist_ok=True)
    with open(SUMMARY_CSV, 'w', encoding='utf-8-sig', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(ordered)
    return len(ordered)


# ---------------------------------------------------------------- 主流程
def build_record(item, url, date, detail, method, now):
    return {
        '发布日期': date,
        '发布时间': detail.get('发布时间') or item.get('发布时间', ''),
        '标题': item.get('标题', ''),
        '栏目': item.get('栏目', ''),
        '主题类别': item.get('主题类别', ''),
        '分类标签': item.get('分类标签', ''),
        '来源': detail.get('来源') or item.get('来源', ''),
        '责编': detail.get('责编') or item.get('责编', ''),
        '摘要': item.get('摘要', ''),
        '正文': detail.get('正文', ''),
        '链接': url,
        '发现方式': method,
        '采集时间': now,
    }


def item_from_search(rec):
    url = rec.get('url') or ''
    title = clean_text(rec.get('title'))
    labels = parse_labels(rec.get('belongsName'), url)
    summary = clean_text(rec.get('content'))[:200]
    publish_time = ''
    ts = rec.get('inputTime') or 0
    if ts:
        try:
            publish_time = datetime.fromtimestamp(ts / 1000).strftime('%Y年%m月%d日%H:%M')
        except Exception:
            publish_time = ''
    return {
        '标题': title,
        '链接': url,
        '摘要': summary,
        '栏目': tab_from_labels(labels, url),
        '分类标签': '|'.join(labels),
        '主题类别': classify_theme(labels, title + summary),
        '来源': clean_text(rec.get('source')) or clean_text(rec.get('originalName')),
        '责编': '',
        '发布时间': publish_time,
    }


def process(date, items, method, fetch_body=True, jobs=6, delay=0.15):
    """抓正文并按日写入，返回写入条数"""
    if not items:
        return 0
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    records = []
    if fetch_body:
        with ThreadPoolExecutor(max_workers=jobs) as pool:
            futures = {pool.submit(parse_article, url): (url, item) for url, item in items.items()}
            for fut in as_completed(futures):
                url, item = futures[fut]
                try:
                    detail = fut.result() or {}
                except Exception:
                    detail = {}
                time.sleep(delay / jobs)
                records.append(build_record(item, url, date, detail, method, now))
    else:
        for url, item in items.items():
            records.append(build_record(item, url, date, {}, method, now))

    _, count = save_daily(date, records)
    logger.info('%s 新增 %s 条（当日累计 %s 条，方式=%s）', date, len(records), count, method)
    return len(records)


def run_history(start, end, fetch_body=True, jobs=6, force=False):
    archived = load_archived_links()
    logger.info('历史回溯 %s ~ %s，已入库 %s 条%s', start, end, len(archived), '（强制刷新）' if force else '')
    day = datetime.strptime(start, '%Y-%m-%d')
    last = datetime.strptime(end, '%Y-%m-%d')
    total_new = 0
    while day <= last:
        date = day.strftime('%Y-%m-%d')
        found = search_day(date)
        pending = {u: item_from_search(r['检索项']) for u, r in found.items()
                   if force or u not in archived}
        if pending:
            total_new += process(date, pending, 'search', fetch_body, jobs)
            archived.update(pending)
        else:
            logger.info('%s 跳过（检索到 %s 条，均已入库）', date, len(found))
        day += timedelta(days=1)
    return total_new


def run_daily(lookback=2, pages=6, fetch_body=True, jobs=6):
    archived = load_archived_links()
    today = datetime.now().date()
    total_new = 0
    for offset in range(lookback):
        date = (today - timedelta(days=offset)).strftime('%Y-%m-%d')
        items = {u: item_from_search(r['检索项']) for u, r in search_day(date).items()}
        for url, item in channel_items(pages).items():
            if date_from_url(url) == date:
                items.setdefault(url, item)
        pending = {u: i for u, i in items.items() if u not in archived}
        if pending:
            total_new += process(date, pending, 'search+list', fetch_body, jobs)
            archived.update(pending)
        else:
            logger.info('%s 无新增（发现 %s 条）', date, len(items))
    return total_new


def main():
    parser = argparse.ArgumentParser(description='人民网经济·科技频道爬虫（历史 + 每日）')
    parser.add_argument('--mode', choices=['history', 'daily'], default='daily')
    parser.add_argument('--start', default=HISTORY_START, help='历史模式起始日期')
    parser.add_argument('--end', default=None, help='历史模式结束日期（默认昨天）')
    parser.add_argument('--lookback', type=int, default=2, help='每日模式回溯天数')
    parser.add_argument('--pages', type=int, default=6, help='列表页分页数量')
    parser.add_argument('--no-body', action='store_true', help='不抓正文，仅存标题与摘要')
    parser.add_argument('--jobs', type=int, default=6, help='正文抓取并发数')
    parser.add_argument('--force', action='store_true', help='忽略已入库记录，强制重新抓取（用于修复数据）')
    args = parser.parse_args()

    started = datetime.now()
    end = args.end or (datetime.now().date() - timedelta(days=1)).strftime('%Y-%m-%d')
    if args.mode == 'history':
        new = run_history(args.start, end, not args.no_body, args.jobs, args.force)
    else:
        new = run_daily(args.lookback, args.pages, not args.no_body, args.jobs)

    total = rebuild_summary()
    logger.info('完成：本次新增 %s 条，汇总共 %s 条，耗时 %.1f 分钟',
                new, total, (datetime.now() - started).total_seconds() / 60)


if __name__ == '__main__':
    main()
