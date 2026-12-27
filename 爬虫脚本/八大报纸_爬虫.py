# -*- coding: utf-8 -*-
"""
八大党报 电子报爬虫（每日全量，按报纸/日期分类存储）

覆盖报纸（各报官方数字报为准）:
    人民日报   http://paper.people.com.cn/rmrb/
    光明日报   https://epaper.gmw.cn/gmrb/
    中国青年报 http://zqb.cyol.com/
    经济日报   http://paper.ce.cn/
    解放日报   https://www.jfdaily.com/staticsg/res/html/journal/
    新华日报   https://xh.xhby.net/
    解放军报   http://www.81.cn/szb_223187/szblb/
    工人日报   http://www.workercn.cn/papers/grrb/

另含《求是》（半月刊，非每日更新）:
    https://www.qstheory.cn/  —— 每日只做增量检查，无新期次时不写盘

另含新华社系《参考消息》（每日，网络版）:
    https://www.cankaoxiaoxi.com/  —— 运行时递归发现版面频道（约 39 个），
    取各频道 list.json 按日期过滤，正文取自文章页内嵌 contentTxt；纯视频频道不纳入

另含中国政府网「政策解读」子模块（独立脚本 政策解读_爬虫.py，由本脚本按日期调用）:
    https://www.gov.cn/zhengce/jiedu/index.htm  —— 列表取自 ZCJD_QZ.json，正文取自 #UCAP-CONTENT
    落盘: 数据/政策解读/2026/2026-12-02.csv（独立目录，不并入当日汇总）

存储结构:
    数据/八大报纸/人民日报/2026/2026-10-27.csv     # 每报每日一张表
    数据/八大报纸/参考消息/2026/2026-12-01.csv      # 每日一表，版面名称=频道
    数据/八大报纸/当日汇总/2026-10-27.csv           # 合并表（默认生成，可用 --no-combine 关闭）
    数据/八大报纸/求是/2026/2026-11-14.csv          # 按出版日期落盘，一期一表
    数据/八大报纸/运行日志.txt                      # 1MB 轮转，最多保留 2 份

字段: 报纸 / 发布日期 / 版面序号 / 版面名称 / 标题 / 副标题 / 作者 / 来源 / 摘要 / 正文 / 字数 / 链接 / 采集时间

用法:
    python 八大报纸_爬虫.py                          # 八报 + 求是增量 + 参考消息，生成当日汇总
    python 八大报纸_爬虫.py --papers 人民日报,经济日报
    python 八大报纸_爬虫.py --papers 求是             # 只跑求是增量检查
    python 八大报纸_爬虫.py --papers 参考消息          # 只跑参考消息
    python 八大报纸_爬虫.py --date 2026-10-27
    python 八大报纸_爬虫.py --no-body                # 只抓标题与版面（快，同时跳过求是/参考消息）
    python 八大报纸_爬虫.py --no-combine             # 只写分表，不生成当日汇总
    python 八大报纸_爬虫.py --no-qiushi              # 跳过求是
    python 八大报纸_爬虫.py --no-xinhua              # 跳过参考消息
    python 八大报纸_爬虫.py --no-zhengce             # 跳过政策解读
    python 八大报纸_爬虫.py --jobs 8                 # 正文并发数
    python 八大报纸_爬虫.py --combine-only --date 2026-10-27   # 仅重建当日汇总表

重复运行幂等：同一链接自动合并/跳过，内容无变化时不重写文件，可安全用于每日计划任务。
"""

import sys

sys.dont_write_bytecode = True  # 不生成 __pycache__，减少无谓磁盘写入

import argparse
import csv
import io
import json
import logging
import os
import re
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from logging.handlers import RotatingFileHandler
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_DIR = os.path.join(ROOT_DIR, '数据', '八大报纸')
COMBINE_DIR = os.path.join(OUT_DIR, '当日汇总')
LOG_FILE = os.path.join(OUT_DIR, '运行日志.txt')

FIELDS = ['报纸', '发布日期', '版面序号', '版面名称', '标题', '副标题', '作者',
          '来源', '摘要', '正文', '字数', '链接', '采集时间']

HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
    'Connection': 'keep-alive',
}
WRITE_LOCK = threading.Lock()

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger('八大报纸')
os.makedirs(OUT_DIR, exist_ok=True)
_fh = RotatingFileHandler(LOG_FILE, maxBytes=1_000_000, backupCount=2, encoding='utf-8')
_fh.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
logger.addHandler(_fh)


# ---------------------------------------------------------------- 基础工具
COMMON_CJK = set('的一是了我不人在他有这个上们来到时大地为子中你说生国年着就那和要她出也得里后自以会家可下而过天去能对小多然于心学么之都好看起发当没成只如事把还用第样道想作种开美总从无情己面最女但现前些所同日手又行意动方期它头经长儿回位分爱老因很给名法间斯知世什两次使身者被高已亲其进此话常与活正感')
_CJK_CLASS = re.compile('[' + ''.join(sorted(COMMON_CJK)) + ']')
_SCORE_SAMPLE = 20000


def _cjk_score(text):
    """常用字命中数（仅取前 2 万字采样，正则 C 实现，避免多线程下 GIL 争用）"""
    return len(_CJK_CLASS.findall(text[:_SCORE_SAMPLE]))



_THREAD_LOCAL = threading.local()
_HOST_LOCK = threading.Lock()
_HOST_NEXT = {}
# 站点级最小请求间隔（秒）：工人日报站点对高频请求会返回 403 拦截页
HOST_INTERVAL = {'www.workercn.cn': float(os.environ.get('EIGHT_PAPERS_GRRB_INTERVAL', '0.8'))}
# 站点级代理：工人日报对本机出口 IP 长期返回 403，可用 EIGHT_PAPERS_PROXY 指定代理绕过
PROXY_HOSTS = {'www.workercn.cn': os.environ.get('EIGHT_PAPERS_PROXY', '')}


def _proxy_for(url):
    host = re.sub(r'^https?://([^/:]+).*$', r'\1', url)
    p = PROXY_HOSTS.get(host)
    return {'http': p, 'https': p} if p else None


def _throttle(url):
    host = re.sub(r'^https?://([^/:]+).*$', r'\1', url)
    iv = HOST_INTERVAL.get(host)
    if not iv:
        return
    with _HOST_LOCK:
        now = time.time()
        nxt = _HOST_NEXT.get(host, 0)
        _HOST_NEXT[host] = max(now, nxt) + iv
        wait = max(0.0, nxt - now)
    if wait:
        time.sleep(wait)



def _session():
    """每线程复用一个 Session，复用 TCP/TLS 连接，降低并发抓取开销"""
    s = getattr(_THREAD_LOCAL, 'session', None)
    if s is None:
        s = requests.Session()
        s.headers.update(HEADERS)
        _THREAD_LOCAL.session = s
    return s


def fetch(url, retries=3, timeout=30, referer=None, with_status=False):
    headers = {'Referer': referer} if referer else None
    status = None
    for attempt in range(retries):
        _throttle(url)
        try:
            resp = _session().get(url, headers=headers, timeout=timeout,
                                  proxies=_proxy_for(url))
            status = resp.status_code
            if resp.status_code == 200:
                m = re.search(rb'charset=["\']?([\w-]+)', resp.content[:3000])
                enc = m.group(1).decode('ascii', 'ignore').lower() if m else 'utf-8'
                if enc in ('gb2312', 'gbk'):
                    enc = 'gb18030'
                # 旧版页面常见「声明编码与实际不符」，用两种编码分别解码后按常用字命中数择优
                best_text, best_score = None, -1
                for e in (enc, 'utf-8', 'gb18030'):
                    try:
                        t = resp.content.decode(e)
                    except Exception:
                        t = resp.content.decode(e if e != 'utf-8' else 'utf-8', errors='replace')
                    sc = _cjk_score(t)
                    if sc > best_score:
                        best_text, best_score = t, sc
                return (best_text, status) if with_status else best_text
            logger.debug('HTTP %s: %s', resp.status_code, url)
        except Exception as exc:
            logger.debug('请求失败(%s/%s): %s - %s', attempt + 1, retries, url, exc)
            time.sleep(1.0 * (attempt + 1))
    return (None, status) if with_status else None


def fetch_json(url, referer=None):
    text = fetch(url, referer=referer)
    if not text:
        return None
    try:
        return json.loads(text)
    except Exception:
        return None


def clean(text):
    if not isinstance(text, str):
        return ''
    text = text.replace('\u3000', ' ').replace('\xa0', ' ')
    return re.sub(r'\s+', ' ', text).strip()


def paragraphs(node):
    if node is None:
        return ''
    lines = [clean(p.get_text(' ', strip=True)) for p in node.select('p')]
    lines = [x for x in lines if x]
    if not lines:
        lines = [clean(x) for x in node.get_text('\n', strip=True).split('\n') if clean(x)]
    return '\n'.join(lines)


def html_to_text(html):
    if not html:
        return ''
    soup = BeautifulSoup(html.replace('<br>', '<br/>').replace('<br />', '<br/>'), 'lxml')
    for br in soup.find_all('br'):
        br.replace_with('\n')
    lines = [clean(x) for x in soup.get_text('\n').split('\n')]
    return '\n'.join([x for x in lines if x])


def ym_of(date):
    return date[:4] + date[5:7]


def dd_of(date):
    return date[8:10]


def ms_of_date(date):
    return datetime.strptime(date, '%Y-%m-%d')


# ---------------------------------------------------------------- 通用 PC 数字报模板
def parse_layout_pages(layout_url, date):
    """解析数字报首页的版面目录（仅当日有效）"""
    html = fetch(layout_url)
    if not html:
        return []
    soup = BeautifulSoup(html, 'lxml')
    key = ym_of(date) + '/' + dd_of(date)
    pages = {}
    for a in soup.select('a[href]'):
        href = a['href']
        m = re.search(r'(\d{6})/(\d{2})/node_(\d+)\.html?', href)
        if not m or f'{m.group(1)}/{m.group(2)}' != key:
            continue
        num = int(m.group(3))
        name = re.sub(r'^第\s*\d+\s*版[:：]?\s*', '', clean(a.get_text())).strip()
        pages[num] = {'序号': f'{num:02d}', '名称': name, 'url': urljoin(layout_url, href)}
    return [pages[k] for k in sorted(pages)]


def probe_pages(node_tpl, date, max_pages=32, zero_pad=True, title_re=r'第\s*(\d+)\s*版[:：]\s*([^_|]+)'):
    """非当日回溯：按 node 模板顺序探测版面，连续 2 个缺失即停止"""
    pages, miss = [], 0
    for num in range(1, max_pages + 1):
        url = node_tpl.format(ym=ym_of(date), dd=dd_of(date),
                              n=(f'{num:02d}' if zero_pad else str(num)))
        html = fetch(url, retries=1)
        if not html:
            miss += 1
            if miss >= 2:
                break
            continue
        miss = 0
        soup = BeautifulSoup(html, 'lxml')
        title = soup.title.get_text(strip=True) if soup.title else ''
        m = re.search(title_re, title)
        name = clean(m.group(2)) if m else ''
        pages.append({'序号': f'{num:02d}', '名称': name, 'url': url})
        time.sleep(0.2)
    return pages


def articles_on_node(node_url, date, content_re=r'/(?:content|con)/\d{6}/\d{2}/content_\d+\.html?'):
    """版面页上的文章链接（按日期过滤，自动去重）"""
    html = fetch(node_url)
    if not html:
        return []
    soup = BeautifulSoup(html, 'lxml')
    key = ym_of(date) + '/' + dd_of(date)
    items, seen = [], set()
    for a in soup.select('a[href]'):
        url = urljoin(node_url, a['href'])
        if not re.search(content_re, url):
            continue
        if key not in url:
            continue
        title = clean(a.get_text())
        if not title or title in ('无标题', '下一篇', '上一篇'):
            title = ''
        if url in seen:
            continue
        seen.add(url)
        items.append({'标题': title, '链接': url})
    return items


# ---------------------------------------------------------------- 旧版数字报（2021-2024）
# 版面页 nbs.D110000{code}_NN.htm，文章 nw.D110000{code}_YYYYMMDD_i-NN.htm，正文在 #ozoom
LEGACY = {
    '人民日报': ('http://paper.people.com.cn/rmrb/html/{y}-{m}/{d}/', 'renmrb'),
    '光明日报': ('https://epaper.gmw.cn/gmrb/html/{y}-{m}/{d}/', 'gmrb'),
    '中国青年报': ('http://zqb.cyol.com/html/{y}-{m}/{d}/', 'zgqnb'),
}

# 该日期之前站点只有旧版页面，先走旧版可省去新版探测的无效请求
LEGACY_FIRST_UNTIL = {'人民日报': '2024-12-31', '光明日报': '2024-12-31', '中国青年报': '2024-12-31'}


def legacy_pages(paper, date, max_page=28):
    """并发探测旧版版面页，返回 [{'序号','名称','url'}]"""
    tpl, code = LEGACY[paper]
    y, m, d = date.split('-')
    base = tpl.format(y=y, m=m, d=d)
    urls = {n: f'{base}nbs.D110000{code}_{n:02d}.htm' for n in range(1, max_page + 1)}

    def probe(n):
        html = fetch(urls[n], retries=2)
        if not html:
            return n, None
        soup = BeautifulSoup(html, 'lxml')
        title = clean(soup.title.get_text()) if soup.title else ''
        m2 = re.search(r'第\s*0?(\d+)\s*版[:：]\s*([^_\-|]+)', title)
        if not m2:
            m2 = re.search(r'0?(\d+)\s*版[:：]\s*([^_\-|]+)', title)
        return n, clean(m2.group(2)) if m2 else ''

    found = {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        for n, name in pool.map(probe, urls):
            if name is not None:
                found[n] = name
    return [{'序号': f'{n:02d}', '名称': found[n], 'url': urls[n]} for n in sorted(found)]


def legacy_articles(page_url, paper, date):
    """旧版版面页里的文章链接（nw.D110000code_YYYYMMDD_i-NN.htm）"""
    html = fetch(page_url)
    if not html:
        return []
    _, code = LEGACY[paper]
    ymd = date.replace('-', '')
    items, seen = [], set()
    for m in re.finditer(r'href="([^"]*nw\.D110000%s_%s_(\d+)-\d+\.htm)"' % (code, ymd), html):
        url = urljoin(page_url, m.group(1))
        if url in seen:
            continue
        seen.add(url)
        items.append({'标题': '', '链接': url, '序': int(m.group(2))})
    items.sort(key=lambda x: x['序'])
    return items


def parse_legacy(url):
    """旧版文章页：#ozoom / #articleContent，h1 标题，h2 副标题"""
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'lxml')
    h1 = soup.select_one('h1')
    h2 = soup.select_one('h2')
    body = paragraphs(soup.select_one('#ozoom')) or paragraphs(soup.select_one('#articleContent'))
    title = clean(h1.get_text()) if h1 else ''
    if not title and soup.title:
        title = re.split(r'[-_]', clean(soup.title.get_text()))[0]
    text = clean(soup.get_text(' ', strip=True))
    edition, author = '', ''
    m = re.search(r'第\s*0?(\d+)\s*版', text)
    if m:
        edition = f'{int(m.group(1)):02d}'
    m = re.search(r'(?:本报记者|记者)\s*([\u4e00-\u9fa5]{2,4}(?:\s*[\u4e00-\u9fa5]{2,4})?)', text)
    if m:
        author = clean(m.group(1))
    return {'标题': title, '副标题': clean(h2.get_text()) if h2 else '',
            '作者': author, '正文': body, '版面序号': edition}


# ---------------------------------------------------------------- 各报正文解析
def parse_people(url):
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'lxml')
    body = paragraphs(soup.select_one('#articleContent'))
    meta = soup.select_one('.article')
    author, edition, subtitle = '', '', ''
    if meta:
        # p.sec 形如「本报记者 张 洋 《人民日报》（2026年10月27日 第 01 版）」
        sec = meta.select_one('p.sec')
        if sec:
            text = clean(sec.get_text(' '))
            head = text.split('《人民日报》')[0].strip()
            author = head if head and '版' not in head else ''
            m = re.search(r'第\s*(\d+)\s*版', text)
            edition = f'{int(m.group(1)):02d}' if m else ''
        ps = [clean(p.get_text(' ')) for p in meta.select('p')
              if 'sec' not in (p.get('class') or [])]
        ps = [x for x in ps if x and x != author]
        if ps:
            subtitle = ps[1] if len(ps) > 1 else ''
    return {'标题': clean(soup.title.get_text()) if soup.title else '',
            '副标题': subtitle, '作者': author, '来源': '人民日报', '正文': body,
            '版面序号': edition}


def parse_gmrb(url):
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'lxml')
    body = paragraphs(soup.select_one('.m-article-text'))
    info = clean(soup.select_one('.m-article-info').get_text(' ', strip=True)) if soup.select_one('.m-article-info') else ''
    author, edition = '', ''
    if info:
        m = re.search(r'作者[：:]\s*(.+?)\s*《光明日报》', info)
        author = clean(m.group(1)) if m else ''
        m = re.search(r'(\d+)\s*版', info)
        edition = f'{int(m.group(1)):02d}' if m else ''
    title = clean(soup.title.get_text()).split('-光明日报')[0] if soup.title else ''
    return {'标题': title, '作者': author, '来源': '光明日报', '正文': body,
            '版面序号': edition}


def parse_zqb(url):
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'lxml')
    h1 = soup.select_one('h1')
    h2 = soup.select_one('h2')
    body = paragraphs(soup.select_one('#articleContent'))
    author, source, edition, subtitle = '', '中国青年报', '', clean(h2.get_text()) if h2 else ''
    sec = soup.select_one('.article p.sec')
    if sec:
        date_node = sec.select_one('.newstime') or sec.select_one('.date')
        date_text = clean(date_node.get_text()) if date_node else ''
        m = re.search(r'(\d+)\s*版', date_text)
        edition = f'{int(m.group(1)):02d}' if m else ''
        m = re.search(r'来源[：:]\s*([^\s（(]+)', date_text + ' ' + clean(sec.get_text(' ')))
        if m:
            source = m.group(1)
        for span in sec.select('span'):
            if 'date' in (span.get('class') or []) or 'newstime' in (span.get('class') or []):
                continue
            text = clean(span.get_text())
            if text and '来源' not in text and not text.startswith('（'):
                author = text
                break
    if not subtitle:
        for p in soup.select('.article > p'):
            text = clean(p.get_text(' '))
            if text.startswith('——'):
                subtitle = text.lstrip('—').strip()
                break
    return {'标题': clean(h1.get_text()) if h1 else (clean(soup.title.get_text()) if soup.title else ''),
            '副标题': subtitle,
            '作者': author, '来源': source, '正文': body, '版面序号': edition}


def parse_ce(url):
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'lxml')
    node = soup.select_one('.detail-art .content') or soup.select_one('.detail .content')
    body = paragraphs(node)
    return {'标题': clean(soup.title.get_text()) if soup.title else '',
            '来源': '经济日报', '正文': body}


def parse_xhby(url):
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'lxml')
    h3 = soup.select_one('.newsdetatit h3')
    body = paragraphs(soup.select_one('#ozoom')) or paragraphs(soup.select_one('.newsdetatext'))
    edition, source = '', '新华日报'
    author_node = soup.select_one('.newsdetatit .Author')
    if author_node:
        m = re.search(r'(\d+)', clean(author_node.get_text()))
        edition = f'{int(m.group(1)):02d}' if m else ''
    date_node = soup.select_one('.newsdetatit')
    if date_node:
        txt = clean(date_node.get_text(' ', strip=True))
        m = re.search(r'来源[：:]\s*([^\s]+)', txt)
        if m:
            source = m.group(1)
    subtitle = ''
    for p in (soup.select('.newsdetatit p') or []):
        t = clean(p.get_text())
        if t.startswith('——'):
            subtitle = t.lstrip('—').strip()
            break
    # 正文首行常为「□ 新华社记者 XXX」，提取为作者并从正文移除
    author = ''
    lines = body.split('\n')
    if lines and re.match(r'^[□■]\s*', lines[0]):
        author = re.sub(r'^[□■]\s*', '', lines[0]).strip()
        body = '\n'.join(lines[1:])
    title = clean(h3.get_text()) if h3 else ''
    if not title and soup.title:
        title = clean(soup.title.get_text()).split('_新华日报')[0]
    return {'标题': title,
            '副标题': subtitle, '作者': author, '来源': source, '正文': body,
            '版面序号': edition}


def parse_jfdaily(article_id, page_no, date):
    url = (f'https://www.jfdaily.com/staticsg/data/journal/jfrb/{date}/{page_no}/'
           f'article/{article_id}.json')
    data = fetch_json(url, referer='https://www.jfdaily.com/staticsg/res/html/journal/')
    art = (data or {}).get('article') or {}
    return {'标题': clean(art.get('title')) or clean(art.get('introtitle')),
            '副标题': clean(art.get('subtitle')),
            '作者': clean(art.get('author')),
            '来源': clean(art.get('source')) or '解放日报',
            '正文': html_to_text(art.get('content'))}


def parse_grrb(url):
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'lxml')
    title = soup.select_one('#ctitle')
    subtitle = soup.select_one('#subtitle')
    lai = soup.select_one('#lai')
    edition = ''
    if lai:
        m = re.search(r'(\d+)\s*版', clean(lai.get_text()))
        edition = f'{int(m.group(1)):02d}' if m else ''
    return {'标题': clean(title.get_text()) if title else '',
            '副标题': clean(subtitle.get_text()) if subtitle else '',
            '来源': '工人日报',
            '正文': paragraphs(soup.select_one('#ccontent')),
            '版面序号': edition}


# ---------------------------------------------------------------- 各报适配器
def crawl_people(date):
    base = 'http://paper.people.com.cn/rmrb/'
    if date <= LEGACY_FIRST_UNTIL['人民日报']:
        recs = collect_legacy('人民日报', date)
        if recs:
            return recs
    node_tpl = base + 'pc/layout/{ym}/{dd}/node_{n}.html'
    pages = parse_layout_pages(base + 'pc/layout/index.html', date)
    if not pages:
        pages = probe_pages(node_tpl, date)
    recs = collect_pc(pages, date, parse_people, '人民日报') if pages else []
    if not recs:
        recs = collect_legacy('人民日报', date)
    return recs


def crawl_gmrb(date):
    base = 'https://epaper.gmw.cn/gmrb/'
    if date <= LEGACY_FIRST_UNTIL['光明日报']:
        recs = collect_legacy('光明日报', date)
        if recs:
            return recs
    node_tpl = base + 'html/layout/{ym}/{dd}/node_{n}.html'
    pages = parse_layout_pages(base + 'html/layout/index.html', date)
    if not pages:
        pages = probe_pages(node_tpl, date, title_re=r'第\s*(\d+)\s*版[:：]\s*([^_|]+)')
    recs = collect_pc(pages, date, parse_gmrb, '光明日报') if pages else []
    if not recs:
        recs = collect_legacy('光明日报', date)
    return recs


def crawl_zqb(date):
    base = 'http://zqb.cyol.com/'
    if date <= LEGACY_FIRST_UNTIL['中国青年报']:
        recs = collect_legacy('中国青年报', date)
        if recs:
            return recs
    node_tpl = base + 'pc/layout/{ym}/{dd}/node_{n}.html'
    pages = parse_layout_pages(base + 'pc/layout/index.html', date)
    if not pages:
        pages = probe_pages(node_tpl, date)
    recs = collect_pc(pages, date, parse_zqb, '中国青年报') if pages else []
    if not recs:
        recs = collect_legacy('中国青年报', date)
    return recs


def crawl_ce(date):
    if date <= CE_LEGACY_UNTIL:
        recs = collect_ce_legacy(date)
        if recs:
            return recs
    base = 'http://paper.ce.cn/'
    node_tpl = base + 'pc/layout/{ym}/{dd}/node_{n}.html'
    pages = parse_layout_pages(base + 'pc/layout/index.html', date)
    if not pages:
        pages = probe_pages(node_tpl, date)
    return collect_pc(pages, date, parse_ce, '经济日报')


# 经济日报旧版（2008-02 ~ 2022-12）：node_N.htm 版面页 + content_ID.htm 文章页，正文在 #ozoom
CE_LEGACY = 'http://paper.ce.cn/jjrb/html/{y}-{m}/{d}/'
CE_LEGACY_UNTIL = '2022-12-31'


def ce_legacy_pages(date, max_page=28):
    y, m, d = date.split('-')
    base = CE_LEGACY.format(y=y, m=m, d=d)

    def probe(n):
        url = f'{base}node_{n}.htm'
        html, status = fetch(url, retries=2, with_status=True)
        return n, url, (html if status == 200 else None)

    found = {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        for n, url, html in pool.map(probe, range(1, max_page + 1)):
            if html:
                found[n] = url
    return [{'序号': f'{n:02d}', '名称': f'第{n}版', 'url': found[n]} for n in sorted(found)]


def ce_legacy_articles(page_url):
    html = fetch(page_url)
    if not html:
        return []
    soup = BeautifulSoup(html, 'lxml')
    items, seen = [], set()
    for a in soup.select('a[href*="content_"]'):
        href = a['href']
        if not re.search(r'content_\d+\.htm', href):
            continue
        url = urljoin(page_url, href)
        title = clean(a.get_text())
        if url in seen or not title or title in ('下一篇', '上一篇'):
            continue
        seen.add(url)
        items.append({'标题': title, '链接': url})
    return items


def parse_ce_legacy(url):
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'lxml')
    title_node = soup.select_one('td.font01')
    return {'标题': clean(title_node.get_text()) if title_node else '',
            '来源': '经济日报', '正文': paragraphs(soup.select_one('#ozoom'))}


def collect_ce_legacy(date):
    pages = ce_legacy_pages(date)
    if not pages:
        return []
    tasks = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        for page, arts in zip(pages, pool.map(lambda p: ce_legacy_articles(p['url']), pages)):
            for art in arts:
                tasks.append((page, art))
    logger.info('经济日报 %s 旧版版面 %s 个，待抓正文 %s 条', date, len(pages), len(tasks))
    if not tasks:
        return []
    records = []
    with ThreadPoolExecutor(max_workers=JOBS) as pool:
        futures = {pool.submit(parse_ce_legacy, art['链接']): (page, art) for page, art in tasks}
        for fut in as_completed(futures):
            page, art = futures[fut]
            try:
                detail = fut.result() or {}
            except Exception as exc:
                logger.warning('经济日报 旧版正文解析失败 %s: %s', art['链接'], exc)
                detail = {}
            records.append(build('经济日报', date, page, art, detail))
    records.sort(key=lambda r: (r.get('版面序号') or '', r.get('标题') or ''))
    return records


def crawl_xhby(date):
    base = 'https://xh.xhby.net/'
    node_tpl = base + 'pc/layout/{ym}/{dd}/node_{n}.html'
    pages = parse_layout_pages(base + 'pc/layout/index.html', date)
    if not pages:
        pages = probe_pages(node_tpl, date, zero_pad=False)
    return collect_pc(pages, date, parse_xhby, '新华日报')


def collect_pc(pages, date, parser, paper):
    """通用流程：遍历版面 -> 取文章链接 -> 抓正文"""
    tasks = []
    for page in pages:
        for art in articles_on_node(page['url'], date):
            tasks.append((page, art))
    logger.info('%s %s 版面 %s 个，待抓正文 %s 条', paper, date, len(pages), len(tasks))
    if not tasks:
        return []
    records = []
    with ThreadPoolExecutor(max_workers=JOBS) as pool:
        futures = {}
        for page, art in tasks:
            futures[pool.submit(parser, art['链接'])] = (page, art)
        for fut in as_completed(futures):
            page, art = futures[fut]
            try:
                detail = fut.result() or {}
            except Exception as exc:
                logger.warning('%s 正文解析失败 %s: %s', paper, art['链接'], exc)
                detail = {}
            records.append(build(paper, date, page, art, detail))
    return records


def collect_legacy(paper, date):
    """旧版流程：并发取各版文章链接 -> 抓正文"""
    pages = legacy_pages(paper, date)
    if not pages:
        return []
    tasks = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        for page, arts in zip(pages, pool.map(lambda p: legacy_articles(p['url'], paper, date), pages)):
            for art in arts:
                tasks.append((page, art))
    logger.info('%s %s 旧版版面 %s 个，待抓正文 %s 条', paper, date, len(pages), len(tasks))
    if not tasks:
        return []
    records = []
    with ThreadPoolExecutor(max_workers=JOBS) as pool:
        futures = {pool.submit(parse_legacy, art['链接']): (page, art) for page, art in tasks}
        for fut in as_completed(futures):
            page, art = futures[fut]
            try:
                detail = fut.result() or {}
            except Exception as exc:
                logger.warning('%s 旧版正文解析失败 %s: %s', paper, art['链接'], exc)
                detail = {}
            rec = build(paper, date, page, art, detail)
            if not rec.get('版面序号'):
                rec['版面序号'] = page['序号']
            records.append(rec)
    records.sort(key=lambda r: (r.get('版面序号') or '', r.get('标题') or ''))
    return records


def crawl_jfdaily(date):
    paper = '解放日报'
    navi = fetch_json(f'https://www.jfdaily.com/staticsg/data/journal/jfrb/{date}/navi.json',
                      referer='https://www.jfdaily.com/staticsg/res/html/journal/')
    if not navi or not navi.get('pages'):
        logger.warning('%s %s 版面目录为空（可能尚未出版）', paper, date)
        return []
    tasks = []
    for page in navi['pages']:
        pno = str(page.get('pnumber') or '01')
        for art in page.get('articleList') or []:
            tasks.append(({'序号': f'{int(pno):02d}' if pno.isdigit() else pno,
                           '名称': clean(page.get('pname')) or clean(page.get('pnumber')),
                           'pno': pno},
                          {'链接': f"https://www.jfdaily.com/staticsg/res/html/journal/detail.html"
                                   f"?code=jfrb&date={date}&page={pno}&id={art.get('id')}",
                           'id': art.get('id'),
                           '标题': clean(art.get('title')) or clean(art.get('introtitle')),
                           '作者': clean(art.get('author'))}))
    logger.info('%s %s 版面 %s 个，待抓正文 %s 条', paper, date, len(navi['pages']), len(tasks))

    def work(page, art):
        detail = parse_jfdaily(art['id'], page['pno'], date)
        if not detail.get('标题'):
            detail['标题'] = art.get('标题', '')
        if not detail.get('作者'):
            detail['作者'] = art.get('作者', '')
        return build(paper, date, page, art, detail)

    records = []
    with ThreadPoolExecutor(max_workers=JOBS) as pool:
        futures = [pool.submit(work, p, a) for p, a in tasks]
        for fut in as_completed(futures):
            try:
                records.append(fut.result())
            except Exception as exc:
                logger.warning('%s 正文解析失败: %s', paper, exc)
    return records


def crawl_jfjb(date):
    paper = '解放军报'
    y, m, d = date.split('-')
    data = fetch_json(f'http://www.81.cn/_szb/jfjb/{y}/{m}/{d}/index.json')
    if not data or not data.get('paperInfo'):
        logger.warning('%s %s 版面数据为空（可能尚未出版）', paper, date)
        return []
    records = []
    with ThreadPoolExecutor(max_workers=JOBS) as pool:
        futures = {}
        for page in data['paperInfo']:
            pno = str(page.get('paperNumber') or '01')
            pinfo = {'序号': f'{int(pno):02d}' if pno.isdigit() else pno,
                     '名称': clean(page.get('paperBk')),
                     'url': page.get('webUrl') or ''}
            for art in page.get('xyList') or []:
                art = {'链接': f"{pinfo['url']}#article-{art.get('id')}",
                       '标题': clean(art.get('title')), '正文': html_to_text(art.get('content'))}
                futures[pool.submit(build, paper, date, pinfo, art,
                                    {'标题': art['标题'], '来源': '解放军报', '正文': art['正文']})] = 1
        for fut in as_completed(futures):
            try:
                records.append(fut.result())
            except Exception as exc:
                logger.warning('%s 正文解析失败: %s', paper, exc)
    logger.info('%s %s 版面 %s 个，正文 %s 条', paper, date, len(data['paperInfo']), len(records))
    return records


def crawl_grrb(date):
    paper = '工人日报'
    y, m, d = date.split('-')
    base = 'http://www.workercn.cn/papers/grrb/{}/{}/{}/'.format(y, m, d)
    tasks, seen, num = [], set(), 1
    while num <= 32:
        page_url = base + f'{num}/page.html'
        html, status = fetch(page_url, with_status=True)
        if not html and num == 1:
            # 首版为空：404 为当天无报纸（停刊），其余多为 403/503 限流，短暂退避重试
            for _ in range(4):
                if status == 404 or html:
                    break
                logger.warning('%s %s 首版为空(HTTP %s)，30 秒后重试', paper, date, status)
                time.sleep(30)
                html, status = fetch(page_url, with_status=True)
        if not html:
            break
        soup = BeautifulSoup(html, 'lxml')
        pinfo = {'序号': f'{num:02d}', '名称': f'第{num}版', 'url': page_url}
        for a in soup.select('a[href*="news-"]'):
            url = urljoin(page_url, a['href'])
            if url in seen:
                continue
            seen.add(url)
            tasks.append((pinfo, {'标题': clean(a.get_text()), '链接': url}))
        nxt = None
        for a in soup.select('a'):
            if '下一版' in clean(a.get_text()) and a.get('href') not in ('#', 'javascript:;'):
                nxt = urljoin(page_url, a['href'])
                break
        if not nxt:
            break
        m2 = re.search(r'/(\d+)/page\.html', nxt)
        if not m2:
            break
        num = int(m2.group(1))
    logger.info('%s %s 版面 %s 个，待抓正文 %s 条', paper, date, num, len(tasks))
    records = []
    with ThreadPoolExecutor(max_workers=JOBS) as pool:
        futures = {pool.submit(parse_grrb, art['链接']): (p, art) for p, art in tasks}
        for fut in as_completed(futures):
            page, art = futures[fut]
            try:
                detail = fut.result() or {}
            except Exception as exc:
                logger.warning('%s 正文解析失败 %s: %s', paper, art['链接'], exc)
                detail = {}
            records.append(build(paper, date, page, art, detail))
    return records


# ---------------------------------------------------------------- 求是（半月刊，非每日更新）
QS_DIR = os.path.join(OUT_DIR, '求是')
QS_YEAR_URLS = {
    2026: 'https://www.qstheory.cn/20251231/2d916da295774130ac2fb223fd208895/c.html',
    2025: 'https://www.qstheory.cn/20250101/f1fa7777504340aa8e6609e602eed4d1/c.html',
    2024: 'http://www.qstheory.cn/dukan/qs/2024-01/01/c_1130050739.htm',
    2023: 'http://www.qstheory.cn/dukan/qs/2023-01/01/c_1129248666.htm',
    2022: 'http://www.qstheory.cn/dukan/qs/2022-01/01/c_1128224917.htm',
    2021: 'http://www.qstheory.cn/dukan/qs/2021-01/01/c_1126937378.htm',
    2020: 'http://www.qstheory.cn/dukan/qs/2020-01/01/c_1125412076.htm',
    2019: 'http://www.qstheory.cn/dukan/qs/2019-01/01/c_1123932149.htm',
}


def qs_issue_no(title):
    m = re.search(r'第\s*(\d+)\s*期', title or '')
    return int(m.group(1)) if m else 0


def qs_issue_date(url):
    """期次链接路径含出版日期：新版 /20261114/xxx/c.html，旧版 /2024-01/01/c_xxx.htm"""
    m = re.search(r'/(\d{4})(\d{2})(\d{2})/', url or '')
    if m:
        return f'{m.group(1)}-{m.group(2)}-{m.group(3)}'
    m = re.search(r'/(\d{4})-(\d{2})/(\d{2})/', url or '')
    return f'{m.group(1)}-{m.group(2)}-{m.group(3)}' if m else ''


def qs_year_index(year_url):
    """年度目录 -> [{期号, 期次, 链接, 出版日期}]"""
    html = fetch(year_url)
    if not html:
        return []
    soup = BeautifulSoup(html, 'html.parser')
    out, seen = [], set()
    for a in soup.find_all('a', href=True):
        title = clean(a.get_text())
        if not re.search(r'《求是》\d{4}年第\d+期', title):
            continue
        url = urljoin(year_url, a['href'])
        if url in seen:
            continue
        seen.add(url)
        out.append({'期号': qs_issue_no(title), '期次': title,
                    '链接': url, '出版日期': qs_issue_date(url)})
    return sorted(out, key=lambda x: x['期号'])


def qs_toc(issue_url):
    """期次目录 -> [{标题, 链接}]"""
    html = fetch(issue_url)
    if not html:
        return []
    soup = BeautifulSoup(html, 'html.parser')
    out, seen = [], set()
    for a in soup.find_all('a', href=True):
        href = a['href']
        title = clean(a.get_text())
        # 新版期次为 /c.html，2019-2024 旧版期次为 c_XXXX.htm
        if not (href.endswith('/c.html') or re.search(r'/c_\d+\.htm', href)):
            continue
        if len(title) < 4 or '本期导读' in title or '网站声明' in title:
            continue
        url = urljoin(issue_url, href)
        if url == issue_url or url in seen:
            continue
        seen.add(url)
        out.append({'标题': title, '链接': url})
    return out


def qs_article(url):
    """文章页 -> {标题, 作者, 正文, 来源}"""
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'html.parser')
    h1 = soup.find('h1')
    title = clean(h1.get_text()) if h1 else ''

    text = soup.get_text(' ', strip=True)
    author = ''
    m = re.search(r'作者[：:]\s*(.+?)\s+\d{4}-\d{2}-\d{2}', text)
    if m:
        author = clean(m.group(1))
    else:
        m = re.search(r'作者[：:]\s*([^\s]{2,30})', text)
        if m:
            author = clean(m.group(1))

    body = ''
    # 正文只在 div.content > div.text 内，避免把标题/来源/作者/时间行带进正文
    node = (soup.select_one('div.content div.text') or soup.select_one('div.text')
            or soup.select_one('div.content') or soup.select_one('div#content'))
    if node:
        for tag in node.find_all(['script', 'style', 'iframe']):
            tag.decompose()
        lines = [x.strip() for x in node.get_text('\n', strip=True).split('\n') if x.strip()]
        if lines and clean(lines[0]) == title:
            lines = lines[1:]
        # 去掉正文首行的作者署名（与"作者"字段重复）
        if lines and author and re.sub(r'\s+', '', lines[0]) == re.sub(r'\s+', '', author):
            lines = lines[1:]
        if lines and lines[0][:1] in ('※', '＊', '*'):
            lines = lines[1:]
        body = '\n'.join(lines)
    return {'标题': title, '作者': author, '正文': body, '来源': '求是'}


def run_qiushi(date, fetch_body=True, refresh=False):
    """增量补抓求是：只处理尚未入库、且已出版的期次；无新期次时不写盘"""
    year = int(date[:4])
    year_url = QS_YEAR_URLS.get(year)
    if not year_url:
        logger.info('求是：%s 年未配置年度目录，跳过', year)
        return [], 0
    if not fetch_body:
        logger.info('求是：--no-body 模式跳过')
        return [], 0

    issues = qs_year_index(year_url)
    if not issues:
        logger.warning('求是：%s 年度目录解析失败，跳过', year)
        return [], 0

    folder = os.path.join(QS_DIR, str(year))
    os.makedirs(folder, exist_ok=True)
    done = {os.path.splitext(f)[0] for f in os.listdir(folder) if f.endswith('.csv')}
    if refresh:
        todo = [i for i in issues if i['出版日期'] and i['出版日期'] <= date]
    else:
        todo = [i for i in issues
                if i['出版日期'] and i['出版日期'] <= date and i['出版日期'] not in done]
    if not todo:
        logger.info('求是 %s：无新期次（已入库 %s 期）', year, len(done))
        return [], 0
    logger.info('求是 %s：待补 %s 期（%s）', year, len(todo),
                '、'.join(i['期次'] for i in todo))

    fetched, total = [], 0
    for issue in todo:
        arts = qs_toc(issue['链接'])
        logger.info('求是 %s：目录 %s 篇', issue['期次'], len(arts))
        if not arts:
            logger.warning('求是 %s：目录为空，跳过', issue['期次'])
            continue
        records = []
        with ThreadPoolExecutor(max_workers=JOBS) as pool:
            futures = {pool.submit(qs_article, a['链接']): a for a in arts}
            for fut in as_completed(futures):
                art = futures[fut]
                try:
                    detail = fut.result() or {}
                except Exception as exc:
                    logger.warning('求是正文解析失败 %s: %s', art['链接'], exc)
                    detail = {}
                body = clean_body(detail.get('正文') or '')
                records.append({
                    '报纸': '求是',
                    '发布日期': issue['出版日期'],
                    '版面序号': f"{issue['期号']:02d}",
                    '版面名称': issue['期次'],
                    '标题': clean(detail.get('标题')) or art['标题'],
                    '副标题': '',
                    '作者': clean(detail.get('作者')),
                    '来源': '求是',
                    '摘要': body[:150],
                    '正文': body,
                    '字数': len(body),
                    '链接': art['链接'],
                    '采集时间': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                })
        n = save_records('求是', issue['出版日期'], records, year_dir=year)
        total += n
        fetched.append(issue)
        logger.info('求是 %s 完成：%s 篇', issue['期次'], n)
    return fetched, total


# ---------------------------------------------------------------- 新华社系：参考消息
CK_BASE = 'https://ckxxapp.ckxx.net'
CK_SIGN = '5a4e510767bb46caa983f9f6b00a512e'
CK_SITE = '2b0cbbb1d563414393513f147f7e9799'
CK_API = 'https://www.cankaoxiaoxi.com/configapi/api/config/channel/getChildChannelListByCode'
# 站点导航顶层（pchome/home/yyzx/special），递归取子频道
CK_TOPS = ('pchome', 'home', 'yyzx', 'special')
# 频道发现失败时的兜底（2026-12 实测有效的版面频道）
CK_FALLBACK = ['diyi', 'zhongguo', 'gj', 'guandian', 'ruick', 'tiyujk', 'kejiyy',
               'wenhualy', 'cankaomt', 'cankaozk', 'junshi', 'minzupp', 'cankaorw',
               'cj', 'df1', 'yiming', 'pc_wenyu']
# 纯视频与平台功能页：无正文，不纳入
CK_SKIP = {'video', 'rzqy', 'wdrw', 'cjwt', 'ptgg', 'marking', 'international'}


def ck_channels():
    """递归发现参考消息网当前频道别名"""
    found = {}

    def walk(code, depth=0):
        url = f'{CK_API}?appId={CK_SIGN}&siteId={CK_SITE}&code={code}'
        data = None
        for _ in range(3):
            try:
                resp = requests.get(url, headers={
                    **HEADERS,
                    'Referer': 'https://www.cankaoxiaoxi.com/',
                    'X-Requested-With': 'XMLHttpRequest',
                }, timeout=20)
                if resp.status_code == 200:
                    data = resp.json()
                    break
            except Exception:
                time.sleep(0.8)
        if not data:
            return
        for c in data.get('children') or []:
            alias = c.get('alias')
            if not alias or alias in found or alias in CK_SKIP:
                continue
            found[alias] = clean(c.get('name') or '')
            if c.get('children') and depth < 3:
                walk(alias, depth + 1)

    for top in CK_TOPS:
        walk(top)
    return list(found) or [a for a in CK_FALLBACK if a not in CK_SKIP]


def ck_list(alias):
    """频道静态列表 -> [{url, title, time, channel}]"""
    try:
        raw = fetch(f'{CK_BASE}/json/channel/{alias}/list.json')
        data = json.loads(raw) if raw else {}
    except Exception:
        return []
    out = []
    for it in data.get('list') or []:
        d = it.get('data') or {}
        url = d.get('url') or ''
        stamp = d.get('publishTime') or d.get('lastpublishTime') or d.get('createtime') or ''
        if not url or not stamp:
            continue
        out.append({'url': url,
                    'title': clean(d.get('title') or d.get('name') or ''),
                    'time': stamp,
                    'channel': clean(d.get('channelName') or '')})
    return out


def ck_article(url):
    """文章页：正文内嵌在 var contentTxt 中，标题/来源在 DOM 中"""
    html = fetch(url)
    if not html:
        return {}
    soup = BeautifulSoup(html, 'html.parser')
    title = ''
    node = soup.select_one('.article-title')
    if node:
        title = clean(node.get_text())
    if not title:
        og = soup.find('meta', property='og:title')
        title = clean(og.get('content')) if og else ''

    body = ''
    m = re.search(r'var contentTxt\s*=\s*"(.*?)";', html, re.S)
    if m:
        try:
            raw = json.loads('"' + m.group(1) + '"')
        except Exception:
            raw = m.group(1).replace('\\"', '"')
        body = clean_body(BeautifulSoup(raw, 'html.parser').get_text('\n', strip=True))

    source = ''
    text = clean(soup.get_text(' ', strip=True))
    mm = re.search(r'(\S+?)\s+\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', text)
    if mm:
        cand = mm.group(1)
        # 排除把标题当来源的情况
        if cand and cand != title and len(cand) <= 14:
            source = cand
    return {'标题': title, '正文': body, '来源': source}


def crawl_cankao(date):
    """参考消息网：全频道合并，按发布日期过滤，正文并发抓取"""
    aliases = ck_channels()
    logger.info('参考消息：发现 %s 个频道', len(aliases))
    seen, items = set(), []
    for alias in aliases:
        for it in ck_list(alias):
            if not it['time'].startswith(date) or it['url'] in seen:
                continue
            seen.add(it['url'])
            items.append(it)
    logger.info('参考消息：%s 命中 %s 篇', date, len(items))
    if not items:
        return []

    records = []
    with ThreadPoolExecutor(max_workers=JOBS) as pool:
        futures = {pool.submit(ck_article, it['url']): it for it in items}
        for fut in as_completed(futures):
            it = futures[fut]
            try:
                detail = fut.result() or {}
            except Exception as exc:
                logger.warning('参考消息正文解析失败 %s: %s', it['url'], exc)
                detail = {}
            body = clean_body(detail.get('正文') or '')
            records.append({
                '报纸': '参考消息',
                '发布日期': date,
                '版面序号': '',
                '版面名称': it['channel'],
                '标题': clean(detail.get('标题')) or it['title'],
                '副标题': '',
                '作者': '',
                '来源': clean(detail.get('来源')) or '参考消息',
                '摘要': body[:150],
                '正文': body,
                '字数': len(body),
                '链接': it['url'],
                '采集时间': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            })
    records.sort(key=lambda r: (r['版面名称'], r['标题']))
    logger.info('参考消息：正文完成 %s 篇', len(records))
    return records


def recent_dates(date, n):
    """以 date 为终点向前取 n 天（含 date），按时间正序"""
    end = datetime.strptime(date, '%Y-%m-%d')
    return [(end - timedelta(days=i)).strftime('%Y-%m-%d') for i in range(n - 1, -1, -1)]


def run_zhengce(date):
    """调用政策解读子模块（独立脚本），回看近 3 天，按链接去重合并"""
    script = os.path.join(os.path.dirname(os.path.abspath(__file__)), '政策解读_爬虫.py')
    if not os.path.exists(script):
        logger.warning('政策解读子模块缺失：%s', script)
        return None
    try:
        proc = subprocess.run(
            [sys.executable, script, '--until', date, '--days', '3', '--jobs', str(JOBS)],
            capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=1800)
        for line in (proc.stdout or '').strip().splitlines()[-4:]:
            logger.info('政策解读 | %s', line)
        if proc.returncode != 0:
            logger.warning('政策解读子模块退出码 %s：%s', proc.returncode, (proc.stderr or '')[-300:])
            return False
        return True
    except Exception as exc:
        logger.exception('政策解读子模块调用失败: %s', exc)
        return False


def build(paper, date, page, art, detail):
    body = clean_body(detail.get('正文') or '')
    title = clean(detail.get('标题')) or art.get('标题', '')
    return {
        '报纸': paper,
        '发布日期': date,
        '版面序号': detail.get('版面序号') or page.get('序号', ''),
        '版面名称': page.get('名称', ''),
        '标题': title,
        '副标题': clean(detail.get('副标题')),
        '作者': clean(detail.get('作者')),
        '来源': clean(detail.get('来源')) or paper,
        '摘要': body[:150],
        '正文': body,
        '字数': len(body),
        '链接': art.get('链接', ''),
        '采集时间': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
    }


def clean_body(body):
    lines = [re.sub(r'^[\s\u3000]+', '', x).strip() for x in body.split('\n')]
    return '\n'.join([x for x in lines if x])


# ---------------------------------------------------------------- 存储
def is_placeholder(rec):
    """过滤版面责编、导读、空标题且空正文的占位条目"""
    title = rec.get('标题') or ''
    if not title and not rec.get('正文'):
        return True
    return bool(re.match(r'^([一两二三四五六七八九十]+版|本版|责任)?责编|^责任编辑|^版式', title)) \
        or title in ('导读', '广告')


def save_records(paper, date, records, year_dir=None):
    records = [r for r in records if not is_placeholder(r)]
    if not records:
        return 0
    folder = os.path.join(OUT_DIR, paper, str(year_dir or date[:4]))
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f'{date}.csv')
    with WRITE_LOCK:
        rows = {}
        if os.path.exists(path):
            with open(path, 'r', encoding='utf-8-sig', newline='') as f:
                rows = {row['链接']: row for row in csv.DictReader(f)}
        for rec in records:
            key = rec['链接']
            if rec.get('正文'):
                # 正文抓取成功：以本次结果为准（避免旧的错漏字段残留）
                new = {k: str(rec.get(k) if rec.get(k) is not None else '') for k in FIELDS}
                old = rows.get(key)
                # 内容未变则保留旧记录（含采集时间），避免整表重写
                if old and all((old.get(k) or '') == new[k] for k in FIELDS if k != '采集时间'):
                    new = old
                rows[key] = new
            else:
                old = rows.get(key, {})
                rows[key] = {k: rec.get(k) or old.get(k, '') for k in FIELDS}
        rows = {k: v for k, v in rows.items() if not is_placeholder(v)}
        ordered = sorted(rows.values(), key=lambda r: (r.get('版面序号') or '', r.get('标题') or ''))
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(ordered)
        text = buf.getvalue()
        if os.path.exists(path):
            with open(path, 'r', encoding='utf-8-sig', newline='') as f:
                if f.read() == text:
                    return len(rows)  # 无变化不落盘
        with open(path, 'w', encoding='utf-8-sig', newline='') as f:
            f.write(text)
    return len(rows)


def combine_day(date):
    """把当日各报 CSV 合并为一张表（求是仅在其出版日出现）"""
    rows = []
    if os.path.isdir(OUT_DIR):
        for paper in PAPERS + ['求是', '参考消息']:
            path = os.path.join(OUT_DIR, paper, date[:4], f'{date}.csv')
            if os.path.exists(path):
                with open(path, 'r', encoding='utf-8-sig', newline='') as f:
                    rows.extend(list(csv.DictReader(f)))
    os.makedirs(COMBINE_DIR, exist_ok=True)
    out = os.path.join(COMBINE_DIR, f'{date}.csv')
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=FIELDS)
    writer.writeheader()
    writer.writerows(rows)
    text = buf.getvalue()
    if os.path.exists(out):
        with open(out, 'r', encoding='utf-8-sig', newline='') as f:
            if f.read() == text:
                return len(rows), out
    with open(out, 'w', encoding='utf-8-sig', newline='') as f:
        f.write(text)
    return len(rows), out


# ---------------------------------------------------------------- 主流程
CRAWLERS = {
    '人民日报': crawl_people,
    '光明日报': crawl_gmrb,
    '中国青年报': crawl_zqb,
    '经济日报': crawl_ce,
    '解放日报': crawl_jfdaily,
    '新华日报': crawl_xhby,
    '解放军报': crawl_jfjb,
    '工人日报': crawl_grrb,
}
PAPERS = list(CRAWLERS)
PERIODICALS = ['求是']
XINHUA = ['参考消息']
POLICY = ['政策解读']
TARGETS = PAPERS + PERIODICALS + XINHUA + POLICY

JOBS = 6
FETCH_BODY = True
QIUSHI_REFRESH = False
CATCHUP_DAYS = 4


def day_file(paper, date):
    return os.path.join(OUT_DIR, paper, date[:4], f'{date}.csv')


def filled(paper, date):
    """当日文件存在且至少有一条记录"""
    p = day_file(paper, date)
    if not os.path.exists(p):
        return False
    try:
        with open(p, encoding='utf-8-sig', newline='') as fh:
            for _ in csv.DictReader(fh):
                return True
    except Exception:
        return False
    return False


def run(date, papers, combine=False):
    logger.info('===== 开始抓取 %s：%s =====', date, '、'.join(papers))
    started = datetime.now()
    result = {}
    # 补漏：回看近 CATCHUP 天，补齐缺失或空的报纸分表（幂等）
    for d in recent_dates(date, CATCHUP_DAYS)[:-1]:
        for paper in [p for p in papers if p in CRAWLERS]:
            if filled(paper, d):
                continue
            logger.info('%s %s 缺失，补抓', paper, d)
            try:
                recs = CRAWLERS[paper](d)
            except Exception as exc:
                logger.exception('%s %s 补抓失败: %s', paper, d, exc)
                continue
            n = save_records(paper, d, recs)
            logger.info('%s %s 补抓完成：%s 条', paper, d, n)
    for paper in [p for p in papers if p in CRAWLERS]:
        if not FETCH_BODY:
            # 只抓版面与标题时走各报简化流程：仍调用适配器，但正文置空
            recs = run_titles_only(paper, date)
        else:
            try:
                recs = CRAWLERS[paper](date)
            except Exception as exc:
                logger.exception('%s 抓取失败: %s', paper, exc)
                recs = []
        total = save_records(paper, date, recs)
        result[paper] = (len(recs), total)
        logger.info('%s 完成：新增 %s 条，当日累计 %s 条', paper, len(recs), total)
    qiushi = None
    if '求是' in papers:
        qiushi = run_qiushi(date, fetch_body=FETCH_BODY, refresh=QIUSHI_REFRESH)
    xinhua = None
    if '参考消息' in papers:
        # 参考消息网全天滚动发稿，07:30 只能拿到前夜稿件，故回看近 3 天并去重合并
        total_new = total_all = 0
        for d in recent_dates(date, 3):
            if not FETCH_BODY:
                logger.info('参考消息：--no-body 模式跳过')
                break
            try:
                recs = crawl_cankao(d)
            except Exception as exc:
                logger.exception('参考消息 %s 抓取失败: %s', d, exc)
                recs = []
            total = save_records('参考消息', d, recs)
            total_new += len(recs)
            total_all += total
            logger.info('参考消息 %s 完成：新增 %s 条，当日累计 %s 条', d, len(recs), total)
        xinhua = (total_new, total_all)
    zhengce = None
    if '政策解读' in papers:
        zhengce = run_zhengce(date)
    count = sum(total for _, total in result.values())
    if combine:
        count, out = combine_day(date)
        logger.info('当日汇总 %s 条 -> %s', count, out)
    cost = (datetime.now() - started).total_seconds()
    logger.info('全部完成：%.1f 秒', cost)
    return result, count, qiushi, xinhua, zhengce


def run_titles_only(paper, date):
    """--no-body：仅标题（不访问正文页）"""
    funcs = {
        '人民日报': lambda d: titles_from_pc(crawl_people_pages(d), d, '人民日报'),
        '光明日报': lambda d: titles_from_pc(crawl_gmrb_pages(d), d, '光明日报'),
        '中国青年报': lambda d: titles_from_pc(crawl_zqb_pages(d), d, '中国青年报'),
        '经济日报': lambda d: titles_from_pc(crawl_ce_pages(d), d, '经济日报'),
        '新华日报': lambda d: titles_from_pc(crawl_xhby_pages(d), d, '新华日报'),
    }
    if paper in funcs:
        return funcs[paper](date)
    recs = CRAWLERS[paper](date)
    for rec in recs:
        rec['正文'], rec['摘要'], rec['字数'] = '', '', 0
    return recs


def crawl_people_pages(date):
    base = 'http://paper.people.com.cn/rmrb/'
    pages = parse_layout_pages(base + 'pc/layout/index.html', date)
    return pages or probe_pages(base + 'pc/layout/{ym}/{dd}/node_{n}.html', date)


def crawl_gmrb_pages(date):
    base = 'https://epaper.gmw.cn/gmrb/'
    pages = parse_layout_pages(base + 'html/layout/index.html', date)
    return pages or probe_pages(base + 'html/layout/{ym}/{dd}/node_{n}.html', date)


def crawl_zqb_pages(date):
    base = 'http://zqb.cyol.com/'
    pages = parse_layout_pages(base + 'pc/layout/index.html', date)
    return pages or probe_pages(base + 'pc/layout/{ym}/{dd}/node_{n}.html', date)


def crawl_ce_pages(date):
    base = 'http://paper.ce.cn/'
    pages = parse_layout_pages(base + 'pc/layout/index.html', date)
    return pages or probe_pages(base + 'pc/layout/{ym}/{dd}/node_{n}.html', date)


def crawl_xhby_pages(date):
    base = 'https://xh.xhby.net/'
    pages = parse_layout_pages(base + 'pc/layout/index.html', date)
    return pages or probe_pages(base + 'pc/layout/{ym}/{dd}/node_{n}.html', date, zero_pad=False)


def titles_from_pc(pages, date, paper):
    records = []
    for page in pages:
        for art in articles_on_node(page['url'], date):
            records.append(build(paper, date, page, art, {'正文': ''}))
    return records


def main():
    global JOBS, FETCH_BODY, QIUSHI_REFRESH
    parser = argparse.ArgumentParser(description='八大党报电子报爬虫（每日全量）')
    parser.add_argument('--date', default=datetime.now().strftime('%Y-%m-%d'), help='抓取日期 YYYY-MM-DD')
    parser.add_argument('--papers', default='', help='逗号分隔的报纸名，默认全部')
    parser.add_argument('--jobs', type=int, default=6, help='正文并发数')
    parser.add_argument('--no-body', action='store_true', help='不抓正文，仅标题与版面')
    parser.add_argument('--combine', dest='combine', action='store_true', default=True, help='生成当日八报合并表（默认开启）')
    parser.add_argument('--no-combine', dest='combine', action='store_false', help='不生成当日合并表')
    parser.add_argument('--combine-only', action='store_true', help='仅重建当日汇总表')
    parser.add_argument('--no-qiushi', action='store_true', help='跳过《求是》增量检查')
    parser.add_argument('--qiushi-refresh', action='store_true', help='重抓《求是》本年度全部已出版期次（解析规则变更时用）')
    parser.add_argument('--no-xinhua', action='store_true', help='跳过新华社系（参考消息）')
    parser.add_argument('--no-zhengce', action='store_true', help='跳过政策解读子模块')
    args = parser.parse_args()

    JOBS = max(1, args.jobs)
    FETCH_BODY = not args.no_body
    QIUSHI_REFRESH = args.qiushi_refresh
    date = args.date
    try:
        datetime.strptime(date, '%Y-%m-%d')
    except ValueError:
        parser.error('--date 需为 YYYY-MM-DD')

    if args.combine_only:
        count, out = combine_day(date)
        print(f'当日汇总 {count} 条 -> {out}')
        return

    papers = [p.strip() for p in args.papers.split(',') if p.strip()] or list(TARGETS)
    if args.no_qiushi:
        papers = [p for p in papers if p != '求是']
    if args.no_xinhua:
        papers = [p for p in papers if p != '参考消息']
    if args.no_zhengce:
        papers = [p for p in papers if p != '政策解读']
    unknown = [p for p in papers if p not in CRAWLERS and p not in PERIODICALS
               and p not in XINHUA and p not in POLICY]
    if unknown:
        parser.error('未知报纸: ' + '、'.join(unknown))

    result, count, qiushi, xinhua, zhengce = run(date, papers, combine=args.combine)

    print('\n' + '=' * 46)
    print(f'{date} 八大报纸抓取结果')
    print('=' * 46)
    for paper, (new, total) in result.items():
        print(f'{paper:<8} 本次 {new:>4} 条   当日累计 {total:>4} 条')
    if qiushi is not None:
        issues, articles = qiushi
        if issues:
            print(f'{"求是":<8} 新增 {len(issues)} 期（{",".join(i["期次"] for i in issues)}）  {articles:>4} 篇')
        else:
            print(f'{"求是":<8} 无新期次')
    if xinhua is not None:
        new, total = xinhua
        print(f'{"参考消息":<8} 本次 {new:>4} 条   当日累计 {total:>4} 条')
    if zhengce is not None:
        print(f'{"政策解读":<8} {"已同步" if zhengce else "同步失败"}  ->  数据/政策解读/')
    print('-' * 46)
    print(f'当日合计 {count} 条（按报纸分表存储）')
    if args.combine:
        print(f'合并总表：{os.path.join(COMBINE_DIR, date + ".csv")}')


if __name__ == '__main__':
    main()
