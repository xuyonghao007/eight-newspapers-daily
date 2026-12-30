# -*- coding: utf-8 -*-
"""
省级 / 其他重要报纸电子报爬虫（独立于八大党报，落盘到 数据\\省级报纸）

已适配（2026-12 实测，均为站点公开的 date 直达路径）:
    河南日报    2016-01-01 起   http://newpaper.dahe.cn/hnrb/html/{Y}-{m}/{d}/node_N.htm
    中国教育报  2024 起         http://paper.jyb.cn/zgjyb/html/{Y}-{m}/{d}/node_N.htm
    黑龙江日报  2021 起         http://epaper.hljnews.cn/hljrb/pc/layout/{Y}{m}/{d}/node_NN.html
    重庆日报    2020 起         http://epaper.cqrb.cn/cqrb/{Y}-{m}/{d}/NNN/node.htm

未适配（探测结论，避免重复踩坑）:
    法制日报   正文为版面图片 + 热点坐标，无文本层 —— 仅能取标题
    内蒙古日报 站点只保留当日版面，历史 404
    天津日报   新版仅 2025 起，早期 404
    北京/上海(文汇)/浙江/河北/安徽/福建/江西/山东/湖北/湖南/广东(南方)/
    广西/海南/四川/贵州/云南/西藏/陕西/甘肃/青海/宁夏/新疆/辽宁/吉林
              页面为 JS 跳转或需登录态，直连拿不到 date 路径；部分站点（南方日报、
              北京日报）已改为前端渲染，需浏览器内核才能取到列表

字段与八大党报一致（不含合并表）:
    报纸/发布日期/版面序号/版面名称/标题/副标题/作者/来源/摘要/正文/字数/链接/采集时间

用法:
    python 省级报纸_爬虫.py                          # 全部已适配报纸，抓今天
    python 省级报纸_爬虫.py --papers 河南日报 --date 2025-06-15
    python 省级报纸_爬虫.py --backfill               # 从各报起始日回填到昨天
    python 省级报纸_爬虫.py --backfill --from 2020-01-01 --to 2020-12-31
    python 省级报纸_爬虫.py --report                 # 覆盖率报表
"""
import os
import re
import sys
import csv
import io
import time
import json
import argparse
import threading
from datetime import datetime, date, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
OUT_DIR = os.path.join(ROOT, '数据', '省级报纸')
LOG_FILE = os.path.join(OUT_DIR, '运行日志.txt')

FIELDS = ['报纸', '发布日期', '版面序号', '版面名称', '标题', '副标题', '作者',
          '来源', '摘要', '正文', '字数', '链接', '采集时间']

HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
}

# ---------------------------------------------------------------- 报头配置
# node: 版面页文件名模板，{n} 为版面号；pad>0 时补零
# art:  版面页内文章链接正则
# body: 正文选择器候选（按顺序取命中且最长者）
PAPER_CFG = {
    '河南日报': dict(
        base='http://newpaper.dahe.cn/hnrb/html/{Y}-{m}/{d}/',
        node='node_{n}.htm', pad=0, maxpage=40,
        art=r'/content_10_\d+\.htm',
        body=['#articleContent', 'div.content', '#ozoom'],
        start='2016-01-01'),
    '中国教育报': dict(
        base='http://paper.jyb.cn/zgjyb/html/{Y}-{m}/{d}/',
        node='node_{n}.htm', pad=0, maxpage=40,
        art=r'/content_\d+_\d+\.htm',
        body=['#ozoom', 'div.content', '#articleContent'],
        start='2024-01-01'),
    '黑龙江日报': dict(
        base='http://epaper.hljnews.cn/hljrb/pc/layout/{Y}{m}/{d}/',
        node='node_{n:02d}.html', pad=2, maxpage=32,
        art=r'/pc/con/\d{6}/\d{2}/content_\d+\.html',
        body=['founder-content', 'div.newsdetatext', '#ozoom', 'div.content'],
        start='2021-01-01'),
    '重庆日报': dict(
        base='http://epaper.cqrb.cn/cqrb/{Y}-{m}/{d}/',
        node='{n:03d}/node.htm', pad=3, maxpage=32,
        art=r'/content_rb_\d+\.htm',
        body=['#ozoom', 'div.content', '#articleContent', 'div.article'],
        start='2020-01-01'),
    '天津日报': dict(
        base='http://epaper.tianjinwe.com/tjrb/html/{Y}-{m}/{d}/',
        node='node_{n}.htm', pad=0, maxpage=32,
        art=r'/content_\d+_\d+\.htm',
        body=['#ozoom', 'div.content', '#articleContent'],
        start='2024-01-01'),
    '内蒙古日报': dict(
        base='https://szb.northnews.cn/nmgrb/html/{Y}-{m}/{d}/',
        node='node_{n}.htm', pad=0, maxpage=32,
        art=r'/content_\d+_\d+\.htm',
        body=['#ozoom', 'div.content', '#articleContent'],
        start='2025-04-01'),
    # 浙江日报版面编号按当日版面数顺延（头版不一定为 1），用已知存在的 node 页作入口再解析导航
    '浙江日报': dict(
        base='http://zjrb.zjol.com.cn/html/{Y}-{m}/{d}/',
        node='node_{n}.htm', pad=0, maxpage=48, entry=18,
        art=r'/content_\d+\.htm',
        body=['#ozoom', 'div.content', '#articleContent'],
        start='2010-01-01'),
    # 河北日报：方正「pc/paper/layout」新版，版面页 node_NN.html，正文 /pc/paper/c/
    '河北日报': dict(
        base='https://hbrb.hebnews.cn/pc/paper/layout/{Y}{m}/{d}/',
        node='node_{n:02d}.html', pad=2, maxpage=32,
        art=r'/pc/paper/c/\d{6}/\d{2}/content_\d+\.html',
        body=['#ozoom', 'div.content', 'founder-content'],
        start='2025-01-01'),  # 2024 及以前为版面 PDF，无 HTML 正文
}

_thread = threading.local()
_write_lock = threading.Lock()
_host_lock = threading.Lock()
_host_next = {}
# 站点级最小请求间隔（秒）：省级站点多为小型服务器，过快会返回 403
HOST_INTERVAL = float(os.environ.get('PROV_HOST_INTERVAL', '0.35'))


def _throttle(url):
    iv = HOST_INTERVAL
    if not iv:
        return
    host = re.sub(r'^https?://([^/:]+).*$', r'\1', url)
    with _host_lock:
        now = time.time()
        nxt = _host_next.get(host, 0)
        _host_next[host] = max(now, nxt) + iv
        wait = max(0.0, nxt - now)
    if wait:
        time.sleep(wait)


def session():
    s = getattr(_thread, 's', None)
    if s is None:
        s = requests.Session()
        s.headers.update(HEADERS)
        _thread.s = s
    return s


def fetch(url, retries=2, timeout=25):
    for i in range(retries):
        _throttle(url)
        try:
            r = session().get(url, timeout=timeout)
            if r.status_code == 200:
                t = r.content.decode('utf-8', 'ignore')
                if re.search(r'charset=["\']?(gb2312|gbk|gb18030)', t[:1200], re.I):
                    t = r.content.decode('gb18030', 'ignore')
                return t
            if r.status_code == 404:
                return None
            if r.status_code in (403, 429, 503):
                # 站点限流：退避后重试，避免整段数据被误判为「无内容」
                time.sleep(HOST_INTERVAL * 20 * (i + 1))
                continue
        except Exception:
            time.sleep(1 + i)
    return None


def clean(x):
    return re.sub(r'\s+', ' ', (x or '').replace('\u3000', ' ')).strip()


def log(msg, *a):
    line = datetime.now().strftime('%H:%M:%S ') + (msg % a if a else msg)
    with _write_lock:
        print(line, flush=True)
        try:
            os.makedirs(OUT_DIR, exist_ok=True)
            with open(LOG_FILE, 'a', encoding='utf-8') as fh:
                fh.write('%s %s\n' % (datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                                      msg % a if a else msg))
        except Exception:
            pass


def dates(a, b):
    d0, d1 = date.fromisoformat(a), date.fromisoformat(b)
    while d0 <= d1:
        yield d0.isoformat()
        d0 += timedelta(days=1)


def day_file(paper, d):
    return os.path.join(OUT_DIR, paper, d[:4], '%s.csv' % d)


def filled(paper, d):
    p = day_file(paper, d)
    if not os.path.exists(p):
        return False
    try:
        with open(p, encoding='utf-8-sig', newline='') as fh:
            return any(True for _ in csv.DictReader(fh))
    except Exception:
        return False


# ---------------------------------------------------------------- 抓取
def page_url(cfg, d, n):
    y, mo, dd = d.split('-')
    fname = cfg['node'].format(n=n)
    return cfg['base'].format(Y=y, m=mo, d=dd) + fname


def layout_pages(paper, d):
    """返回 [(版面号, 版面url, 版面名)]：入口页 + 页面内 node 导航 + 顺序探测补齐"""
    cfg = PAPER_CFG[paper]
    entry = cfg.get('entry', 1)
    first = page_url(cfg, d, entry)
    html = fetch(first)
    if html is None:
        return []
    pages = {entry: (first, html)}
    soup = BeautifulSoup(html, 'lxml')
    node_pat = re.compile(r'node_[\d]+\.(?:htm|html)')
    for a in soup.select('a[href]'):
        h = a['href']
        if not node_pat.search(h):
            continue
        u = urljoin(first, h)
        m = re.search(r'node_(\d+)\.(?:htm|html)', u)
        if not m:
            continue
        num = int(m.group(1))
        if 1 <= num <= cfg['maxpage'] and num not in pages:
            pages[num] = (u, None)
    # 入口页导航已列出多个版面时不再逐个探测，省掉大量无效请求
    if len(pages) >= 3:
        miss = 0
        for n in range(1, cfg['maxpage'] + 1):
            if n in pages:
                continue
            if cfg.get('entry') and n < entry and len(pages) >= 8:
                continue
            u = page_url(cfg, d, n)
            h = fetch(u, retries=1)
            if h is None:
                miss += 1
                if miss >= 2:
                    break
                continue
            miss = 0
            pages[n] = (u, h)
    else:
        miss = 0
        for n in range(2, cfg['maxpage'] + 1):
            if n in pages:
                miss = 0
                continue
            u = page_url(cfg, d, n)
            h = fetch(u, retries=1)
            if h is None:
                miss += 1
                if miss >= 2 and len(pages) > 1:
                    break
                continue
            miss = 0
            pages[n] = (u, h)
    out = []
    for n in sorted(pages):
        u, h = pages[n]
        if h is None:
            h = fetch(u)
            if h is None:
                continue
        s = BeautifulSoup(h, 'lxml')
        title = ''
        if s.title:
            title = clean(s.title.get_text())
        # 版面名：优先「第N版：xxx」，其次「报纸名-版面名」后缀
        m = re.search(r'第\s*(\d+)\s*版[：:]\s*([^_\-\s|]+)', title)
        name = m.group(2) if m else ''
        if not name and '-' in title:
            tail = clean(title.rsplit('-', 1)[-1])
            if 1 < len(tail) <= 12:
                name = tail
        if not name:
            m2 = s.select_one('div.banmian, span.banmian, .pageName, .ban-name')
            if m2:
                name = clean(m2.get_text())
        out.append((n, u, name or '第%02d版' % n))
    return out


def article_body(paper, url):
    cfg = PAPER_CFG[paper]
    html = fetch(url)
    if not html:
        return '', '', ''
    s = BeautifulSoup(html, 'lxml')
    title = ''
    for sel in ('h1', 'div.newsdetatit h3', '.article h1', '.title'):
        el = s.select_one(sel)
        if el and clean(el.get_text()):
            title = clean(el.get_text())
            break
    if not title and s.title:
        title = clean(s.title.get_text()).split('_')[0].split('-')[0]
    sub = ''
    for sel in ('div.sub', 'h2', '.subtitle', '.sub-title'):
        el = s.select_one(sel)
        if el and clean(el.get_text()):
            sub = clean(el.get_text())
            break
    best = ''
    for sel in cfg['body']:
        el = s.select_one(sel)
        if not el:
            continue
        for br in el.find_all('br'):
            br.replace_with('\n')
        lines = [clean(x) for x in el.get_text('\n').split('\n')]
        txt = '\n'.join([x for x in lines if x])
        if len(txt) > len(best):
            best = txt
    return title, sub, best


def crawl_day(paper, d, jobs=6):
    cfg = PAPER_CFG[paper]
    pages = layout_pages(paper, d)
    if not pages:
        return []
    art_re = re.compile(cfg['art'])
    tasks = []
    seen = set()
    for num, purl, pname in pages:
        html = fetch(purl)
        if not html:
            continue
        soup = BeautifulSoup(html, 'lxml')
        for a in soup.select('a[href]'):
            u = urljoin(purl, a['href'])
            if not art_re.search(u) or u in seen:
                continue
            seen.add(u)
            title = clean(a.get_text())
            if title in ('', '上一篇', '下一篇', '无标题'):
                title = ''
            tasks.append((num, pname, u, title))
    if not tasks:
        return []
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    recs = []

    def one(t):
        num, pname, u, title = t
        t2, sub, body = article_body(paper, u)
        return {
            '报纸': paper, '发布日期': d, '版面序号': '%02d' % num,
            '版面名称': pname, '标题': title or t2, '副标题': sub,
            '作者': '', '来源': paper, '摘要': body[:150].replace('\n', ' '),
            '正文': body, '字数': len(body), '链接': u, '采集时间': now,
        }

    with ThreadPoolExecutor(max_workers=max(1, jobs)) as pool:
        for r in pool.map(one, tasks):
            recs.append(r)
    return recs


def save(paper, d, recs):
    # 过滤版面导航/导读等无实质正文的占位条目
    recs = [r for r in recs if r['正文'] and len(r['正文']) >= 20]
    if not recs:
        return 0
    folder = os.path.join(OUT_DIR, paper, d[:4])
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, '%s.csv' % d)
    with _write_lock:
        rows = {}
        if os.path.exists(path):
            with open(path, encoding='utf-8-sig', newline='') as fh:
                rows = {r['链接']: r for r in csv.DictReader(fh)}
        for r in recs:
            rows[r['链接']] = {k: str(r.get(k) or '') for k in FIELDS}
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(sorted(rows.values(), key=lambda x: (x.get('版面序号') or '',
                                                        x.get('标题') or '')))
        text = buf.getvalue()
        old = None
        if os.path.exists(path):
            with open(path, encoding='utf-8-sig', newline='') as fh:
                old = fh.read()
        if old != text:
            with open(path, 'w', encoding='utf-8-sig', newline='') as fh:
                fh.write(text)
        return len(rows)


def do_day(paper, d, jobs):
    try:
        recs = crawl_day(paper, d, jobs)
    except Exception as exc:
        log('%s %s 失败：%s', paper, d, str(exc)[:80])
        return 0
    n = save(paper, d, recs)
    if n:
        body = sum(1 for r in recs if r['正文'])
        log('%s %s  %s 条（有正文 %s）', paper, d, n, body)
    return n


def report(papers, start, end):
    print('\n报纸            年    应有  实有  条数   覆盖率')
    print('-' * 56)
    for p in papers:
        st = PAPER_CFG[p]['start']
        for y in range(int(st[:4]), int(end[:4]) + 1):
            s = max(start, '%d-01-01' % y, st)
            e = min(end, '%d-12-31' % y, date.today().isoformat())
            if s > e:
                continue
            need = (date.fromisoformat(e) - date.fromisoformat(s)).days + 1
            have = arts = 0
            for d in dates(s, e):
                fp = day_file(p, d)
                if not os.path.exists(fp):
                    continue
                try:
                    with open(fp, encoding='utf-8-sig', newline='') as fh:
                        rows = list(csv.DictReader(fh))
                except Exception:
                    continue
                if rows:
                    have += 1
                    arts += len(rows)
            pct = '%5.1f%%' % (have / need * 100) if need else '  -  '
            print('%-12s %5d %5d %5d %6d %s' % (p, y, need, have, arts, pct))


def main():
    ap = argparse.ArgumentParser(description='省级/其他重要报纸电子报爬虫')
    ap.add_argument('--papers', default=','.join(PAPER_CFG))
    ap.add_argument('--date', default=date.today().isoformat())
    ap.add_argument('--from', dest='start', default=None)
    ap.add_argument('--to', dest='end', default=None)
    ap.add_argument('--backfill', action='store_true', help='按各报起始日回填')
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--jobs', type=int, default=6)
    ap.add_argument('--report', action='store_true')
    args = ap.parse_args()

    papers = [p.strip() for p in args.papers.split(',') if p.strip()]
    bad = [p for p in papers if p not in PAPER_CFG]
    if bad:
        ap.error('未适配的报纸: ' + '、'.join(bad) + '（可选：' + '、'.join(PAPER_CFG) + '）')

    if args.report:
        s = args.start or min(PAPER_CFG[p]['start'] for p in papers)
        e = args.end or date.today().isoformat()
        report(papers, s, e)
        return 0

    if args.backfill:
        todo = []
        for p in papers:
            s = max(args.start or PAPER_CFG[p]['start'], PAPER_CFG[p]['start'])
            e = args.end or (date.today() - timedelta(days=1)).isoformat()
            if s > e:
                continue
            todo += [(p, d) for d in dates(s, e) if not filled(p, d)]
    else:
        todo = [(p, args.date) for p in papers]

    if not todo:
        log('无待抓任务')
        report(papers, args.start or '2010-01-01', args.end or date.today().isoformat())
        return 0

    log('待抓 %s 个「报纸-日期」', len(todo))
    t0 = time.time()
    done = 0
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futs = {pool.submit(do_day, p, d, args.jobs): (p, d) for p, d in todo}
        for i, _ in enumerate(as_completed(futs), 1):
            done += 1
            if i % 50 == 0:
                el = time.time() - t0
                log('进度 %s/%s  用时 %.0f 分  速度 %.0f 天/分',
                    i, len(todo), el / 60, i / max(el, .01) * 60)
    log('完成：%s 个任务，用时 %.1f 分钟', done, (time.time() - t0) / 60)
    report(papers, args.start or min(PAPER_CFG[p]['start'] for p in papers),
           args.end or date.today().isoformat())
    return 0


if __name__ == '__main__':
    sys.exit(main())
