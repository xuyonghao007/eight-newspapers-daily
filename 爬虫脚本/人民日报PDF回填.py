# -*- coding: utf-8 -*-
"""
人民日报 2021–2022 版面 PDF 文本回填

背景:
    2021-2022 的版面 HTML（nbs.D110000renmrb_01.htm）对该时段返回 403，仅 PDF 可访问。
    PDF 地址: http://paper.people.com.cn/rmrb/images/{y}-{m}/{d}/{NN}/rmrb{y}{m}{d}{NN}.pdf
    每版 PDF 自带文本层（实测 2021-07-14 第01版可抽 5,800 余字），用 pypdf 抽取整版文本。

产物:
    数据/八大报纸/人民日报/{年}/{日期}.csv          版面级记录（标题=第NN版，正文=整版文本）
    数据/报纸PDF/人民日报/{年}/{日期}/rmrb{y}{m}{d}{NN}.pdf

用法:
    python 人民日报PDF回填.py                        # 2021-01-01 ~ 2022-12-31
    python 人民日报PDF回填.py --from 2021-07-01 --to 2021-07-05
    python 人民日报PDF回填.py --no-pdf               # 只抽文本，不保留 PDF
    python 人民日报PDF回填.py --workers 3 --report
"""
import os
import re
import sys
import csv
import time
import logging
import argparse
import importlib.util
import threading
from datetime import datetime, date, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
MAIN = os.path.join(HERE, '八大报纸_爬虫.py')
LOG = os.path.join(ROOT, '数据', '八大报纸', '人民日报PDF回填日志.txt')
PDF_DIR = os.path.join(ROOT, '数据', '报纸PDF', '人民日报')

# pypdf 对部分字体字典会刷大量 WARNING，这里压掉
logging.getLogger('pypdf').setLevel(logging.ERROR)

spec = importlib.util.spec_from_file_location('bazhi', MAIN)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

PUA = re.compile('[\ue000-\uf8ff\U000f0000-\U000ffffd]')
UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36')
HEADERS = {'User-Agent': UA, 'Referer': 'http://paper.people.com.cn/rmrb/'}

_lock = threading.Lock()
_stat = {'days': 0, 'pdf': 0, 'text': 0, 'miss': 0}


def log(msg, *a):
    line = datetime.now().strftime('%H:%M:%S') + ' ' + (msg % a if a else msg)
    with _lock:
        print(line, flush=True)
        try:
            with open(LOG, 'a', encoding='utf-8') as fh:
                fh.write('%s %s\n' % (datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                                      msg % a if a else msg))
        except Exception:
            pass


def dates(a, b):
    d0, d1 = date.fromisoformat(a), date.fromisoformat(b)
    while d0 <= d1:
        yield d0.isoformat()
        d0 += timedelta(days=1)


def pdf_url(d, nn):
    y, mo, dd = d.split('-')
    return ('http://paper.people.com.cn/rmrb/images/%s-%s/%s/%s/rmrb%s%s%s%s.pdf'
            % (y, mo, dd, nn, y, mo, dd, nn))


def download(url, path):
    for i in range(3):
        try:
            r = requests.get(url, headers=HEADERS, timeout=60)
            if r.status_code == 200 and r.content[:4] == b'%PDF':
                os.makedirs(os.path.dirname(path), exist_ok=True)
                tmp = path + '.tmp'
                with open(tmp, 'wb') as fh:
                    fh.write(r.content)
                os.replace(tmp, path)
                return r.content
            if r.status_code == 404:
                return None
        except Exception:
            pass
        time.sleep(1 + i)
    return None


def extract_text(content):
    try:
        import io
        import pypdf
        reader = pypdf.PdfReader(io.BytesIO(content))
        return '\n'.join((p.extract_text() or '') for p in reader.pages)
    except Exception as exc:
        log('PDF 解析失败: %s', str(exc)[:60])
        return ''


def clean_pdf_text(text):
    if not text:
        return ''
    text = PUA.sub('', text).replace('\u3000', ' ')
    # PDF 抽取常把汉字之间塞入空格，按「汉字-空格-汉字」折叠
    text = re.sub(r'(?<=[\u4e00-\u9fa5])[ ]+(?=[\u4e00-\u9fa5])', '', text)
    lines = [re.sub(r'[ \t]+', ' ', x).strip() for x in text.split('\n')]
    return '\n'.join([x for x in lines if x])


def existing_pages(paper, d):
    p = m.day_file(paper, d)
    if not os.path.exists(p):
        return set()
    try:
        with open(p, encoding='utf-8-sig', newline='') as fh:
            return {r.get('版面序号') for r in csv.DictReader(fh) if r.get('版面序号')}
    except Exception:
        return set()


def crawl_day(d, keep_pdf=True, max_page=32, jobs=4):
    have = existing_pages('人民日报', d)
    urls = [(nn, pdf_url(d, '%02d' % nn)) for nn in range(1, max_page + 1)]
    results = {}

    def one(item):
        nn, url = item
        nn_s = '%02d' % nn
        if nn_s in have:
            return nn, 'skip', None
        path = os.path.join(PDF_DIR, d[:4], d, 'rmrb%s%s.pdf' % (d.replace('-', ''), nn_s))
        content = download(url, path) if keep_pdf else None
        if content is None:
            r = requests.get(url, headers=HEADERS, timeout=60)
            if r.status_code != 200 or r.content[:4] != b'%PDF':
                return nn, 'miss', None
            content = r.content
        text = clean_pdf_text(extract_text(content))
        return nn, text, url

    with ThreadPoolExecutor(max_workers=jobs) as pool:
        futs = [pool.submit(one, it) for it in urls]
        for fut in as_completed(futs):
            try:
                nn, text, url = fut.result()
            except Exception as exc:
                log('%s 版解析异常: %s', d, str(exc)[:60])
                continue
            if text == 'skip':
                continue
            if text == 'miss':
                results[nn] = None
                continue
            results[nn] = (text, url)

    # 连续 2 版缺失即视为版面结束（跳过的版本按已有页计为存在）
    pages = sorted(results)
    last = 0
    gap = 0
    for nn in range(1, max_page + 1):
        if results.get(nn) is not None or '%02d' % nn in have:
            last, gap = nn, 0
        else:
            gap += 1
            if gap >= 2:
                break

    records = []
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    for nn in range(1, last + 1):
        item = results.get(nn)
        if not item:
            continue
        text, url = item
        records.append({
            '报纸': '人民日报', '发布日期': d, '版面序号': '%02d' % nn,
            '版面名称': '第%02d版' % nn,
            '标题': '人民日报 %s 第%02d版' % (d, nn),
            '副标题': '', '作者': '', '来源': '人民日报（版面PDF）',
            '摘要': text[:150], '正文': text, '字数': len(text),
            '链接': url, '采集时间': now,
        })
    n = m.save_records('人民日报', d, records) if records else 0
    with _lock:
        _stat['days'] += 1
        _stat['pdf'] += len(records)
        _stat['text'] += sum(1 for r in records if r['正文'])
        _stat['miss'] += (last - len(records))
    log('%s  版面 %s 个，入库 %s 条' % (d, len(records), n))
    return n


def report(a, b):
    print('\n日期        版面  有文本  总字数')
    print('-' * 44)
    have = total_p = total_t = total_c = 0
    for d in dates(a, b):
        p = m.day_file('人民日报', d)
        if not os.path.exists(p):
            continue
        try:
            with open(p, encoding='utf-8-sig', newline='') as fh:
                rows = list(csv.DictReader(fh))
        except Exception:
            continue
        if not rows:
            continue
        have += 1
        total_p += len(rows)
        total_t += sum(1 for r in rows if r.get('正文'))
        total_c += sum(int(r.get('字数') or 0) for r in rows)
    print('有数据天数 %s / 总天数 %s，版面 %s 个，有文本 %s 个，总字数 %s'
          % (have, len(list(dates(a, b))), total_p, total_t, total_c))


def main():
    ap = argparse.ArgumentParser(description='人民日报 2021-2022 版面 PDF 文本回填')
    ap.add_argument('--from', dest='start', default='2021-01-01')
    ap.add_argument('--to', dest='end', default='2022-12-31')
    ap.add_argument('--workers', type=int, default=3, help='日期并发数')
    ap.add_argument('--jobs', type=int, default=4, help='单日版面并发数')
    ap.add_argument('--no-pdf', action='store_true', help='不保留 PDF 文件')
    ap.add_argument('--report', action='store_true')
    args = ap.parse_args()

    if args.report:
        report(args.start, args.end)
        return 0

    todo = [d for d in dates(args.start, args.end) if not m.filled('人民日报', d)]
    log('待抓 %s 天，并发 %s×%s，区间 %s ~ %s', len(todo), args.workers, args.jobs,
        args.start, args.end)
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futs = [pool.submit(crawl_day, d, not args.no_pdf, 32, args.jobs) for d in todo]
        for i, _ in enumerate(as_completed(futs), 1):
            if i % 20 == 0:
                el = time.time() - t0
                log('进度 %s/%s  版面 %s  用时 %.0f 分  速度 %.1f 天/分',
                    i, len(todo), _stat['pdf'], el / 60, i / el * 60)
    log('完成：天数 %s，版面 %s（有文本 %s），用时 %.1f 分钟',
        _stat['days'], _stat['pdf'], _stat['text'], (time.time() - t0) / 60)
    report(args.start, args.end)
    return 0


if __name__ == '__main__':
    sys.exit(main())
