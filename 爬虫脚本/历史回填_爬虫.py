# -*- coding: utf-8 -*-
"""
八大报纸历史回填（默认 2021-01-01 ~ 2025-12-31）

特点:
    断点续跑  —— 已有非空分表直接跳过，中断后重跑即可继续
    并行      —— 外层按「报纸-日期」并发，内层复用主脚本正文并发
    覆盖率自检 —— 结束时按 报纸 × 年份 输出应有/实有天数

用法:
    python 历史回填_爬虫.py                          # 2021-01-01 ~ 2025-12-31
    python 历史回填_爬虫.py --from 2021-01-01 --to 2021-01-31
    python 历史回填_爬虫.py --papers 光明日报,中国青年报
    python 历史回填_爬虫.py --workers 3 --jobs 6
    python 历史回填_爬虫.py --report                 # 只出覆盖率报表，不抓取

各报历史可得性（2026-12 实测）:
    光明日报 / 中国青年报 / 经济日报 / 新华日报 / 工人日报   2021-01 起可用
    人民日报                                              2023-01 起（2021-2022 站点返回 403）
    解放日报                                              2024-12 起（更早无 navi.json）
    解放军报                                              数字报接口仅保留 2026-01-01 之后，更早历史不可得
"""
import os
import sys
import csv
import time
import argparse
import importlib.util
import threading
from datetime import datetime, date, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAIN = os.path.join(os.path.dirname(os.path.abspath(__file__)), '八大报纸_爬虫.py')
LOG = os.path.join(ROOT, '数据', '八大报纸', '历史回填日志.txt')

spec = importlib.util.spec_from_file_location('bazhi', MAIN)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

# 各报历史起点；None 表示无法回填
HIST_START = {
    '人民日报': '2023-01-01',
    '光明日报': '2010-01-01',   # 旧版电子报最早到 2010-01-01
    '中国青年报': '2010-12-20',  # 旧版电子报最早到 2010-12-20
    '经济日报': '2008-01-28',   # 旧版电子报最早到 2008-01-28
    '解放日报': '2024-12-16',
    '新华日报': '2020-08-01',
    '解放军报': '2026-01-01',   # 该报数字报接口只保留 2026 年起数据
    '工人日报': '2008-12-16',   # 旧版电子报最早到 2008-12-16
}

_lock = threading.Lock()
_done = {'n': 0, 'art': 0}


def log(msg, *a):
    line = datetime.now().strftime('%H:%M:%S') + ' ' + (msg % a if a else msg)
    with _lock:
        print(line, flush=True)
        try:
            with open(LOG, 'a', encoding='utf-8') as f:
                f.write(f'{datetime.now():%Y-%m-%d %H:%M:%S} {msg % a if a else msg}\n')
        except Exception:
            pass


def dates(start, end):
    d0 = date.fromisoformat(start)
    d1 = date.fromisoformat(end)
    while d0 <= d1:
        yield d0.isoformat()
        d0 += timedelta(days=1)


def tasks_for(papers, start, end, recent_first=False):
    per = {}
    for p in papers:
        st = HIST_START.get(p)
        if not st:
            log('跳过 %s：历史版面接口不可用', p)
            continue
        s = max(start, st)
        if s > end:
            log('跳过 %s：起点 %s 晚于结束日', p, s)
            continue
        per[p] = [d for d in dates(s, end) if not m.filled(p, d)]
        if recent_first:
            per[p].reverse()
    # 按日期轮转交错，让并发 worker 分散到不同报纸，避免集中压单一站点
    out, i = [], 0
    while True:
        hit = False
        for p in papers:
            lst = per.get(p) or []
            if i < len(lst):
                out.append((p, lst[i]))
                hit = True
        if not hit:
            break
        i += 1
    return out


def work(paper, d):
    t0 = time.time()
    try:
        recs = m.CRAWLERS[paper](d)
    except Exception as exc:
        log('%s %s 失败：%s', paper, d, str(exc)[:80])
        return 0
    t1 = time.time()
    n = m.save_records(paper, d, recs) if recs else 0
    t2 = time.time()
    with _lock:
        _done['n'] += 1
        _done['art'] += n
    if n:
        log('%s %s  %s 条  抓%.1fs 存%.1fs', paper, d, n, t1 - t0, t2 - t1)
    return n


def report(papers, start, end):
    print('\n报纸      年份   应有   实有   条数   覆盖率')
    print('-' * 52)
    for p in papers:
        st = HIST_START.get(p) or '9999'
        for y in range(int(start[:4]), int(end[:4]) + 1):
            ys, ye = f'{y}-01-01', f'{y}-12-31'
            s, e = max(start, ys, st), min(end, ye)
            if s > e:
                continue
            need = (date.fromisoformat(min(e, date.today().isoformat())) -
                    date.fromisoformat(s)).days + 1
            need = max(0, need)
            have = arts = 0
            for d in dates(s, e):
                fp = m.day_file(p, d)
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
            pct = f'{have / need * 100:5.1f}%' if need else '   -  '
            print(f'{p:<9} {y}  {need:>4}  {have:>4}  {arts:>6}  {pct}')


def main():
    ap = argparse.ArgumentParser(description='八大报纸历史回填')
    ap.add_argument('--from', dest='start', default='2021-01-01')
    ap.add_argument('--to', dest='end', default='2025-12-31')
    ap.add_argument('--papers', default=','.join(HIST_START))
    ap.add_argument('--workers', type=int, default=6, help='「报纸-日期」并发数')
    ap.add_argument('--jobs', type=int, default=6, help='单日报纸内的正文并发数')
    ap.add_argument('--report', action='store_true', help='只输出覆盖率报表')
    ap.add_argument('--recent-first', action='store_true', help='按日期从新到旧抓取')
    args = ap.parse_args()

    papers = [p.strip() for p in args.papers.split(',') if p.strip()]
    unknown = [p for p in papers if p not in HIST_START]
    if unknown:
        ap.error('未知报纸: ' + '、'.join(unknown))

    if args.report:
        report(papers, args.start, args.end)
        return 0

    m.JOBS = max(1, args.jobs)
    todo = tasks_for(papers, args.start, args.end, args.recent_first)
    if not todo:
        log('无待抓任务（全部已入库）')
        report(papers, args.start, args.end)
        return 0

    log('待抓 %s 个「报纸-日期」，并发 %s×%s，区间 %s ~ %s',
        len(todo), args.workers, args.jobs, args.start, args.end)
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futs = [pool.submit(work, p, d) for p, d in todo]
        for i, _ in enumerate(as_completed(futs), 1):
            if i % 100 == 0:
                el = time.time() - t0
                rate = i / el * 60
                log('进度 %s/%s  文章 %s  用时 %.0f 分  速度 %.0f 个/分  预计剩余 %.0f 分',
                    i, len(todo), _done['art'], el / 60, rate, (len(todo) - i) / max(rate, .01))
    log('完成：处理 %s 个任务，文章 %s 条，用时 %.1f 分钟',
        _done['n'], _done['art'], (time.time() - t0) / 60)
    report(papers, args.start, args.end)
    return 0


if __name__ == '__main__':
    sys.exit(main())
