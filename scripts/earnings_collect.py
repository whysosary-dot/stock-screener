#!/usr/bin/env python3
"""
📊 KR 스크리너 '실적' 탭 수집기 — AWAKE(실시간 주식 공시) 텔레그램 채널의 실적 공시 메시지를 파싱해 누적.

- 대상 메시지: 「영업(잠정)실적(공정공시)」 = P(잠정), 「분기보고서·반기보고서·사업보고서」 = R(정기)
- 메시지 구조(AWAKE 형식): 기업명(시가총액) A코드 / 보고서명 / 매출액·영업익·순이익(예상치) / 최근 실적 추이 5분기 / 공시링크(rcpNo)
- 분기별 값 우선순위: R(정기보고서) > P(잠정) > H(다른 메시지의 '최근 실적 추이'). 같은 순위면 최신 공시.
  → 정기보고서가 나오면 잠정 수치를 덮어쓴다(오버랩).
- 원문 메시지 텍스트는 저장·업로드하지 않는다. 파싱된 숫자·날짜·공시번호만 earnings/earnings.json 으로 푸시.

사용:
  PYTHONPATH=/tmp/pylibs python3 earnings_collect.py --backfill [--since=2025-01-01] [--budget=150]   # 과거분, 여러 번 나눠 실행(체크포인트)
  PYTHONPATH=/tmp/pylibs python3 earnings_collect.py                                                # 증분(새 메시지만)
  python3 earnings_collect.py --build-only [--no-push]
"""
import os, re, sys, json, time, shutil, asyncio, base64, urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
HERE = Path(__file__).resolve().parent
REPO = HERE.parent
CLAUDE = REPO.parent
CACHE = REPO / ".earnings_cache"; CACHE.mkdir(exist_ok=True)
RECS = CACHE / "records.json"        # rcp+period 키로 파싱 레코드 (로컬 전용)
STATE = CACHE / "state.json"
OUT = REPO / "earnings" / "earnings.json"
SRC_SESSION = CLAUDE / "AWAKE 전자 공시" / "awake_session.session"
TG_API = CLAUDE / "stock-valuation" / ".tg_api"
GH_TOKEN = CLAUDE / "stock-valuation" / ".github_token"
QUERIES = ["잠정", "분기보고서", "반기보고서", "사업보고서"]
args = sys.argv[1:]
def opt(k, d=None):
    for a in args:
        if a.startswith(f"--{k}="): return a.split("=", 1)[1]
    return d

# ───────── 파서 ─────────
def num(s):
    """'1조 2,345억' / '-79억' / '2,262억' / '-' → 억 단위 float"""
    if s is None: return None
    s = s.strip().replace(" ", "")
    if s in ("", "-", "N/A"): return None
    neg = s.startswith("-"); s = s.lstrip("-+")
    m = re.fullmatch(r"(?:([\d,\.]+)조)?(?:([\d,\.]+)억)?", s)
    if not m or (m.group(1) is None and m.group(2) is None):
        m2 = re.fullmatch(r"([\d,\.]+)", s)
        if not m2: return None
        v = float(m2.group(1).replace(",", ""))
    else:
        v = float((m.group(1) or "0").replace(",", "")) * 10000 + float((m.group(2) or "0").replace(",", ""))
    return -v if neg else v

_N2C = None
def name2code():
    global _N2C
    if _N2C is None:
        _N2C = {}
        try:
            for s in json.loads((REPO / "data.json").read_text())["stocks"]:
                _N2C[re.sub(r"\s+", "", s["name"])] = s["ticker"]
        except Exception: pass
    return _N2C

PER_RE = re.compile(r"^(\d{4})\.([1-4])Q\s+(.+)$")
def parse(text, date):
    if "기업명" not in text or "보고서명" not in text: return None
    mn = re.search(r"기업명\s*:\s*(.+?)\(시가총액\s*:\s*([^)]*)\)[ \t]*(?:A([0-9A-Z]{6}))?", text)
    mr = re.search(r"보고서명\s*:\s*(.+)", text)
    if not mn or not mr: return None
    code = mn.group(3)
    if not code:   # 2025년 이전 형식: 코드가 링크에만 있음
        mc = re.search(r"code=([0-9A-Z]{6})", text) or re.search(r"disclosure/([0-9A-Z]{6})", text)
        if mc: code = mc.group(1)
        else:   # 링크도 없으면 종목명 → 코드 (스크리너 전 종목 사전)
            code = name2code().get(re.sub(r"\s+", "", mn.group(1)))
            if not code: return None
    report = re.sub(r"\s+", " ", mr.group(1)).strip()
    if re.search(r"영업\(잠정\)실적", report): typ = "P"
    elif re.match(r"(\[[^\]]+\])?\s*(분기보고서|반기보고서|사업보고서)", report): typ = "R"
    else: return None
    rec = {"code": code, "name": mn.group(1).strip(), "mcap_msg": num(mn.group(2).replace("시가총액", "")),
           "type": typ, "report": report[:60], "date": date,
           "fs": "별도" if (typ == "P" and not report.startswith("연결") and "연결" not in report) else "연결"}
    if "[기재정정]" in report or "정정" in report[:8]: rec["corr"] = True
    for k, lab in (("rev", "매출액"), ("op", "영업익"), ("ni", "순이익")):
        m = re.search(lab + r"\s*:\s*([^\(\n]+)\(예상치\s*:\s*([^)]*)\)", text)
        if m:
            # 예상치 표기가 '271억/ -12%'(괴리율 병기)로 바뀌어(2025-11~) 숫자 파싱이 실패하던 문제 → 괴리율 꼬리를 떼고 읽는다. 0 은 '예상치 없음'으로 본다
            rec[k] = num(m.group(1)); c = num(re.sub(r"\s*[/,]\s*[+\-]?[\d.,]+\s*%\s*$", "", m.group(2).strip()))
            if c is not None and c != 0: rec["c_" + k] = c
    trend = []
    for line in text.splitlines():
        m = PER_RE.match(line.strip())
        if not m: continue
        parts = [p.strip() for p in m.group(3).split("/")]
        if len(parts) < 3: continue
        trend.append([f"{m.group(1)}.{m.group(2)}Q", num(parts[0]), num(parts[1]), num(parts[2])])
    rec["trend"] = trend
    mp = re.search(r"rcpNo=(\d{14})", text); rec["rcp"] = mp.group(1) if mp else None
    # 보고 대상 분기 = 추이 첫 줄(매출이 메시지 값과 같으면 확정), 없으면 보고서명/날짜로 추정
    per = None
    if trend and (rec.get("rev") is None or trend[0][1] == rec.get("rev")): per = trend[0][0]
    if per is None:
        m = re.search(r"\((\d{4})\.(\d{2})\)", report)
        if m: per = f"{m.group(1)}.{ {'03':1,'06':2,'09':3,'12':4}.get(m.group(2), 0)}Q"
    if per is None:
        d = datetime.fromisoformat(date); y = d.year; q = (d.month - 1) // 3   # 4~6월 발표 → 1Q
        per = f"{y-1}.4Q" if q == 0 else f"{y}.{q}Q"
    rec["period"] = per
    return rec

# ───────── 텔레그램 수집 ─────────
def tg_api():
    a, b = [x.strip() for x in TG_API.read_text().splitlines()[:2]]; return int(a), b

async def fetch(backfill, since, budget):
    from telethon import TelegramClient
    work = Path(f"/tmp/tg_earn_{os.getuid()}"); work.mkdir(exist_ok=True)
    shutil.copy(SRC_SESSION, work / "sess.session")
    st = json.loads(STATE.read_text()) if STATE.exists() else {}
    recs = json.loads(RECS.read_text()) if RECS.exists() else {}
    a, b = tg_api()
    c = TelegramClient(str(work / "sess"), a, b); await c.connect()
    if not await c.is_user_authorized(): raise SystemExit("텔레그램 세션 미인증")
    ch = None
    async for d in c.iter_dialogs():
        if d.name and "AWAKE" in d.name and "실시간" in d.name: ch = d; break
    if ch is None: raise SystemExit("AWAKE - 실시간 주식 공시 채널을 찾지 못함")
    t0 = time.time(); added = 0
    since_dt = datetime.fromisoformat(since).replace(tzinfo=KST)
    now = datetime.now(KST)
    # 메시지 id 순서가 날짜 순서와 다를 수 있어(재게시 등) 날짜(offset_date) 기준으로 훑는다.
    for q in QUERIES:
        s = st.setdefault(q, {})
        if backfill:
            if s.get("bf_done"): continue
            cur = datetime.fromisoformat(s["bf_cursor"]) if s.get("bf_cursor") else now
            stop = since_dt
        else:
            cur = now
            stop = datetime.fromisoformat(s.get("last_run", (now - timedelta(days=3)).isoformat())) - timedelta(days=2)
        hit_stop = False
        while True:
            got = 0; oldest = None
            async for m in c.iter_messages(ch, search=q, offset_date=cur, limit=200):
                got += 1; md = m.date.astimezone(KST)
                if oldest is None or md < oldest: oldest = md
                if md < stop: hit_stop = True; continue
                r = parse(m.message or "", md.isoformat(timespec="minutes"))
                if r:
                    key = f"{r['rcp'] or m.id}|{r['period']}"
                    if key not in recs: added += 1
                    recs[key] = r
            if got == 0 or oldest is None or hit_stop:
                if backfill: s["bf_done"] = True
                break
            cur = oldest
            if backfill: s["bf_cursor"] = cur.isoformat()
            if time.time() - t0 > budget: break
        if not backfill and (hit_stop or True): s["last_run"] = now.isoformat()
        if time.time() - t0 > budget: break
    await c.disconnect()
    RECS.write_text(json.dumps(recs, ensure_ascii=False))
    STATE.write_text(json.dumps(st, ensure_ascii=False))
    done = all(st.get(q, {}).get("bf_done") for q in QUERIES)
    print(f"수집 +{added}건 (누적 {len(recs)}) · {round(time.time()-t0)}초 · 백필완료={done}")
    return done

# ───────── 누적·병합 ─────────
PRI = {"R": 3, "P": 2, "H": 1}
def season_of(date):
    d = datetime.fromisoformat(date); q = (d.month - 1) // 3
    return f"{d.year-1}.4Q" if q == 0 else f"{d.year}.{q}Q"

def build():
    recs = json.loads(RECS.read_text()) if RECS.exists() else {}
    comp = {}
    events = []
    def put(code, name, per, v, src, date, rcp=None, fs=None):
        c = comp.setdefault(code, {"n": name, "q": {}})
        if name and (not c.get("_d") or date >= c["_d"]): c["n"] = name; c["_d"] = date
        cur = c["q"].get(per)
        if cur and (PRI[cur["s"]] > PRI[src] or (PRI[cur["s"]] == PRI[src] and cur["d"] > date)): return
        e = {"r": v[0], "o": v[1], "n": v[2], "s": src, "d": date[:10]}
        if rcp: e["rcp"] = rcp
        if fs == "별도": e["fs"] = "별도"
        c["q"][per] = e
    # 별도 기준 잠정실적(지주사 등)은 연결 정기보고서와 규모가 달라 섞이면 YoY·TTM이 왜곡된다.
    # 회사의 정기보고서 매출 중앙값 대비 0.5배 미만·2배 초과면 그 잠정 메시지(값·추이)를 쓰지 않는다.
    import statistics
    rmed = {}
    for r in recs.values():
        if r["type"] == "R" and r.get("rev"): rmed.setdefault(r["code"], []).append(abs(r["rev"]))
    rmed = {k: statistics.median(v) for k, v in rmed.items()}
    skipped = 0
    for r in sorted(recs.values(), key=lambda x: x["date"]):
        if r["type"] == "P" and r.get("fs") == "별도" and r.get("rev") and r["code"] in rmed:
            ratio = abs(r["rev"]) / rmed[r["code"]] if rmed[r["code"]] else 1
            if ratio < 0.5 or ratio > 2:
                skipped += 1; continue
        for t in r.get("trend", [])[1:] if r.get("trend") else []:
            put(r["code"], r["name"], t[0], t[1:], "H", r["date"])
        put(r["code"], r["name"], r["period"], [r.get("rev"), r.get("op"), r.get("ni")], r["type"], r["date"], r.get("rcp"), r.get("fs"))
        ev = {"c": r["code"], "d": r["date"][:16], "t": r["type"], "p": r["period"], "rcp": r.get("rcp"), "rp": r["report"][:30]}
        for k in ("c_rev", "c_op", "c_ni"):
            if k in r: ev[k] = r[k]
        if r.get("corr"): ev["corr"] = 1
        events.append(ev)
    for c in comp.values(): c.pop("_d", None)
    events.sort(key=lambda e: e["d"], reverse=True)
    seasons = sorted({season_of(e["d"].replace(" ", "T")) for e in events}, reverse=True)
    out = {"updated": datetime.now(KST).isoformat(timespec="minutes"), "unit": "억원",
           "note": "AWAKE 텔레그램(실시간 주식 공시) 메시지 파싱. 우선순위 정기보고서(R) > 잠정(P) > 추이(H). 원 단위 반올림 억원.",
           "seasons": seasons, "companies": comp, "events": events}
    OUT.parent.mkdir(exist_ok=True)
    changed = True
    if OUT.exists():
        try:
            old = json.loads(OUT.read_text()); old.pop("updated", None)
            cmp = dict(out); cmp.pop("updated", None)
            changed = (old != cmp)
        except Exception: pass
    OUT.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")))
    return changed
    print(f"별도 잠정 제외 {skipped}건")
    print(f"빌드: 기업 {len(comp)} · 이벤트 {len(events)} · 시즌 {seasons[:6]} · {OUT.stat().st_size//1024}KB")

def push():
    tok = GH_TOKEN.read_text().strip()
    H = {"Authorization": "token " + tok, "Accept": "application/vnd.github+json", "User-Agent": "sv", "Content-Type": "application/json"}
    u = "https://api.github.com/repos/whysosary-dot/stock-screener/contents/earnings/earnings.json"
    sha = None
    try: sha = json.loads(urllib.request.urlopen(urllib.request.Request(u, headers=H)).read())["sha"]
    except urllib.error.HTTPError as e:
        if e.code != 404: raise
    body = {"message": f"earnings: 실적 누적 갱신 {datetime.now(KST):%Y-%m-%d %H:%M}", "content": base64.b64encode(OUT.read_bytes()).decode()}
    if sha: body["sha"] = sha
    r = json.loads(urllib.request.urlopen(urllib.request.Request(u, data=json.dumps(body).encode(), headers=H, method="PUT")).read())
    print("푸시", r["commit"]["sha"][:8])

if __name__ == "__main__":
    if "--build-only" not in args:
        asyncio.run(fetch("--backfill" in args, opt("since", "2025-01-01"), int(opt("budget", "150"))))
    changed = build()
    if "--no-push" in args: pass
    elif changed or "--force-push" in args: push()
    else: print("변경 없음 — 푸시 생략")
