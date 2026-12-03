"""
kis_trading_reserve.py
================================================================================
계좌별 주식예약주문(예약매도) 정합성 배치 — 1일 2회 실행.

  07:20 실행 (mode="0720")
    계좌의 미취소 예약주문을 전량 조회해, 지정가 예약주문 중 주문가격이 당일
    상한가~하한가 범위(하한가 이상 ~ 상한가 이하)를 벗어난 건을 취소한다.
    시장가 예약(주문가 0)은 가격범위 체크 대상이 아니므로 스킵.

  15:55 실행 (mode="1555")
    먼저 계좌의 미처리 매도 예약주문을 조회해 stockBalance_stock_balance 의
    reserve_price/reserve_qty/reserve_date 를 실제 예약 내용으로 현행화한다.
    (예약이 없는 종목의 DB 값은 아래 신규 등록 대상이므로 지우지 않는다.)
    이후
    stockBalance_stock_balance 에 reserve_price/reserve_qty/reserve_date 가
    설정된 종목 중, 실제 계좌에 매도 예약주문(미취소)이 존재하지 않는 종목에
    대해서만 해당 값 그대로 예약매도 주문을 신규 등록한다(이미 있으면 중복 등록 안 함).
    기존 15:50에서 15:55로 5분 늦춘 이유: reservebot.py 로 사람이 텔레그램에서
    직접 예약매도를 걸 때도 예약주문 유효 시작 시각(15:40) 직후에 몰리는 경향이
    있어, 이 배치가 너무 붙어 돌면 사람이 막 등록한 건과 겹쳐 "중복된 자료가
    존재합니다" 충돌 가능성이 있다(완전한 해결책은 아니라 코드 쪽 재조회/진단
    로그도 함께 유지한다 — 실제 원인은 아직 미확정).

실행
  python kis_trading_reserve.py
  동작 모드는 인자가 아닌 실행 시각(HHMM) 기준으로 자동 결정된다: 06~10시대→0720(가격이탈 취소),
  그 외 시각→1555(누락 등록). Task Scheduler 에 07:20, 15:55 두 트리거로 등록해 실행한다.

주의
  - reservebot.py 의 order_reserve()/order_reserve_cancel_revice()/order_reserve_complete()
    (tr_id: CTSC0008U 등록 / CTSC0013U 정정·CTSC0009U 취소 / CTSC0004R 조회) 를 복제해 사용한다.
    import 시 배치가 자동 실행되는 파일들(reservebot.py, kis_holding_item_total.py)은
    직접 import 하지 않고 필요한 KIS 함수만 이 파일에 복제한다.
  - 예약주문은 15:40 ~ 다음 영업일 07:30 에만 유효(KIS 서버 제약, 23:40~00:10 제외).
  - python-telegram-bot(v20+)이 비동기 전용 API 라 동기 배치 흐름과 맞지 않아
    텔레그램은 requests 로 Bot API 를 직접 호출한다(kis_wave_rebalance.py 와 동일 방식).
================================================================================
"""

import time
import json
import threading
from datetime import datetime
from dateutil.relativedelta import relativedelta
import pandas as pd

import requests
import psycopg2 as db
import kis_api_resp as resp   # Batch 공용 응답 파서

# ────────────────────────────────────────────────────────────────────────────
# 설정
# ────────────────────────────────────────────────────────────────────────────
URL_BASE    = "https://openapi.koreainvestment.com:9443"
conn_string = "dbname='fund_risk_mng' host='192.168.50.81' port='5432' user='postgres' password='asdf1234'"
today = datetime.now().strftime("%Y%m%d")

requests.packages.urllib3.disable_warnings()     # verify=False 경고 억제

# ────────────────────────────────────────────────────────────────────────────
# KIS 함수 (reservebot.py 에서 복제 — import 시 부작용 방지)
# ────────────────────────────────────────────────────────────────────────────
def auth(app_key, app_secret):
    headers = {"content-type": "application/json"}
    body = {"grant_type": "client_credentials", "appkey": app_key, "appsecret": app_secret}
    res = requests.post(f"{URL_BASE}/oauth2/tokenP", headers=headers,
                        data=json.dumps(body), verify=False, timeout=10)
    return res.json()["access_token"]


def account(nickname, conn):
    """토큰 유효성 확인 후 갱신, 계좌 인증정보 반환."""
    today = datetime.now().strftime("%Y%m%d")
    cur = conn.cursor()
    cur.execute("""
        SELECT acct_no, access_token, app_key, app_secret, token_publ_date,
               substr(token_publ_date, 0, 9) AS token_day, bot_token2, chat_id
        FROM "stockAccount_stock_account" WHERE nick_name = %s
    """, (nickname,))
    row = cur.fetchone()
    cur.close()
    if not row:
        raise RuntimeError(f"계좌 없음: {nickname}")
    acct_no, access_token, app_key, app_secret, token_publ_date, token_day, bot_token2, chat_id = row
    valid = datetime.strptime(token_publ_date, "%Y%m%d%H%M%S")
    if (datetime.now() - valid).days >= 1 or token_day != today:
        access_token = auth(app_key, app_secret)
        token_publ_date = datetime.now().strftime("%Y%m%d%H%M%S")
        cur2 = conn.cursor()
        cur2.execute("""UPDATE "stockAccount_stock_account"
                        SET access_token=%s, token_publ_date=%s, last_chg_date=%s
                        WHERE acct_no=%s""",
                     (access_token, token_publ_date, datetime.now(), acct_no))
        conn.commit()
        cur2.close()
    return {"acct_no": acct_no, "access_token": access_token,
            "app_key": app_key, "app_secret": app_secret,
            "bot_token2": bot_token2, "chat_id": chat_id}


def _headers(access_token, app_key, app_secret, tr_id):
    return {"Content-Type": "application/json",
            "authorization": f"Bearer {access_token}",
            "appKey": app_key, "appSecret": app_secret,
            "tr_id": tr_id, "custtype": "P"}


def inquire_price(access_token, app_key, app_secret, code):
    """FHKST01010100 현재가 시세 """
    t = datetime.now().strftime("%H%M")
    params = {"FID_COND_MRKT_DIV_CODE": "J",
              "FID_INPUT_ISCD": code}
    res = requests.get(f"{URL_BASE}/uapi/domestic-stock/v1/quotations/inquire-price",
                       headers=_headers(access_token, app_key, app_secret, "FHKST01010100"),
                       params=params, verify=False, timeout=10)
    ar = resp.APIResp(res)
    if not ar.isOK():
        raise RuntimeError(f"{ar.getErrorCode()} {ar.getErrorMessage()}")
    return ar.getBody().output


# 주식예약주문 : 15시 40분 ~ 다음 영업일 07시 30분까지 가능(23시 40분 ~ 0시 10분 서버초기화 제외)
def order_reserve(access_token, app_key, app_secret, acct_no, code, ord_qty, ord_price,
                   trade_cd, ord_dvsn_cd, reserve_end_dt):
    """주식예약주문 등록. tr_id CTSC0008U(국내예약매수입력/주문예약매도입력)."""
    params = {
        "CANO": acct_no,
        "ACNT_PRDT_CD": "01",
        "PDNO": code,
        "ORD_QTY": ord_qty,                  # 주문주식수
        "ORD_UNPR": ord_price,               # 주문단가 : 시장가인 경우 0
        "SLL_BUY_DVSN_CD": trade_cd,         # 매도매수구분코드 : 01 매도, 02 매수
        "ORD_DVSN_CD": ord_dvsn_cd,          # 주문구분코드 : 00 지정가, 01 시장가
        "ORD_OBJT_CBLC_DVSN_CD": "10",       # 주문대상잔고구분코드 : 10 현금
        "RSVN_ORD_END_DT": reserve_end_dt,   # 예약주문종료일자(YYYYMMDD)
    }
    res = requests.post(f"{URL_BASE}/uapi/domestic-stock/v1/trading/order-resv",
                        headers=_headers(access_token, app_key, app_secret, "CTSC0008U"),
                        data=json.dumps(params), verify=False, timeout=10)
    ar = resp.APIResp(res)
    if not ar.isOK():
        raise RuntimeError(f"{ar.getErrorCode()} {ar.getErrorMessage()}")
    return ar.getBody().output


# 주식예약주문정정취소 : 15시 40분 ~ 다음 영업일 07시 30분까지 가능
def order_reserve_cancel_revice(access_token, app_key, app_secret, acct_no, reserve_cd, code,
                                 ord_qty, ord_price, trade_cd, ord_dvsn_cd, reserve_end_dt, rsvn_ord_seq):
    """주식예약주문정정취소. reserve_cd '01'=정정(CTSC0013U), 그 외=취소(CTSC0009U)."""
    tr_id = "CTSC0013U" if reserve_cd == "01" else "CTSC0009U"
    params = {
        "CANO": acct_no,
        "ACNT_PRDT_CD": "01",
        "PDNO": code,
        "ORD_QTY": ord_qty,
        "ORD_UNPR": ord_price,
        "SLL_BUY_DVSN_CD": trade_cd,
        "ORD_DVSN_CD": ord_dvsn_cd,
        "ORD_OBJT_CBLC_DVSN_CD": "10",
        "RSVN_ORD_END_DT": reserve_end_dt,
        "RSVN_ORD_SEQ": rsvn_ord_seq,         # 예약주문순번
    }
    res = requests.post(f"{URL_BASE}/uapi/domestic-stock/v1/trading/order-resv-rvsecncl",
                        headers=_headers(access_token, app_key, app_secret, tr_id),
                        data=json.dumps(params), verify=False, timeout=10)
    ar = resp.APIResp(res)
    if not ar.isOK():
        raise RuntimeError(f"{ar.getErrorCode()} {ar.getErrorMessage()}")
    return ar.getBody().output


# 주식예약주문조회 : 15시 40분 ~ 다음 영업일 07시 30분까지 가능
def order_reserve_complete(access_token, app_key, app_secret, reserve_strt_dt, reserve_end_dt, acct_no, code):
    """계좌 예약주문 목록 조회. tr_id CTSC0004R."""
    params = {
        "RSVN_ORD_ORD_DT": reserve_strt_dt,   # 예약주문시작일자
        "RSVN_ORD_END_DT": reserve_end_dt,    # 예약주문종료일자
        "RSVN_ORD_SEQ": "",
        "TMNL_MDIA_KIND_CD": "00",
        "CANO": acct_no,
        "ACNT_PRDT_CD": "01",
        "PRCS_DVSN_CD": "0",                  # 처리구분코드 : 전체 0
        "CNCL_YN": "Y",
        "PDNO": code if code != "" else "",
        "SLL_BUY_DVSN_CD": "",
        "CTX_AREA_FK200": "",
        "CTX_AREA_NK200": "",
    }
    res = requests.get(f"{URL_BASE}/uapi/domestic-stock/v1/trading/order-resv-ccnl",
                       headers=_headers(access_token, app_key, app_secret, "CTSC0004R"),
                       params=params, verify=False, timeout=10)
    ar = resp.APIResp(res)
    if not ar.isOK():
        raise RuntimeError(f"{ar.getErrorCode()} {ar.getErrorMessage()}")
    return ar.getBody().output


def get_previous_business_day(day, conn):
    cur = conn.cursor()
    cur.execute("select prev_business_day_char(%s)", (day,))
    result = cur.fetchall()
    cur.close()
    return result[0][0]


def is_business_day(check_date: datetime, conn) -> bool:
    """DB 기준 영업일 여부 확인."""
    cur = conn.cursor()
    cur.execute("SELECT is_business_day(%s)", (check_date,))
    result = cur.fetchone()
    cur.close()
    return bool(result[0])


def send_telegram(token, chat_id, text, parse_mode='HTML'):
    """Bot API 직접 호출로 텔레그램 메시지 발송.
    python-telegram-bot(v20+)이 비동기 전용 API 라 이 배치의 동기 흐름과 맞지 않아 requests 로 우회."""
    if not token or not chat_id:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data={"chat_id": chat_id, "text": text, "parse_mode": parse_mode},
            timeout=10,
        )
    except Exception as te:
        print(f"텔레그램 발송 실패: {te}")


# ────────────────────────────────────────────────────────────────────────────
# 코어 로직
# ────────────────────────────────────────────────────────────────────────────
# 종목코드별 전역 락 — 여러 계좌를 ThreadPoolExecutor 로 병렬 처리하다 보니
# 서로 다른 계좌(다른 acct_no·app_key)가 "같은 종목"에 대한 예약매도 등록을
# 정확히 같은 순간에 KIS 서버로 쏘는 경우가 실측 확인됐다(mamalong/phills2/
# yh480825 성공 — 예약번호 68105→68106→68107로 계좌 무관 연속 발급 — 직후
# phills75만 "7 중복된 자료가 존재합니다"로 거부, 그 시점 조회는 빈 목록).
# 즉 계좌별 예약 존재 여부 문제가 아니라, KIS가 동일 종목코드의 예약등록
# 요청을 동시에 여러 건 접수할 때 뒤에 도착한 요청 중 일부를 오판해 거부하는
# 것으로 보인다. 같은 종목코드에 대한 order_reserve() 호출만큼은 프로세스
# 내에서 직렬화(한 번에 하나씩만 KIS로 나가게)해 이 동시성 충돌을 없앤다.
_code_locks_guard = threading.Lock()
_code_locks: dict = {}


def _get_code_lock(code):
    with _code_locks_guard:
        lock = _code_locks.get(code)
        if lock is None:
            lock = threading.Lock()
            _code_locks[code] = lock
        return lock


def _reserve_scan_range(conn):
    """예약주문 조회 시작/종료일 — 오늘 ~ 1개월 후(직전 영업일로 보정)."""
    reserve_strt_dt = datetime.now().strftime("%Y%m%d")
    reserve_end_dt = (datetime.now() + relativedelta(months=1)).strftime("%Y%m%d")
    reserve_end_dt = get_previous_business_day(reserve_end_dt, conn)
    return reserve_strt_dt, reserve_end_dt


def _to_yyyymmdd(v):
    """DB reserve_date 값(date 타입/문자열 모두 대응) → 'YYYYMMDD' 문자열."""
    return v.strftime("%Y%m%d") if hasattr(v, "strftime") else str(v)


def cancel_out_of_range_reserves(nick, ac, conn):
    """07:20 — 당일 상한가~하한가 범위를 벗어난 지정가 예약주문 취소."""
    acct_no      = ac['acct_no']
    access_token = ac['access_token']
    app_key      = ac['app_key']
    app_secret   = ac['app_secret']
    token, chat_id = ac['bot_token2'], ac['chat_id']

    reserve_strt_dt, reserve_end_dt = _reserve_scan_range(conn)
    output = order_reserve_complete(access_token, app_key, app_secret,
                                     reserve_strt_dt, reserve_end_dt, str(acct_no), "")
    if not output:
        print(f"[{nick}] 예약주문 없음")
        return

    df = pd.DataFrame(output)
    active = df[df['cncl_ord_dt'] == ""]   # 미취소 예약만 대상
    if active.empty:
        print(f"[{nick}] 취소 대상(미취소) 예약주문 없음")
        return

    price_cache = {}
    cancel_cnt = 0
    for _, row in active.iterrows():
        code      = row['pdno']
        name      = row.get('kor_item_shtn_name', code)
        ord_price = int(row['ord_rsvn_unpr'])
        if ord_price <= 0:
            continue   # 시장가 예약은 가격범위 체크 대상 아님

        ord_qty     = int(row['ord_rsvn_qty'])
        trade_cd    = row['sll_buy_dvsn_cd']       # 01 매도, 02 매수
        rsvn_seq    = str(int(row['rsvn_ord_seq']))
        rsvn_end_dt = row['rsvn_end_dt']

        if code not in price_cache:
            try:
                time.sleep(0.25)
                price_cache[code] = inquire_price(access_token, app_key, app_secret, code)
            except Exception as e:
                print(f"  ❌ [{nick}] {name}[{code}] 현재가 조회 실패: {e}")
                price_cache[code] = None
        price_out = price_cache[code]
        if not price_out:
            continue
        upper = int(price_out.get('stck_mxpr') or 0)
        lower = int(price_out.get('stck_llam') or 0)
        if upper <= 0 or lower <= 0:
            continue
        if lower <= ord_price <= upper:
            continue   # 당일 가격범위 이내 → 취소 불필요

        try:
            cncl_result = order_reserve_cancel_revice(
                access_token, app_key, app_secret, str(acct_no), "02",
                code, str(ord_qty), str(ord_price), trade_cd,
                "01" if ord_price == 0 else "00", rsvn_end_dt, rsvn_seq
            )
        except Exception as e:
            print(f"  ❌ [{nick}] {name}[{code}] 예약취소 오류: {e}")
            send_telegram(token, chat_id, f"❌ [{nick}] {name}[<code>{code}</code>] 예약취소 오류\n{e}")
            continue

        if cncl_result and cncl_result.get('NRML_PRCS_YN', '') == 'Y':
            cancel_cnt += 1
            dvsn_label = "매도" if trade_cd == '01' else "매수"
            print(f"  ✅ [{nick}] {name}[{code}] {dvsn_label}예약 가격이탈 취소 "
                  f"(예약가:{ord_price:,} 범위:{lower:,}~{upper:,}) 예약번호:{rsvn_seq}")
            telegram_text = (
                f"⚠️ [{nick}] {name}[<code>{code}</code>] {dvsn_label}예약 가격이탈 취소\n"
                f"예약가:{ord_price:,}원 (당일 범위 {lower:,}~{upper:,}원) 수량:{ord_qty:,}주\n"
                f"예약번호:{rsvn_seq}"
            )
            send_telegram(token, chat_id, telegram_text)
        else:
            print(f"  ❌ [{nick}] {name}[{code}] 예약취소 실패: {cncl_result}")
        time.sleep(0.3)

    print(f"[{nick}] 가격이탈 예약취소 완료: {cancel_cnt}건")
    if cancel_cnt:
        send_telegram(token, chat_id, f"📊 [{nick}] 가격이탈 예약취소 {cancel_cnt}건 처리")


def sync_reserve_info(nick, acct_no, output, conn):
    """계좌의 미처리 매도 예약주문 내용으로 reserve_price/qty/date 현행화. 변경 종목 수 반환.

    - 조회 결과에는 당일 이미 주문으로 나간 건(prcs_rslt='처리', odno 있음)도 섞여 있어
      취소·처리 건을 제외한 '미처리' 건만 기준으로 삼는다(이전 예약가로 덮어쓰기 방지).
    - 같은 종목에 미처리 예약이 여러 건이면 컬럼에 1건만 담을 수 있으므로
      가장 나중에 접수된 건을 저장한다(reservebot.py 등록 시 동작과 동일).
    - 예약주문이 없는 종목의 DB 값은 신규 등록 대상이므로 건드리지 않는다.
    """
    latest = {}
    for r in output or []:
        if r['sll_buy_dvsn_cd'] != '01' or r['cncl_ord_dt'] != "" or r['odno'] != "":
            continue
        key = (r['rsvn_ord_rcit_dt'], int(r['rsvn_ord_seq']))
        prev = latest.get(r['pdno'])
        if prev:
            print(f"  ⚠️ [{nick}] {r['pdno']} 미처리 매도예약 복수 존재 → 최근 접수 건으로 현행화")
        if not prev or key > prev[0]:
            latest[r['pdno']] = (key, r)

    changed = 0
    cur = conn.cursor()
    try:
        for code, (_, r) in latest.items():
            vals = (int(r['ord_rsvn_unpr']), int(r['ord_rsvn_qty']), r['rsvn_end_dt'])
            cur.execute("""
                UPDATE "stockBalance_stock_balance"
                SET reserve_price = %s, reserve_qty = %s, reserve_date = %s
                WHERE acct_no = %s AND code = %s AND proc_yn = 'Y' AND COALESCE(eval_sum, 0) > 0
                  AND (reserve_price, reserve_qty, reserve_date) IS DISTINCT FROM (%s, %s, %s)
            """, vals + (str(acct_no), code) + vals)
            if cur.rowcount > 0:
                changed += 1
                print(f"  🔄 [{nick}] {r.get('kor_item_shtn_name', code)}[{code}] 예약정보 현행화 "
                      f"{vals[1]:,}주 @ {vals[0]:,}원 종료일:{vals[2]}")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
    return changed


def register_missing_reserves(nick, ac, conn):
    """15:55 — 예약정보 현행화 후, reserve_price/qty/date 는 있는데 실제 매도 예약주문이 없는 종목 신규 등록."""
    acct_no      = ac['acct_no']
    access_token = ac['access_token']
    app_key      = ac['app_key']
    app_secret   = ac['app_secret']
    token, chat_id = ac['bot_token2'], ac['chat_id']

    reserve_strt_dt, reserve_end_dt = _reserve_scan_range(conn)
    try:
        output = order_reserve_complete(access_token, app_key, app_secret,
                                         reserve_strt_dt, reserve_end_dt, str(acct_no), "")
    except Exception as e:
        print(f"[{nick}] 예약주문 조회 오류: {e}")
        send_telegram(token, chat_id, f"⚠️ [{nick}] 예약주문 조회 오류\n{e}")
        return

    # 신규 등록 대상 조회 전에 실제 예약 내용으로 DB 먼저 현행화
    try:
        sync_cnt = sync_reserve_info(nick, acct_no, output, conn)
        print(f"[{nick}] 예약정보 현행화: {sync_cnt}건")
        if sync_cnt:
            send_telegram(token, chat_id, f"🔄 [{nick}] 예약정보 현행화 {sync_cnt}건")
    except Exception as e:
        print(f"[{nick}] 예약정보 현행화 오류: {e}")
        send_telegram(token, chat_id, f"⚠️ [{nick}] 예약정보 현행화 오류\n{e}")

    cur = conn.cursor()
    cur.execute("""
        SELECT code, name, reserve_price, reserve_qty, reserve_date
        FROM "stockBalance_stock_balance"
        WHERE acct_no = %s AND proc_yn = 'Y' AND COALESCE(eval_sum, 0) > 0
          AND reserve_price IS NOT NULL
          AND reserve_qty IS NOT NULL
          AND reserve_date IS NOT NULL
    """, (str(acct_no),))
    rows = cur.fetchall()
    cur.close()
    if not rows:
        print(f"[{nick}] 예약등록 대상(reserve_price/qty/date) 없음")
        return

    df = pd.DataFrame(output) if output else pd.DataFrame(columns=['pdno', 'sll_buy_dvsn_cd', 'cncl_ord_dt'])

    reg_cnt, fail_cnt = 0, 0
    for code, name, reserve_price, reserve_qty, reserve_date in rows:
        matched = df[(df['pdno'] == code) & (df['sll_buy_dvsn_cd'] == '01') & (df['cncl_ord_dt'] == "")]
        if not matched.empty:
            # 이미 등록된(미취소) 매도 예약주문 존재 → 중복 등록 방지. 로그를 안 남기면
            # "성공 0건/실패 0건"만 보고 아무 일도 안 한 것처럼 오해하기 쉬워 사유를 남긴다.
            seq = str(matched.iloc[0].get('rsvn_ord_seq', ''))
            print(f"  ⏭ [{nick}] {name}[{code}] 이미 등록된 매도예약 존재(예약번호:{seq}) → 스킵")
            continue

        ord_price  = int(reserve_price)
        ord_qty    = int(reserve_qty)
        ord_end_dt = _to_yyyymmdd(reserve_date)
        if ord_qty <= 0:
            continue
        ord_dvsn_cd = "01" if ord_price == 0 else "00"

        # 같은 종목코드에 대한 재조회~등록 전체를 프로세스 내 종목별 락으로
        # 직렬화한다 — 서로 다른 계좌(다른 acct_no·app_key) 스레드가 같은
        # 종목을 동시에 등록 시도하면 KIS가 뒤에 도착한 요청 일부를 "중복"으로
        # 오판 거부하는 것이 실측 확인됐다(모듈 상단 _code_locks 설명 참고).
        with _get_code_lock(code):
            # 락 안에서 다시 한 번 재조회 — 이 락을 기다리는 동안 바로 앞
            # 스레드가 같은 종목에 대해 이미 등록을 마쳤을 수 있다.
            try:
                recheck_output = order_reserve_complete(
                    access_token, app_key, app_secret,
                    reserve_strt_dt, reserve_end_dt, str(acct_no), code
                )
            except Exception as e:
                print(f"  ⚠️ [{nick}] {name}[{code}] 등록 직전 재조회 오류(그대로 진행): {e}")
                recheck_output = None
            if recheck_output:
                recheck_df = pd.DataFrame(recheck_output)
                recheck_matched = recheck_df[
                    (recheck_df['pdno'] == code) &
                    (recheck_df['sll_buy_dvsn_cd'] == '01') &
                    (recheck_df['cncl_ord_dt'] == "")
                ]
                if not recheck_matched.empty:
                    print(f"  ⏭ [{nick}] {name}[{code}] 등록 직전 재조회에서 이미 예약 존재 확인 → 스킵")
                    continue

            try:
                rsv_result = order_reserve(
                    access_token, app_key, app_secret, str(acct_no), code,
                    str(ord_qty), str(ord_price), "01", ord_dvsn_cd, ord_end_dt
                )
            except Exception as e:
                fail_cnt += 1
                # "7 중복된 자료가 존재합니다" 오류는 실측(mamalong·phills2 하이브[352820])
                # 결과 실제로는 예약이 등록되지 않은 채로도 발생함이 확인됐다 — 그래서
                # "이미 등록됨"으로 간주해 조용히 넘기면 안 된다(진짜 등록 실패를 숨겨
                # 매도 보호가 안 걸린 채로 방치될 수 있다). 실패 처리는 그대로 유지하되
                # 그 시점의 실제 예약 현황을 함께 남겨 재발 시 근거로 진단할 수 있게 한다.
                diag = ""
                try:
                    diag_output = order_reserve_complete(
                        access_token, app_key, app_secret,
                        reserve_strt_dt, reserve_end_dt, str(acct_no), code
                    )
                    diag = f" | 오류 시점 예약현황({code}): {diag_output}"
                except Exception as diag_e:
                    diag = f" | 오류 시점 예약현황 조회도 실패: {diag_e}"
                print(f"  ❌ [{nick}] {name}[{code}] 예약매도등록 오류: {e}{diag}")
                send_telegram(token, chat_id, f"❌ [{nick}] {name}[<code>{code}</code>] 예약매도등록 오류\n{e}{diag}")
                time.sleep(0.3)
                continue

            if rsv_result and rsv_result.get('RSVN_ORD_SEQ', ''):
                reg_cnt += 1
                print(f"  ✅ [{nick}] {name}[{code}] 예약매도등록 {ord_qty:,}주 @ "
                      f"{ord_price:,}원 종료일:{ord_end_dt} 예약번호:{rsv_result['RSVN_ORD_SEQ']}")
                telegram_text = (
                    f"✅ [{nick}] {name}[<code>{code}</code>] 예약매도등록\n"
                    f"{ord_qty:,}주 * {ord_price:,}원, 종료일:{ord_end_dt}\n"
                    f"예약번호:{rsv_result['RSVN_ORD_SEQ']}"
                )
                send_telegram(token, chat_id, telegram_text)
            else:
                fail_cnt += 1
                print(f"  ❌ [{nick}] {name}[{code}] 예약매도등록 실패: {rsv_result}")
                send_telegram(token, chat_id, f"❌ [{nick}] {name}[<code>{code}</code>] 예약매도등록 실패")
            # 락을 쥔 채로 짧게 대기 — KIS 서버가 방금 등록한 예약을 완전히
            # 반영할 시간을 준 뒤에야 같은 종목을 노리는 다음 스레드가 락을
            # 넘겨받아 조회/등록을 시작하게 한다.
            time.sleep(0.5)

    print(f"[{nick}] 예약매도 신규등록: 성공 {reg_cnt}건 / 실패 {fail_cnt}건")
    if reg_cnt or fail_cnt:
        send_telegram(token, chat_id, f"📊 [{nick}] 예약매도 신규등록 성공 {reg_cnt}건 / 실패 {fail_cnt}건")


def process_account(nick, mode):
    """계좌별 독립 DB 연결로 순차 처리."""
    conn = db.connect(conn_string)
    token = chat_id = None   # account() 실패 시에도 except 블록에서 안전하게 참조되도록 선-초기화
    try:
        ac = account(nick, conn)
        token, chat_id = ac['bot_token2'], ac['chat_id']

        if mode == "0720":
            cancel_out_of_range_reserves(nick, ac, conn)
        else:
            register_missing_reserves(nick, ac, conn)
    except Exception as e:
        print(f"[{nick}] 계좌 처리 오류: {e}")
        send_telegram(token, chat_id, f"⚠️ [{nick}] 계좌 처리 오류\n{e}")
    finally:
        conn.close()


if __name__ == "__main__":
    # 실행 시각(HHMM) 기준으로 동작 모드 결정 — 06~10시대→0720(가격이탈 취소), 그 외→1555(누락 등록)
    _now_hhmm = datetime.now().strftime("%H%M")
    mode = "0720" if "0600" <= _now_hhmm < "1100" else "1555"

    # 영업일 확인용 임시 연결 (스레드 진입 전 단일 사용)
    _conn_check = db.connect(conn_string)
    try:
        _is_business = is_business_day(today, _conn_check)
    finally:
        _conn_check.close()

    if _is_business:

        nickname_list = ['phills2', 'phills75', 'yh480825', 'mamalong', 'phills13', 'phills15', 'chichipa', 'honeylong', 'worry106']

        # 계좌 순차 처리 — 여러 계좌가 동일 종목코드에 동시 등록 요청을 보낼 때
        # KIS 서버가 일부를 "중복된 자료가 존재합니다"로 오판 거부하는 현상을
        # 원천 차단하기 위해 병렬 처리 대신 계좌를 한 번에 하나씩 처리한다.
        for nick in nickname_list:
            try:
                process_account(nick, mode)
            except Exception as e:
                print(f"[{nick}] 계좌 최종 오류: {e}")
