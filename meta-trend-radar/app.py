"""1020 메타 유행 트렌드 — backend.

GET /api/load
    오늘(2026-12-22) 기준으로 정리한 1020 메타 유행 트렌드 데이터셋(25개 항목,
    핵심 키워드 3줄)과 마지막 새로고침 상태(live)를 돌려준다. 데이터셋은 DATA_DIR의
    meta_trends.json에 두고, 코드의 SEED보다 오래됐거나 버전이 낮으면 SEED로 다시
    채운다. 이때 마지막 새로고침(refreshed_at · live)은 그대로 둔다.

GET/POST /api/refresh
    공개 소스 5곳(캐릿 · 용데브 · 하입나우 · 카카오스타일 주간 검색어 리포트 ·
    케이밈)을 지금 다시 읽어 '실시간 소스 새 소식'(signals)과 급상승 검색어
    (keywords)를 모으고, refreshed_at을 기록한 뒤 갱신된 데이터를 돌려준다.
    처음 보는 신호는 new_keys로 표시한다. 카드(큐레이션 25건)는 MD 관점으로 정리한
    값이고, 이 새로고침은 지금 막 올라온 소식을 감지해 화면에 바로 띄우는 역할을
    한다. 카드 전체를 다시 큐레이션하려면 SEED 또는 DATA_DIR의 스냅샷을 갱신한다.
"""

import copy
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from html import unescape

import requests
from flask import Flask, jsonify, send_from_directory

app = Flask(__name__)
try:
    app.json.ensure_ascii = False
except Exception:
    pass
app.config["JSON_AS_ASCII"] = False

DATA_DIR = os.environ.get("DATA_DIR") or "."
SNAPSHOT_NAME = "meta_trends.json"
SNAPSHOT_VERSION = 4
KST = timezone(timedelta(hours=9))

UA = ("Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 "
      "(KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1")
HEADERS = {"User-Agent": UA, "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8"}

SEED = json.loads(r'''{
  "updated_at": "2026-12-25",
  "period": "2026.10.01 ~ 2026.12.25",
  "version": 4,
  "highlights": [
    {
      "n": 1,
      "id": "beauty-follower-tier",
      "lead": "뷰티 협찬 릴스, 1만~3만부터 1만 뷰 돌파",
      "text": "31,309편 분석: 1만 회 넘긴 비율은 3천 미만 3.7% → 1만~3만 26.6% → 10만+ 69.9%. VT는 72%가 나노 시딩."
    },
    {
      "n": 2,
      "id": "life-receipt-230m",
      "lead": "영수증 230만 건, 유행 주기는 2~3개월",
      "text": "두쫀쿠→버터떡→한정선→머랭롤. 1만 원 이하 디저트가 오픈런 1위를 차지하고 트렌드 수명은 2~3개월로 짧아졌다."
    },
    {
      "n": 3,
      "id": "play-da-cheonaejulgae",
      "lead": "'다 쳐내줄게 얼마든지ㅋ' 2,000만 뷰 밈",
      "text": "이삭토스트 1인칭 알바 영상이 2,000만 뷰·포상 500만 원을 기록하며 연말 업무·육아 공감 밈으로 번졌다."
    }
  ],
  "items": [
    {
      "id": "beauty-follower-tier",
      "cat": "beauty",
      "date": "2026-12-24",
      "title": "뷰티 협찬 릴스 31,309편 분석 — 1만 회 넘긴 비율 3천 미만 3.7%, 1만~3만 26.6%, 10만+ 69.9%",
      "summary": "하입나우가 9월 14일~12월 13일 뷰티 협찬 릴스 31,309편·크리에이터 9,837명의 게시 약 3일째 조회수를 분석했다(12월 24일 공개). 1만 회를 넘긴 비율은 3천 미만 3.7%(중앙값 842회) → 3천~1만 10.2%(1,344회) → 1만~3만 26.6%(3,473회) → 3만~10만 47.2%(9,098회) → 10만 이상 69.9%(16,868회)로, 1만~3만 구간부터 4편 중 1편이 1만 회를 넘긴다. 참여율(팔로워 대비)은 3천 미만 2.6% vs 10만+ 0.35%지만 조회 대비 반응은 2.9% vs 2.3%로 비슷했다. 크리에이터가 가장 많은 브랜드는 VT(928명·72%가 3천 미만), 스킨1004(490명), 네이밍(333명), 메디큐브(254명), 달바(스킨케어 116명), 롬앤(179명) 순이었다.",
      "action": "시딩 예산을 '감' 대신 목표별 구간으로 쪼갤 때다. ①리뷰·사용 후기 대량 확보가 목적이면 3천 미만(VT식 물량전, 크리에이터 4,241명) ②조회수와 인원을 함께 챙기려면 1만~3만(1만 회 10편에 약 38편 필요) ③1만 회 보장이 우선이면 10만+(10편에 약 14편 필요)로 배분하자. 토스쇼핑·11번가 브랜드 제안 시에도 같은 논리로 CPC·라이브와 결합한 시딩 믹스를 제시하면 설득력이 높다.",
      "source": "하입나우(hypenow)",
      "url": "https://www.hypenow.io/contents/2026-09-14_2026-12-13-beauty-follower-tier/analysis-report"
    },
    {
      "id": "life-receipt-230m",
      "cat": "life",
      "date": "2026-12-24",
      "title": "영수증 230만 건으로 본 2026 소비 — 오픈런 1위는 1만 원 미만 디저트, 유행 주기는 2~3개월",
      "summary": "캐릿(12월 24일)이 대학내일20대연구소 이재흔 팀장, 한국신용데이터(KCD) 230만 사업장 결제 데이터와 소셜 분석으로 올해 소비 트렌드를 짚었다. AI로 일상 욕구를 '딸깍' 채우는 시대에도 오픈런은 사라지지 않았고, 1~2월 두쫀쿠 → 3월 버터떡 → 8월 이후 창억떡·찹쌀떡·한정선·고디바 → 머랭롤까지 1만 원 미만 디저트가 연중 상위권을 차지했다. 동시에 상위권 키워드가 2~3개월 간격으로 빠르게 교체되며 트렌드 지속 기간은 짧아지고 파급력은 커졌다. 치이카와 팝업·서울국제도서전·동묘 말랑이/왁뿌볼·남대문시장·야장/회크닉/야차도 주요 흐름으로 꼽혔다.",
      "action": "트렌드 수명이 2~3개월인 만큼 기획전을 길게 끌면 늦다. ①초기 SNS 반응 감지 후 2주 안에 기획전·키워드 선점 ②1만 원 미만 '작은 과시' 상품을 미끼로 묶어 객단가 올리기 ③피크 지나면 바로 다음 릴레이 디저트/굿즈로 갈아타는 짧은 사이클 운영이 핵심이다.",
      "source": "캐릿(Careet)",
      "url": "https://www.careet.net/2067"
    },
    {
      "id": "play-da-cheonaejulgae",
      "cat": "play",
      "date": "2026-12-25",
      "title": "'다 쳐내줄게 얼마든지ㅋ' — 이삭토스트 알바생 2,000만 뷰가 만든 연말 공감 밈",
      "summary": "11월 25일 유튜브에 올라온 '이삭토스트 1인칭 알바생 시점' 영상에서 밀려드는 주문 앞 자막 '다 쳐내줄게 얼마든지ㅋ'가 12월 넷째 주 신상 밈으로 자리 잡았다(케이밈 12월 25일 노출). 영상은 열흘 만에 1,100만 뷰, 21일 무렵 2,000만 뷰를 넘었고 이삭토스트 본사는 알바생에게 포상금 500만 원, 전국 913개 매장 알바생 2,340여 명에게 올리브영 상품권 4,680만 원어치를 지급했다. 지금은 메일함·보고서·설거지 등 일이 몰릴 때 쓰는 유행어로 번졌고, 직장 내 '저렇게 일해라' 훈계 사연까지 화제가 됐다.",
      "action": "일이 몰리는 연말·신년·이사 시즌 카피로 바로 먹힌다. 예: '연말 마감·택배 폭주, 다 쳐내줄게 얼마든지ㅋ'처럼 힘든 상황을 유쾌한 자신감으로 뒤집는 배너·릴스 문구로 응용하자. 단, 직장 상사가 직원을 압박하는 뉘앙스는 반감을 부르므로 '나 스스로 외치는 응원' 톤을 지킬 것.",
      "source": "케이밈(K-meme)",
      "url": "https://www.kmeme.co.kr/meme/다-쳐내줄게-얼마든지"
    },
    {
      "id": "play-heosu-hasu",
      "cat": "play",
      "date": "2026-12-25",
      "title": "'허수에서 하수' — 프로게이머 쇼메이커 본명 한 글자로 만든 말장난 밈",
      "summary": "케이밈 12월 넷째 주 새 밈으로 올라온 '허수에서 하수'는 프로게이머 쇼메이커(허수)의 이름 한 글자('수')를 '하수·고수·허수'로 엮어 댓글창에 세 줄로 나란히 적는 말장난이다. SLL 유튜브 영상 제목과 커뮤니티 댓글을 타고 '어제는 허수였는데 오늘은 하수네' 식의 가벼운 장난으로 퍼졌다.",
      "action": "긴 설명보다 '3줄 라임 댓글'이 숏폼 반응을 이끈다. 리뷰·댓글 이벤트에서 '하수·고수·○○수' 같은 3단 댓글 틀을 던지면 참여 장벽을 확 낮출 수 있다.",
      "source": "케이밈(K-meme)",
      "url": "https://www.kmeme.co.kr/meme/허수에서-하수"
    },
    {
      "id": "food-dongji-pat",
      "cat": "food",
      "date": "2026-12-22",
      "title": "동지엔 팥죽 대신 붕어빵 — 이마트 팥빵 +222%, GS25 단팥빵이 단팥죽을 앞질렀다",
      "summary": "22일 동지 직전 일주일(12월 15~21일) 팥죽 간편식 매출은 이마트에서 전년 대비 115%, 컬리에서 81% 늘었지만, 더 빠르게 뛴 건 팥이 든 디저트다. 이마트 붕어빵 등 팥빵류는 222% 늘어 팥죽 증가율의 두 배 가까웠고, GS25에서는 단팥빵(29.8%)·팥호빵(16.5%)이 단팥죽(12.7%)을 앞질렀다. 여름 별미인 팥빙수 매출도 111.9% 뛰었다. '붉은 음식이 액운을 쫓는다'는 동지 액땜을 자기 방식으로 즐기는 2030이 늘면서, 국립민속박물관은 '팥알 키링' 만들기 체험을 열었고 한국조폐공사는 15일 액막이 명태 '더 큰 돈명태' 마그넷을 내놨다. 컬리의 팥 판매는 178% 늘었다.",
      "action": "절기마저 '내 취향·액땜 아이템'으로 바뀐다. 팥죽 한 그릇으로 끝내지 말고 팥빵·팥호빵·팥빙수·팥 찹쌀떡을 '동지 팥 디저트' 세트로 묶고, '붉은색 = 액운 퇴치' 카피와 함께 팥알 키링·행운 굿즈를 사은품으로 붙이자. 11번가 MD는 동지·연말 시즌 한정 기획전에 팥 디저트와 액막이 명태·소금단지 같은 '개운 굿즈'를 교차 배치하고, '올해 액땜 완료' 인증 리뷰 이벤트로 참여를 부르면 좋다.",
      "source": "동아일보 · 경기일보",
      "url": "https://www.donga.com/news/Economy/article/all/20261222/135246275/1"
    },
    {
      "id": "food-meringue-roll",
      "cat": "food",
      "date": "2026-12-22",
      "title": "편의점 머랭롤 — CU 피스타치오 12/17 출시, 세븐일레븐 딸기 머랭롤 12/22 밤 선판매",
      "summary": "백화점·성수동에서 오픈런하던 '머랭롤'이 편의점으로 내려왔다. CU는 편의점 업계 최초로 17일 피스타치오 머랭롤(4,900원)을 출시하고 이달 말 라즈베리요거트 맛을 낸다. 머랭롤은 10월 말 동대문구 한 디저트 전문점 영상이 SNS에서 퍼지며 뜨기 시작했고, CU의 1~11월 디저트 매출은 전년 대비 43.2% 늘었다(2024년 25.1%, 2025년 62.3%). 세븐일레븐은 22일 밤부터 일부 매장에서 딸기 머랭롤(4,900원)을 한정 선판매하고 30일 정식 판매한다. CU는 17일 겹겹이 초코찹쌀떡도 내놨고, 대흥떡집은 누텔라를 넣은 '초코꿀떡'과 18일부터 말차 초코꿀떡을 시즌 한정으로 판다.",
      "action": "오픈런 디저트가 4,900원 편의점 상품이 되는 순간 대기·품절은 사라지고 '식감'만 남는다. 바삭한 머랭+쫀득한 떡+꾸덕한 크림처럼 겹식감(레이어드 푸드)을 한 줄로 설명하고, 15초 단면·바삭 소리 영상으로 보여 주자. 11번가 MD는 편의점·홈베이킹 인기 디저트를 '집에서 오픈런' 기획전으로 묶고, 머랭롤·초코꿀떡 같은 검색어에 맞춘 상세·키워드를 선점할 것.",
      "source": "연합뉴스 · 세계일보",
      "url": "https://www.segye.com/newsView/20261220501730"
    },
    {
      "id": "food-tteok-openrun",
      "cat": "food",
      "date": "2026-12-18",
      "title": "떡픈런 — 한정선 과일 찹쌀떡부터 고디바 모찌까지, '줄 서는 과정'이 놀이가 됐다",
      "summary": "과일 찹쌀떡 브랜드 '한정선' 매장은 구매까지 평균 2시간이 걸리고, 대기번호 750번대를 받고 3시간을 기다리다 품절로 돌아간 20대 사례까지 보도됐다. 두쫀쿠→버터떡→피자설기→한정선→창억떡→초코찹쌀떡(올기 성수점, 일평균 예약 2,704명)→머랭롤까지 '디저트 릴레이'가 이어졌고, 고디바 초콜릿 젤라또 모찌는 하루 150개 한정 판매에 새벽부터 줄이 섰다. 2030은 기다림과 품절을 인증 콘텐츠로 소비하고, 올해 1~11월 신규 제과점은 4,142곳(+18%) 늘었다. 12월 넷째 주에는 이 흐름이 편의점 머랭롤·겹겹이 초코찹쌀떡·대흥떡집 초코꿀떡으로 이어지며 대기 없는 '집에서 오픈런'으로 옮겨가는 중이다.",
      "action": "'1만 원 미만의 작은 과시'인 립스틱 효과와 '나만 못 먹었다'는 소외 불안이 함께 작동한다. 디저트는 호불호가 적고 단면이 예뻐 SNS 인증에 유리하므로, 한정 수량·시간대별 물량·오픈 알림을 설계하고 대기·품절 자체를 콘텐츠로 만들 것. 11번가 MD는 한정판·시즌 한정(딸기·크리스마스) 떡·디저트를 예약·알림 상품으로 묶고, 유명 떡집 협업 냉동 디저트와 '오픈런 후기' 리뷰 이벤트를 기획해 보자.",
      "source": "헤럴드경제",
      "url": "https://biz.heraldcorp.com/article/10973805"
    },
    {
      "id": "food-wisoyu-cup",
      "cat": "food",
      "date": "2026-12-18",
      "title": "성수동 카페 '위소유' — 갓·기와 지붕 모양 컵 뚜껑이 랜덤으로",
      "summary": "12월 7일 서울 성수동에 문을 연 카페 '위소유'는 음료를 주문하면 다회용 컵을 주는데, 갓과 기와 지붕 모양의 컵 뚜껑이 랜덤으로 나온다. 이 컵을 소개한 릴스는 4일 만에 40만 조회를 넘었고, 댓글에 '아이디어가 너무 좋다', '너무 예뻐서 매장에 방문하고 싶다'는 반응이 쏟아졌다. 관심이 커지자 위소유는 컵을 판매하는 온라인 채널을 열었다.",
      "action": "음료 한 잔이 '랜덤 수집형 굿즈 + 인증샷' 경험으로 바뀐 사례다. K힙(한옥·기와) 감성을 컵·뚜껑·슬리브 같은 저가 굿즈에 얹으면 방문 이유와 공유 이유가 동시에 생긴다. MD는 카페·식음료·전통주 기획전에 랜덤 컵·뚜껑 굿즈를 붙이고, 다회용 컵을 단독 상품으로 팔거나 리뷰 인증 이벤트의 경품으로 쓸 만하다.",
      "source": "캐릿(Careet)",
      "url": "https://www.careet.net/2061"
    },
    {
      "id": "food-sung-ramen",
      "cat": "food",
      "date": "2026-12-16",
      "title": "'시경 pick' 라면 — 출시 3주 만에 20만 개, 세븐일레븐 라면 매출 1위",
      "summary": "세븐일레븐이 가수 성시경과 함께 만든 '시경 pick 놀면리얼바지락짬뽕'이 출시 2주 만에 15만 개, 3주 만에 20만 개 팔려 육개장사발면·까르보불닭볶음면을 제치고 라면 카테고리 매출 1위에 올랐다. 16일에는 후속 '시경 pick 놀면리얼소고기육개장칼면'이 나왔다. 큼직한 소고기와 숙주·대파 블록, 두툼한 칼국수 면에 채소 건더기를 일반 라면의 2배로 담았다. 성시경은 기획부터 원재료 배합, 10여 차례 블라인드 테스트까지 참여했다. 구매자는 40대가 33%로 가장 많았고 30대 24%·50대 22%였으며, 외국인 컵라면 매출 순위에서도 9위에 올랐다. 세븐일레븐의 1~11월 차별화 라면 매출은 전년 대비 110% 늘었다. 24일까지 '놀면' 시리즈 2종 구매 시 하림 더미식 백미밥을 증정한다.",
      "action": "'유명인 이름만 빌리는 협업'이 아니라 '진짜 맛을 만든 셰프형 협업'이 먹혔다. 3,900원대 '작은 외식'으로 프리미엄을 느끼게 하는 가격대가 핵심. 11번가 MD는 연예인·셰프가 개발에 참여한 편의점·프리미엄 라면을 '미식 라면' 기획전으로 묶고, 구매자 데이터(40대 남녀 33%)에 맞춘 타깃 메시지와 '사은품 증정' 기간 한정 프로모션을 따라 하자.",
      "source": "머니투데이 · 뉴시스",
      "url": "https://www.mt.co.kr/living/2026/12/10/2026121015505993535"
    },
    {
      "id": "beauty-ssangte-dm",
      "cat": "beauty",
      "date": "2026-12-18",
      "date_label": "12.12~15 분석",
      "title": "'0.1mm 거리에서도 절대 모르는 쌍테' — 7초 쌍꺼풀 테이프 릴스 11.7만 회",
      "summary": "하입나우 12월 12~15일 뷰티 1위는 팔로워 1,135명 계정의 7.4초 쌍꺼풀 테이프 영상(117,419회, 팔로워 대비 103배)이다. 눈을 감은 얼굴 클로즈업에 '남자친구가 0.1mm 거리에서 봐도 절대 모르는 쌍테추천' 자막을 얹고, 캡션·고정 댓글로 '정보·쌍커풀 댓글을 달면 자동 DM'을 안내해 댓글 1,628개가 좋아요 237개보다 많았다. 같은 기간 3위는 클리오·투쿨포스쿨 라이너로 뒷트임·애교살을 그리는 114초 튜토리얼(104,298회, '광고❌', 시리즈 예고)이다.",
      "action": "'단정 훅 + 키워드 댓글 자동 DM'은 소형 계정에서도 10만 회를 만든다. 쌍꺼풀 테이프·뒷트임·애교살 라이너처럼 '부분 메이크업' 키워드가 검색·저장을 부르므로, 11번가 MD는 쌍테·트임 세트 기획전을 만들고 상세에 단계별 튜토리얼을 붙이며 댓글 키워드에 상품 링크를 자동응답으로 연결하자. 단, 영상에 제품이 안 보이면 신뢰가 약하고 댓글 수가 곧 구매는 아니므로 제품 컷을 함께 넣을 것.",
      "source": "하입나우(hypenow)",
      "url": "https://www.hypenow.io/contents/2026-12-12_2026-12-15/analysis-report"
    },
    {
      "id": "beauty-jp-groupbuy",
      "cat": "beauty",
      "date": "2026-12-20",
      "title": "일본 공구형 스킨케어 릴스 — 한국 브랜드 461편, 3종 이상 세트는 5,500엔·할인율 63.6%",
      "summary": "하입나우가 9월 1일~12월 15일 일본어 뷰티 릴스 가운데 쿠폰·세트·사은품·기간 한정 같은 판매 신호가 있는 공구형 1,194편을 추려 분석했다(12월 20일 게시). 이 중 한국 브랜드 스킨케어 공구형은 461편으로, 3종 이상 세트가 134편·단품이 141편이었고 캡션에 적힌 판매가 중앙값은 5,500엔, 할인율 중앙값은 63.6%였다. 평소 대비 조회 중앙값은 세트 0.50배·단품 0.47배로 비슷해, 세트 구성만으로 더 잘 되지는 않았다. 조회 상위 3편은 75만·53만·26만 회를 기록했다.",
      "action": "일본 시장에서는 '세트에 더 많이 담기'보다 '왜 이 조합이면 사야 하는지'를 릴스 한 편에 담아야 통한다. 11번가 MD는 일본어 공구용 상세·썸네일에 ①3종 이상 조합의 사용 순서 ②중앙값 5,500엔대 가격 구간 ③할인율·기간 한정 문구를 첫 화면에 배치하고, 크리에이터에게는 단품 비교형 15초 릴스 템플릿을 주자. 수출·역직구 기획전에서 '일본에서 통한 조합'을 그대로 카피하면 좋다.",
      "source": "하입나우(hypenow)",
      "url": "https://www.hypenow.io/contents/2026-09-01_2026-12-15-japan-groupbuy-skincare-sets/analysis-report"
    },
    {
      "id": "beauty-oly-awards",
      "cat": "beauty",
      "date": "2026-12-22",
      "title": "2026 올리브영 어워즈 WEEK (12/18~24) — 158개 수상 상품 전체 할인, '베러 웰니스' 신설",
      "summary": "12월 18~24일 '2026 올리브영 어워즈 WEEK'가 열린다. 2025년 7월~2026년 6월 구매 데이터 1억 9,000만 건으로 38개 부문 158개 상품을 뽑았고(정통 32·트렌드 5·글로벌 1), 수상 상품 전체를 할인 혜택으로 선보인다. 멤버십 회원 2,300만 명 중 1,000만 명 이상이 수상 상품을 산 적이 있다. 올해는 웰니스 흐름을 반영해 '베러 웰니스'를 신설하고 '서바이벌 뷰티'·'어드밴스드 더마'를 추가했으며 글로벌 부문을 독립 시상했다. 한정기획은 단순 증량이 아니라 루틴 묶음으로 나왔다. 아이오페 레티놀(낮 슈퍼 바운스·밤 레티젝션), 쏘내추럴 픽서+페이스 프렙, 릴리바이레드 러브빔 치크밤에 미출시 '체리 초코빔' 미니를 더한 구성, 브링그린·콜레올로지 PRO의 랜덤 구성까지다. 12월 21~25일은 신상 할인전 '12월 올영신상위크'도 함께 열린다.",
      "action": "올리브영 어워즈는 1년 구매 데이터로 '무엇이 팔렸는가'를 공개하는 사실상의 뷰티 트렌드 지표다. 11번가 MD는 어워즈 수상 라인(세라마이드·PDRN·레티놀·진정)을 중심으로 '올영 1위' 검색 키워드와 비교표를 만든 기획전을 열고, 한정기획의 '루틴 묶음' 구성을 세트 상품으로 재구성해 보자. 어워즈 WEEK(12/24까지)와 연휴(12/25~27)를 겨냥해 한정기획·쿠폰을 함께 제안하면 구매 전환이 좋다.",
      "source": "CJ올리브영 뉴스룸",
      "url": "https://corp.oliveyoung.com/ko/newsroom/press/386"
    },
    {
      "id": "beauty-skincare-makeup",
      "cat": "beauty",
      "date": "2026-12-11",
      "title": "'스킨케어링 메이크업' — 세럼 담은 쿠션·안티 블러셔가 완판",
      "summary": "건조한 겨울, 세럼·앰플 성분을 색조에 담은 '스킨케어링 메이크업'이 뜨고 있다. 어뮤즈 '누 세럼 볼륨 글로우업 쿠션'은 수분 에센스 79% 함유로 출시 직후 올리브영 전체 판매 1위, '듀 세럼 리퀴드 블러쉬'는 '안티 블러셔'를 내세워 출시 첫날 전 색상 품절에 '오트 모카'는 한 달 만에 13차 재입고됐다. 에스쁘아 '더마 커버 블레미쉬 밤'은 스킨케어 성분 86.9%, 연작 '베이스 프렙'은 올리브영 어워즈 베이스 2위, 라네즈 립 세럼은 스킨케어 성분 95%를 담았다. 21일에는 티르티르가 발색·플럼핑·SPF30 자외선 차단을 합친 '선 바운시 글로우 립밤'을 31일 올리브영에 먼저 판매한다고 밝혔다.",
      "action": "색조 구매 기준이 '발색'에서 '성분·보습'으로 넓어졌다. 겨울철에는 '화장하면서 관리'라는 프레이밍이 먹히므로 상품 상세 첫 화면에 세럼·PDRN·세라마이드·판테놀 함량을 전면 배치하고, '안티 블러셔'처럼 역설적인 룩 네이밍을 붙여 보자. 11번가 MD는 쿠션·블러셔·립밤을 '스킨케어링' 세트로 묶고, 13차 재입고 색처럼 수요가 몰리는 컬러는 예약·재입고 알림 상품으로 운영할 만하다.",
      "source": "파이낸셜뉴스",
      "url": "https://www.fnnews.com/news/202612101819095948"
    },
    {
      "id": "beauty-color-ground",
      "cat": "beauty",
      "date": "2026-12-01",
      "title": "홍대 색조 격전지 — 올리브영 '컬러 그라운드' vs 무신사 뷰티, 브랜드보다 제형으로 고른다",
      "summary": "올리브영이 11월 20일 홍대에 첫 색조 특화 매장 '컬러 그라운드 홍대'를 열었다. 브랜드별이 아니라 쿠션·립·블러셔를 제형과 기능으로 나눈 '세그먼트 진열'이 핵심으로, 입점 브랜드의 약 80%가 색조이고 26%는 리스키·러브플레르 등 신규 입점 브랜드다. 3층 '하입 브랜드'에는 리스키·시츄에아가 오프라인 첫 독립 매대로 섰고, 향수 '무드 페어링'과 키링·말랑이 '팬시 앤 굿즈', 미니 뷰티 매대도 함께 둔다. 바로 옆 무신사 뷰티 홍대점은 인디 브랜드 70% 이상에 중·일 브랜드와 약국으로 차별화했다.",
      "action": "색조 소비가 '브랜드 충성'에서 '제형·룩 검색 → 여러 브랜드 비교'로 옮겨갔다. 11번가 색조 기획전도 브랜드 나열이 아니라 글로우 틴트·세미매트 쿠션·크림 블러셔·트임 라이너 같은 세그먼트별 비교 진열로 짜고, 신생 인디 브랜드에 'NOW IN STORE'식 신규 입점 슬롯을 줘 발견을 돕자. 키링·미니 뷰티를 사은품·끼워팔기로 붙이고 리스키·시츄에아 같은 라이징 브랜드를 선점 소싱할 것.",
      "source": "CJ올리브영 뉴스룸 · 동아일보",
      "url": "https://corp.oliveyoung.com/ko/newsroom/editorial/390"
    },
    {
      "id": "living-hanpa",
      "cat": "living",
      "date": "2026-12-22",
      "title": "한파 특수 — 무신사 아우터 판매 +20%·롱패딩 검색 2.4배, '기모핀턱와이드팬츠' 검색 ▲50,100%",
      "summary": "서울 평균기온이 12월 1~17일 6.7도에서 18~20일 영하 1.3도로 사흘 만에 8도 급락하자 방한 수요가 터졌다. 무신사는 18~20일 아우터 판매가 전년 동기 대비 약 20% 증가했고, 같은 기간 하루 평균 판매량은 머플러 16%·장갑 27%·롱패딩 39% 늘었으며 '롱패딩' 검색량은 전주 동요일 대비 2.4배가 됐다. 메가스토어 용산·성수 등 오프라인 13개점의 머플러·장갑 판매는 전주 같은 요일 대비 1.9배, 아우터는 30% 늘었다. 21일 오전 주간 랭킹 상위 10개 중 8개가 아우터이고 노스페이스·코오롱스포츠·아크테릭스 등 정통 아웃도어가 5개다. 카카오스타일 12월 4주 차 검색어 리포트(12월 22일)에서도 한파아우터(▲125%)·롱패딩(▲114%)·기모핀턱와이드코튼팬츠(▲50,100%)가 급상승하고 산타모자·크리스마스속옷·연말룩상의가 뒤를 이었다.",
      "action": "'갑자기 추워지면 바로 산다'는 즉시 수요라 한파 예보 3일 전부터 준비해야 한다. 11번가 MD는 한파 특집 '오늘 -10도면 바로 도착' 기획으로 롱패딩·기모팬츠·머플러·장갑·핫팩을 세트로 묶고, 검색어(한파아우터·롱패딩·기모핀턱와이드코튼팬츠)를 제목·상세에 그대로 반영하자. 아웃도어·디자이너 브랜드의 '출근룩 롱패딩'과 성탄 주말 연말룩(산타모자·레드 니트)을 함께 엮으면 좋다.",
      "source": "테넌트뉴스 · 카카오스타일",
      "url": "https://tnnews.co.kr/archives/302806"
    },
    {
      "id": "living-granola-core",
      "cat": "living",
      "date": "2026-12-22",
      "title": "'그래놀라 코어' — 플리스 셋업 거래액 16배, 노르딕 가디건 5배, 에이블리·4910 겨울 키워드",
      "summary": "기능성 고프코어 다음은 '그래놀라 코어'다. 자연을 닮은 어스 톤 색감과 포근한 플리스, 빈티지한 북유럽 패턴으로 겨울을 입는 스타일이다. 에이블리·4910의 최근 한 달(11월 9일~12월 8일) 데이터에서 그래놀라 코어 관련 상품 거래액은 전년 동기 대비 약 5배(405%) 늘었다. 에이블리에서 플리스 셋업 거래액은 약 16배(1,495%), 플리스 조끼 11배(950%), 플리스 아노락 5배 가까이(386%), 노르딕 가디건 5배(389%), 클로그 38% 늘었고, 4910에서는 플리스 카테고리 거래액이 70%, 니트 비니가 5배(404%) 늘었다.",
      "action": "'따뜻한 색감과 질감'이 겨울의 감성 포인트다. 11번가 MD는 '그래놀라 코어' 키워드로 플리스 조끼·아노락·셋업, 노르딕 가디건, 니트 비니, 클로그를 묶고, '코트 안에 플리스 조끼 레이어드', '크림·아이보리 팬츠 매치' 같은 입문 공식을 콘텐츠로 제안하자. 아웃도어 정품보다 부담 없는 가격대의 대체 상품을 '고프코어→그래놀라 코어' 검색어로 선점할 수 있다.",
      "source": "패션서울",
      "url": "https://fashionseoul.com/277975"
    },
    {
      "id": "living-christmas-popup",
      "cat": "living",
      "date": "2026-12-20",
      "title": "크리스마스 주간 팝업 — 산리오 물음표 상점 일평균 1,300명 구매, 네컷에 1.7만 명",
      "summary": "12월 21~27일 서울·부산 유통가 곳곳이 짧게 여는 팝업으로 채워졌다. 아이파크몰 용산점 리빙파크 6층 '산리오캐릭터즈 물음표 상점: Christmas Gift Shop'은 시간당 입장 인원을 제한하고도 일평균 1,300여 명이 상품을 샀고, 17일 기준 누적 실구매 고객은 3만여 명, 같은 몰의 산리오 테마 네컷사진에는 1만 7천여 명이 참여했다. 신세계 강남점은 '빵고미 홀리데이 빵집'(31일까지)과 10초 타이머 게임을, 성수에서는 향수 브랜드와 리센느 협업 팝업(27일까지), 부산 서면 삼정타워 5층 '크리스마스 디저트 마켓'(25일까지)은 머랭롤·과일모찌 브랜드 7곳을 한데 모았다. 연말 소비가 '사는 것'에서 '즐기고 남기는 것'으로 옮겨간다.",
      "action": "팝업의 승부는 '체험 시간'과 '인증샷'이다. 11번가 MD는 크리스마스 주간 기획전을 온라인 팝업처럼 꾸며 캐릭터 굿즈·네컷 프레임·디저트 7종처럼 '한 곳에서 고르는' 큐레이션을 선보이고, 10초 미니게임·포토 프레임 다운로드 같은 참여 요소를 붙이자. 산리오·머랭롤처럼 검증된 IP·디저트 키워드로 유입을 만들고, 성수·용산 팝업 방문 리뷰를 연계하면 좋다.",
      "source": "테넌트뉴스",
      "url": "https://tnnews.co.kr/archives/302682"
    },
    {
      "id": "living-gacha-ichibankuji",
      "cat": "living",
      "date": "2026-12-15",
      "title": "가챠·이치방쿠지 — 장난감 가게 카드결제 9월 500억, 1년 새 66% 급증",
      "summary": "국세청 '2026년 9월 월간 지역경제지표'에서 전국 장난감 가게 신용카드 결제액은 499억 7,365만 원으로 전년 동월(300억 1,702만 원)보다 66.48% 늘어 전체 업종 중 증가율 1위였다. 결제 건수는 592만→1,083만 건, 사업자 수는 4,202명(+17.17%)이다. 5,000~8,000원대 가챠와 꽝 없는 제비뽑기 '이치방쿠지', 먼작귀(치이카와)·귀멸의 칼날·장송의 프리렌 IP가 이끈다. 12월 10일 맥도날드 치이카와 해피밀은 새벽부터 줄이 서며 품절됐고, 장난감은 중고로 2~6배 가격에 올라왔다. 12월 17일 2차 판매 날에는 신촌 매장에 새벽 4시부터 100명 넘게 줄을 섰고, GS25에는 치이카와 얼굴 말랑이 키링 '스트레스볼'(12,000원)이 나왔다.",
      "action": "'랜덤 + IP + 저가'의 3박자. 작은 돈으로 반복 구매하게 하고, 뽑기 결과를 SNS에 공유하는 인증 문화가 확산을 만든다. 11번가 MD는 랜덤박스·블라인드 굿즈·이치방쿠지형 '꽝 없음' 상품, IP 컬래버 한정판과 풀세트를 기획하고, 리뷰·해시태그 인증 이벤트와 레어 등급 설계로 재구매를 붙이자. 해피밀처럼 음식물 낭비 논란을 부르는 방식은 피하고 수량·소진 안내를 분명히 할 것.",
      "source": "아시아경제",
      "url": "https://www.asiae.co.kr/article/2026121514014239821"
    },
    {
      "id": "living-luckymaxing",
      "cat": "living",
      "date": "2026-12-18",
      "title": "개운 소비·럭키맥싱 — 29CM '행운' 검색 +74%, 액막이 상품 판매 29배",
      "summary": "패션·라이프스타일 플랫폼 29CM에서 올해 1~10월 '행운' 관련 키워드 검색량이 전년 동기 대비 74% 이상 늘고 액막이 상품 판매량은 29배가 됐다. 네잎클로버·명태·청사초롱 같은 행운 상징이 키링·인형·문구로 다시 태어나 '개운(開運) 소비'라는 말을 만들었다. 투썸플레이스 '행운의 가나디' 한정 굿즈 5종은 3주 만에 판매율 80%, 대학가 '행운 카페' 이벤트 경쟁률은 36대 1이었고, 맘스터치는 불빛이 켜지는 청사초롱 키링을 냈다. 경기일보 보도에서는 소금단지 거래액이 18배 늘었고, 한국조폐공사가 15일 액막이 명태를 결합한 '더 큰 돈명태' 마그넷을 내놓은 것도 동지·연말 '개운 소비' 흐름으로 꼽혔다.",
      "action": "취업·경제 불안을 '행운을 소장한다'는 가벼운 행동으로 바꾼 소비다. 11번가 MD는 신년·수험·새학기 시즌에 네잎클로버·복주머니·액막이·청사초롱 모티프의 키링·문구·초콜릿을 '럭키맥싱' 기획전으로 묶고, 1만 원 이하 선물 세트로 제안하자. 캐릭터 굿즈와 카페·외식 콜라보, '행운 카페' 같은 오프라인 체험 이벤트도 응용할 만하다.",
      "source": "매일경제",
      "url": "https://www.mk.co.kr/news/economy/12237693"
    },
    {
      "id": "living-keyring-baekku",
      "cat": "living",
      "date": "2026-11-05",
      "title": "백꾸·인형 키링 — GS25 키링 매출 +133%, 아트박스 매출 70%가 2030",
      "summary": "엠브레인 트렌드모니터 조사(13~69세 1,200명)에서 '키링을 여러 개 단 사람을 자주 본다' 72.9%, 키링을 단다고 답한 비율은 10대 56.0%·20대 45.0%, 가장 많이 다는 종류는 인형 키링(65.9%)이었다. GS25 키링 매출은 올해 1~8월 전년 대비 133.1% 늘고 아트박스 매출의 70%가 2030에서 나왔다. '가방보다 키링이 더 눈에 띌 때가 있다' 67.8%, '취향에 맞는 키링을 달면 기분이 좋아진다' 60.9%로, 유행은 1020이 만들고 지갑은 2030이 연다.",
      "action": "키링은 적은 돈으로 위안·취향·느슨한 소속감을 함께 사는 '작은 사치'다. 디자인(80.7%)과 가격(64.7%)이 선택 기준이므로 2,000~10,000원대 굿즈를 백꾸(가방 꾸미기)·폰꾸 세트로 묶고, 서로 다른 사이즈 2~3개를 레이어링하는 착장을 제안하자. 11번가 MD는 캐릭터 IP·랜덤·한정판 키링과 편의점·소품샵 제휴 굿즈를 모은 '가방 꾸미기' 기획전을 열고 리뷰 인증 이벤트로 이어가면 좋다.",
      "source": "일상문화연구소",
      "url": "https://ecri-korea.org/keyring-craze-kidult-character-goods-report"
    },
    {
      "id": "play-village-chief",
      "cat": "play",
      "date": "2026-12-22",
      "title": "'이 마을에서는 이장님이 ○○임' — ENHYPEN 16시간 45만 뷰, 브랜드들이 줄줄이 '출마'",
      "summary": "12월 22일 기준 '이장님 밈'은 유튜브 쇼츠까지 덮었다. 좋아하는 아이돌·캐릭터·브랜드를 가상 마을의 이장으로 세우고 버릇을 '마을 규칙'으로 나열하는 30초 숏폼이다. 뿌리는 11월 13일 틱톡 @larpniverse의 'In this town' 영상(엿새 만에 3,600만 회)이고, 국내에서는 11월 하순 릴스 → 12월 초 X '이장님' 호칭 순으로 퍼졌다. ENHYPEN 공식 채널의 '양정원' 영상은 16시간 만에 45만 뷰, 티빙·KBS 라디오·페리페라('김페페')·캐리어·아마스빈·테이스티뉴스까지 합류했고, HD현대 '큰일합니다'는 21일 1,500만 뷰를 넘었다. AI로 이 틀의 영상을 뽑아 주는 도구도 확산 중이다.",
      "action": "이제는 '누가 이장인가'보다 '규칙이 얼마나 웃픈가'의 싸움이다. 11번가 MD는 판매·혜택을 마을 규칙으로 쓰는 템플릿(예: '이 마을에서는 이장님이 ○○ 기획전임. 12시마다 선착순 쿠폰이 내리고…')을 배포해 UGC를 모으고, 브랜드 캐릭터·상품을 이장으로 세워 상세·릴스에 활용하자. 실존 인물은 명예훼손·초상권 선을 지키고, 원본 음원·게임 화면은 사용 범위를 확인할 것.",
      "source": "유튜버월드",
      "url": "https://youtuberworld.co.kr/View.aspx?No=4369331"
    },
    {
      "id": "play-santa-karina",
      "cat": "play",
      "date": "2026-12-22",
      "title": "'여보, 산타 카리나 봤어?' — 카리나 직캠 950만 뷰가 만든 연말 커플 테스트",
      "summary": "에스파 카리나가 지난달 28~29일 팬미팅에서 입은 붉은 벨벳 산타 드레스 직캠이 950만 회를 넘기며 '산타 카리나'가 연말 대표 밈이 됐다. '산타 카리나 테스트'는 연인에게 '산타 카리나 봤어?'라고 슬쩍 물어보고 '누군데?' '안 봤어' '예쁘더라' 같은 대답을 지켜보는 놀이로, 12월 22일까지 X에서 '산타 카리나^^', '남편한테 보여 줬다가 응급실 갔다옴' 같은 글이 이어지고 있다. 드레스를 만든 베트남 브랜드 캐시 아틀리에는 무대용 비매품을 '산타 베이비 벨벳 레드 드레스'(약 17만 원)로 예약 판매했고, 김계란 패러디와 '산타 카리나 봤어요? 왜 김준호가 나와요?' 같은 변형도 나온다.",
      "action": "'무대 의상 → 커플 놀이 → 구매'로 이어진 입소문 경로다. 11번가 MD는 '산타 카리나 봤어?'를 연말 기획전 카피로 쓰고, 레드 벨벳 미니드레스·산타모자·레드 니트·벨벳 액세서리를 '산타걸 룩'으로 묶자. 커플·부부가 서로에게 보여 주는 쇼트릴스 템플릿이나 '산타 카리나 닮은 상품 찾기' 이벤트를 붙이면 유입이 자연스럽다. 유명인 실명·초상 사용은 공식 이미지·라이선스 범위를 확인할 것.",
      "source": "서울신문 · 이투데이",
      "url": "https://m.seoul.co.kr/news/life/2026/12/08/20261208500103?cp=seoul"
    },
    {
      "id": "play-year-end-meme",
      "cat": "play",
      "date": "2026-12-22",
      "title": "2026년 밈 결산 — '영크크'부터 '거제 야호', '체포하겠어'까지, 올해 한국을 감싼 한마디",
      "summary": "이투데이(12월 22일)가 돌아본 2026년 밈은 '한마디가 유행어가 되는' 한 해였다. 연초 초등학생 릴스에서 퍼진 '윤정아 왜요쌤 왜요쌤'을 시작으로, 리센느 미나미의 '거제 야호!'(거제시 홍보대사 위촉), 기분 좋을 때의 '야르', 코르티스 'YOUNGCREATORCREW'에서 나온 '영크크'(뒤처진 모습은 '늙크크'), '별로'라는 '밤티'의 반대말 '장원영', 아이오아이 '갑자기' 자리에 이름을 넣은 '양의지 응원가', 아일릿 '체포하겠어'를 '취뽀하겠어·승진하겠어'로 개사하는 챌린지, 밥 사진에 붙이는 '먹었음 청년'이 꼽혔다. 하퍼스바자도 '셋로그', 키캡 키링·클리커·액막이 인형, 왁뿌볼을 올해의 소비 키워드로 꼽았다.",
      "action": "연말 결산은 '올해 우리 브랜드가 어떤 밈과 맞았나'를 되짚는 기회다. 11번가 MD는 2026 밈 총정리 콘텐츠에 상품을 걸어 '체포하겠어' 개사 챌린지(승진·합격·연봉 인상), '먹었음 청년' 밥 인증, '영크크' 아이템(키캡 키링·클리커·왁뿌볼)을 연결하자. 2027 신년 기획전 카피에도 '야르', '거제 야호'처럼 이미 검증된 말맛을 빌리면 젊은 고객의 반응이 빠르다.",
      "source": "이투데이 · 하퍼스바자",
      "url": "https://www.etoday.co.kr/news/view/2664143"
    },
    {
      "id": "play-deep-sea-diver",
      "cat": "play",
      "date": "2026-12-21",
      "title": "12월 넷째 주 신상 밈 — 'Deep Sea Diver 댄스'·'무스비 챌린지'·'저격 댄스'",
      "summary": "케이밈(12월 21일 갱신) 기준 12월 넷째 주(21~27일) 새로 올라온 밈은 Deep Sea Diver 댄스다. 같은 이름의 노래에 맞춰 친구·형제·자매가 여럿이 합을 맞추는 틱톡 댄스 챌린지로 '한창' 단계에 들어갔다. 19일 등록된 '무스비 챌린지'는 아유무 이마즈의 '結び(무스비)'에 맞춰 짧게 춤을 추고 버전을 공유하는 놀이로, 리센느 미나미와 하이라이트(두준·요섭, 기광·동운)가 참여하며 국내에 퍼졌다. 아이브 '룩스 캔 킬' 손총 안무를 따라 하는 '저격 댄스 챌린지', 악당처럼 등장했다가 뒤돌아 이미지가 무너지는 'POV: 빌런인데 ~ 일 때'도 함께 도는 중이다.",
      "action": "12월 넷째 주 숏폼의 문법은 '여럿이 같은 동작을 맞춰 추기'다. 11번가 MD는 신년회·팀 회식·가족 모임용 'Deep Sea Diver·무스비' 단체 챌린지 촬영 키트(파티 소품·의상·간식)를 제안하고, 브랜드 계정도 같은 음원·동작으로 참여하자. 'POV: 빌런인데'처럼 실패를 자기조롱으로 포장하는 틀은 반품·배송 안내에도 쓸 수 있다.",
      "source": "케이밈(K-meme)",
      "url": "https://www.kmeme.co.kr/week"
    },
    {
      "id": "play-christmas-date",
      "cat": "play",
      "date": "2026-12-18",
      "title": "'크리스마스 1일 데이트 구합니다' — 구인 공고처럼 쓰는 크리스마스 솔로 밈",
      "summary": "12월 초부터 릴스와 스레드에 '크리스마스 1일 남자친구 구합니다', '크리스마스 D-20 급합니다' 영상이 쏟아졌다. '진지합니다. 댓글이나 DM 주세요', '솔크 그만 보내고 싶다'가 단골 문구고, 둘째 주에는 '128개의 릴스에 DM을 보냈는데 답장을 못 받았다'는 자조 글까지 나왔다. 지금은 '대방어 먹으러 갈 사람 구함', '데이트하실 강아지 구합니다'처럼 대상을 바꾸거나 아르바이트 공고 꼴로 비트는 변형이 늘고 있다.",
      "action": "연말·솔크(솔로 크리스마스) 심리를 구인 공고 형식의 유머로 소비한다. 11번가 MD는 크리스마스 기획전을 '1일 데이트 구인 공고'로 써 보자. 대방어·케이크·와인·선물을 공고문 카피로 소개하고, 커플과 솔로 모두를 위해 혼술·혼영·홈파티 '혼자서도 크리스마스' 특집을 따로 마련하면 좋다. 댓글로 데이트 조건을 쓰는 UGC 이벤트도 자연스럽다.",
      "source": "용데브 · 밈뉴스",
      "url": "https://yongdev.dev/post/2026%EB%85%84-12%EC%9B%94-%EC%85%8B%EC%A7%B8-%EC%A3%BC-sns-%ED%8A%B8%EB%A0%8C%EB%93%9C%EB%B0%88-top-10"
    },
    {
      "id": "life-isaac-toast",
      "cat": "life",
      "date": "2026-12-21",
      "title": "이삭토스트 '이순채' — 알바생 시점 영상 2,500만 뷰, 본사가 만든 리듬게임 30만 참여",
      "summary": "이삭토스트 4년 차 알바생 '이순채'의 유튜브 채널이 SNS에서 화제다. 알바생 시점으로 밀려드는 주문을 처리하는 영상이 조회수 2,500만 회를 넘었고, 이삭토스트 본사는 '일당백 상'과 포상금 500만 원을 줬다. 이어 이 영상을 모티브로 이삭토스트 알바를 체험하는 리듬게임을 만들어 배포했고, 누적 참여 수는 30만 회를 넘었다. 캐릿은 '직원을 잘 챙기는 브랜드'라는 호평과 함께, 화제의 알바생을 포상하고 후속 콘텐츠까지 본사가 직접 나선 점을 이주의 일 잘한 브랜드로 꼽았다.",
      "action": "'익명의 직원이 만든 콘텐츠'를 브랜드가 뺏지 않고 함께 키운 사례다. 11번가 MD도 입점사·물류·MD의 현장 vlog를 1인칭으로 공개하고, 화제가 되면 포상·공식 리듬게임/필터 같은 가벼운 후속 콘텐츠로 보답하자. 고객은 광고보다 '일하는 사람의 시점'을 믿는다. 인기 알바생·스태프를 '오늘의 주문 영웅'으로 소개하는 쇼츠 시리즈도 응용할 만하다.",
      "source": "캐릿(Careet)",
      "url": "https://www.careet.net/2062"
    },
    {
      "id": "life-vocab",
      "cat": "life",
      "date": "2026-12-17",
      "title": "'어휘력 과외' — 문해력 도서 판매 10배, 예스24 2030 구매 비중 4.5%→24.7%",
      "summary": "텍스트힙·팟캐스트 열풍에 이어 '어휘력'이 1020의 관심사로 떠올랐다. 교보문고에 따르면 올해 1~9월 문해력·어휘력 관련 도서 판매량은 2017년 같은 기간의 약 10배에 달했고, 예스24에서 관련 도서를 구매하는 2030 비중은 2019년 4.5%에서 2024년 24.7%로 커졌다. 캐릿은 40만 유튜버 밍찌와 함께 '킹받네'·'역대급'·'힙하다' 대신 쓸 표현을 정리한 어휘력 콘텐츠를 냈다. 자신의 생각을 말과 글로 섬세하게 표현하는 능력(스피치힙)을 선망하는 분위기가 배경이다.",
      "action": "'잘 쓰는 카피'보다 '다르게 말하는 카피'가 주목받는 흐름이다. 11번가 MD는 '역대급' 대신 쓸 대체 표현을 상세·배너 카피에 나눠 붙이고, 문구·노트·독서 굿즈를 '어휘력 과외' 세트로 묶자. 브랜드 인스타에서 '이 단어 대신 이 말' 시리즈를 돌리거나, 상품 리뷰에도 '감탄 표현'을 추천하는 작은 콘텐츠를 붙이면 저장·공유를 부른다.",
      "source": "캐릿(Careet)",
      "url": "https://www.careet.net/2060"
    },
    {
      "id": "life-crossgen-2027",
      "cat": "life",
      "date": "2026-12-21",
      "title": "지그재그 2027 트렌드 리포트 '크로스젠' — 고효능 홈케어·실속 소비, 레이저 제모기 검색 +96%",
      "summary": "카카오스타일 지그재그가 12월 16일 발표한 '2027 트렌드 리포트'는 올해 1~10월 빅데이터로 내년 키워드를 '크로스젠'으로 꼽았다. 세대·영역을 넘나드는 소비(Cross-Generation: 10대 옥반지, 20대 사우나, 30대 신발 파츠), 체형·취향별 하의 실루엣(Refined Fit), 고효능 셀프 홈케어(Optimized Beauty), 취향을 드러내는 스타일(Style Expression), 상황별 스타일링, 작은 즐거움의 웰니스(Genuine Wellness), 일상 로맨틱(Everyday Romance), 실속 소비(Nice Value Shopping) 8가지다. 셀프 홈케어에서는 세라마이드·펩타이드 등 기능성 성분 확인 구매가 늘고 '레이저 제모 의료기기' 검색량이 전년 대비 96% 증가했으며, '클리어런스 뷰티' 검색은 1,527%, '직잭팟'은 214% 늘었다.",
      "action": "내년 키워드는 '세대 구분 없이 취향대로, 비싼 것보다 효능·실속 있게'다. 11번가 MD는 2027 신년 기획전을 세대별이 아니라 8개 키워드별 진열로 짜고(홈케어 디바이스·기능성 성분 세럼·클리어런스 뷰티·가성비 SPA), 10대 옥반지·30대 파츠처럼 세대를 가로지르는 잡화를 끼워팔기로 붙이자. '2027 트렌드 리포트' 콘텐츠를 배너·뉴스레터로 먼저 뿌리면 시즌 키워드 선점에 좋다.",
      "source": "글로벌이코노믹(지그재그)",
      "url": "https://www.g-enews.com/article/Life-Culture/2026/12/202612211352219712a96f092d0c_1"
    },
    {
      "id": "life-jecheol-core",
      "cat": "life",
      "date": "2026-12-16",
      "title": "'제철코어' — 2030이 백화점 식품관으로, 현대백화점 2030 매출 +21.8%",
      "summary": "캐릿 뉴스클리핑(12월 16일)에 따르면 2030세대가 백화점 식품관의 새 핵심 소비층으로 떠올랐다. 건강을 챙기며 맛있는 음식을 즐기는 '헬시플레저'와 제철 식재료를 찾아 먹는 '제철코어'가 맞물린 결과다. 현대백화점의 올해 1~11월 식품관 2030 고객 매출은 전년 동기 대비 21.8% 증가했다. 좋은 식재료에는 돈을 아끼지 않으면서 번거로운 손질은 줄이고 싶어 해, 현대백화점은 과일·채소를 무료 세척·손질·포장해 주는 '프레시 테이블' 운영을 확대한다.",
      "action": "'제철 + 간편 손질'이 2030의 식탁 기준이다. 11번가 MD는 제철 과일·채소를 손질 완료·컵과일·간편 키트로 내놓고 제철 달력·산지·당도 정보를 앞세우자. 헬시플레저(고단백·저당·제로)와 결합한 제철 밀키트, 1020이 인증하기 좋은 '제철 한 상' 레시피 콘텐츠와 정기구독도 잘 맞는다.",
      "source": "캐릿 뉴스클리핑(현대백화점)",
      "url": "https://www.careet.net/NewsClipping"
    }
  ]
}''')

_LOCK = threading.Lock()

# ---------------------------------------------------------------- helpers


def _now_kst():
    return datetime.now(KST)


def _clean(s):
    s = re.sub(r"<br\s*/?>", " ", s or "", flags=re.I)
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", unescape(s)).strip()


def _get(url, timeout=4):
    r = requests.get(url, headers=HEADERS, timeout=timeout)
    r.raise_for_status()
    if not r.encoding or r.encoding.lower() in ("iso-8859-1", "ascii"):
        r.encoding = "utf-8"
    return r.text


def _md_date(text, today):
    """'12월 20일' -> '2026-12-20' (연도 없으면 올해, 미래 월이면 작년)."""
    m = re.search(r"(\d{1,2})\s*월\s*(\d{1,2})\s*일", text or "")
    if not m:
        return ""
    mo, dy = int(m.group(1)), int(m.group(2))
    yr = today.year - (1 if mo > today.month else 0)
    try:
        return datetime(yr, mo, dy).strftime("%Y-%m-%d")
    except ValueError:
        return ""


# ---------------------------------------------------------------- sources
# Each source returns (signals, keywords).
# signal: {key, source, date, title, url, desc?}
# keyword: {word, change, source}


def _src_careet():
    html = _get("https://www.careet.net/")
    sigs, seen = [], set()
    for m in re.finditer(r'<a[^>]+href="/(\d{4,6})"[^>]*>([\s\S]*?)</a>', html):
        cid, inner = m.group(1), m.group(2)
        if cid in seen:
            continue
        dm = re.search(r'class="date"[^>]*>\s*(\d{4}\.\d{2}\.\d{2})', inner)
        tm = re.search(r'<strong[^>]+class="[^"]*title[^"]*"[^>]*>([\s\S]*?)</strong>', inner)
        if not (dm and tm):
            continue
        title = _clean(tm.group(1))
        if not title:
            continue
        seen.add(cid)
        sigs.append({
            "key": "careet:" + cid,
            "source": "캐릿",
            "date": dm.group(1).replace(".", "-"),
            "title": title,
            "url": "https://www.careet.net/" + cid,
        })
    sigs.sort(key=lambda x: x["date"], reverse=True)
    cutoff = (_now_kst() - timedelta(days=14)).strftime("%Y-%m-%d")
    sigs = [s for s in sigs if s["date"] >= cutoff]
    return sigs[:4], []


def _src_yongdev():
    html = _get("https://yongdev.dev/trends")
    sigs = []
    for m in re.finditer(r'<li[^>]*style="--i:[^"]*"[^>]*>([\s\S]*?)</li>', html):
        block = m.group(1)
        hm = re.search(r'href="(/post/[^"]+)"', block)
        tm = re.search(r"<h2[^>]*>([\s\S]*?)</h2>", block)
        dm = re.search(r'<time[^>]*datetime="(\d{4}-\d{2}-\d{2})', block)
        if not (hm and tm):
            continue
        title = _clean(tm.group(1))
        slug = hm.group(1).rstrip("/").split("/")[-1]
        em = re.search(r'<p[^>]*class="excerpt"[^>]*>([\s\S]*?)</p>', block)
        sigs.append({
            "key": "yongdev:" + slug,
            "source": "용데브",
            "date": dm.group(1) if dm else "",
            "title": title,
            "url": "https://yongdev.dev" + hm.group(1),
            "desc": _clean(em.group(1))[:110] if em else "",
        })
    sigs.sort(key=lambda x: x["date"], reverse=True)
    cutoff = (_now_kst() - timedelta(days=14)).strftime("%Y-%m-%d")
    sigs = [s for s in sigs if s["date"] >= cutoff]
    return sigs[:2], []


def _src_hypenow():
    html = _get("https://www.hypenow.io/")
    today = _now_kst()
    sigs, seen = [], set()
    for m in re.finditer(r'<a[^>]*href="(/contents/[^"]+)"[^>]*>([\s\S]*?)</a>', html):
        href, inner = m.group(1), m.group(2)
        tm = re.search(r'newPostTitle[^>]*>([\s\S]*?)</span>', inner)
        if not tm or href in seen:
            continue
        dm = re.search(r'newPostDate[^>]*>([^<]+)<', inner)
        sm = re.search(r'newPostText[^>]*>([\s\S]*?)</span>', inner)
        seen.add(href)
        slug = href.rstrip("/").split("/")[-2] if href.endswith("/") or href.count("/") > 3 else href
        sigs.append({
            "key": "hypenow:" + href,
            "source": "하입나우",
            "date": _md_date(dm.group(1) if dm else "", today),
            "title": _clean(tm.group(1)),
            "url": "https://www.hypenow.io" + href,
            "desc": _clean(sm.group(1))[:110] if sm else "",
        })
    sigs.sort(key=lambda x: x["date"], reverse=True)
    return sigs[:2], []


_KS_MONTHS = {"january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
              "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12}


def _src_kakaostyle():
    listing = _get("https://partnerlounge.kakaostyle.com/top-searched")
    best = None
    for path, yr, mon, wk in re.findall(
            r'href="(/top-searched/weeklytrend-(\d{4})-([a-z]+)(\d+))"', listing):
        if mon not in _KS_MONTHS:
            continue
        score = (int(yr), _KS_MONTHS[mon], int(wk))
        if best is None or score > best[0]:
            best = (score, path)
    if not best:
        return [], []
    path = best[1]
    url = "https://partnerlounge.kakaostyle.com" + path
    html = _get(url)
    tm = re.search(r"<h1[^>]*>([\s\S]*?)</h1>", html) or re.search(r"<title>([\s\S]*?)</title>", html)
    title = _clean(tm.group(1)) if tm else "주간 검색어 리포트"
    title = re.sub(r"\s*[-—|]\s*카카오스타일.*$", "", title).strip()
    today_s = _now_kst().strftime("%Y-%m-%d")
    dates = [x for x in re.findall(r"(20\d\d-\d\d-\d\d)", html) if x <= today_s]
    date = max(dates) if dates else today_s
    pm = re.search(r'<div class="notion-text[^"]*"[^>]*>([\s\S]*?)</div>', html)
    para_html = pm.group(1) if pm else ""
    para = _clean(para_html)
    kws, seen = [], set()
    for raw in re.findall(r"<code[^>]*>([\s\S]*?)</code>", para_html):
        word = _clean(raw)
        if not word or word in seen:
            continue
        seen.add(word)
        ch = re.search(re.escape(word) + r"\s*\(\s*▲\s*([0-9,]+)\s*%\s*\)", para)
        kws.append({"word": word, "change": ("▲" + ch.group(1) + "%") if ch else "", "source": "카카오스타일"})
    slug = path.rstrip("/").split("/")[-1]
    sigs = [{
        "key": "kakaostyle:" + slug,
        "source": "카카오스타일",
        "date": date,
        "title": title,
        "url": url,
        "desc": para[:130],
    }]
    return sigs, kws[:8]


def _src_kmeme():
    html = _get("https://www.kmeme.co.kr/week")
    lead = re.search(r'class="page-lead"[^>]*>([\s\S]*?)</p>', html)
    lead_t = _clean(lead.group(1)) if lead else ""
    today = _now_kst().strftime("%Y-%m-%d")
    sigs = []
    for block in re.findall(r'<script type="application/ld\+json">([\s\S]*?)</script>', html):
        try:
            data = json.loads(block)
        except Exception:
            continue
        for node in (data if isinstance(data, list) else [data]):
            if not isinstance(node, dict):
                continue
            main = node.get("mainEntity") or {}
            for el in (main.get("itemListElement") or []) if isinstance(main, dict) else []:
                name, url = el.get("name"), el.get("url")
                if not (name and url):
                    continue
                sigs.append({
                    "key": "kmeme:" + url.rstrip("/").split("/")[-1],
                    "source": "케이밈",
                    "date": today,
                    "title": "이번 주 새 밈: " + name,
                    "url": url,
                    "desc": lead_t[:110],
                })
    return sigs[:3], []


_SOURCES = [
    ("careet", "캐릿", _src_careet),
    ("yongdev", "용데브", _src_yongdev),
    ("hypenow", "하입나우", _src_hypenow),
    ("kakaostyle", "카카오스타일", _src_kakaostyle),
    ("kmeme", "케이밈", _src_kmeme),
]


def _collect_live():
    """Read every public source once (in parallel) and return the live block."""
    t0 = time.time()
    sources, signals, keywords = [], [], []
    with ThreadPoolExecutor(max_workers=len(_SOURCES)) as ex:
        futs = {ex.submit(fn): (key, name) for key, name, fn in _SOURCES}
        done, _ = wait(list(futs.keys()), timeout=8)
        for fut in futs:
            key, name = futs[fut]
            if fut not in done:
                sources.append({"key": key, "name": name, "ok": False, "count": 0,
                                "latest_title": "", "latest_date": "", "error": "timeout"})
                continue
            try:
                sigs, kws = fut.result()
                sigs = [s for s in sigs if s.get("title")]
                signals.extend(sigs)
                keywords.extend(kws)
                latest = sigs[0] if sigs else None
                sources.append({
                    "key": key, "name": name, "ok": bool(sigs), "count": len(sigs),
                    "latest_title": latest["title"] if latest else "",
                    "latest_date": latest["date"] if latest else "", "error": "" if sigs else "empty",
                })
            except Exception as e:  # noqa: BLE001
                sources.append({"key": key, "name": name, "ok": False, "count": 0,
                                "latest_title": "", "latest_date": "", "error": str(e)[:90]})
    signals.sort(key=lambda s: (s.get("date") or "", (s.get("key") or "")), reverse=True)
    signals = signals[:12]
    seen = set()
    uniq_kw = []
    for k in keywords:
        if k["word"] in seen:
            continue
        seen.add(k["word"])
        uniq_kw.append(k)
    return {
        "collected_at": _now_kst().isoformat(timespec="seconds"),
        "took_ms": int((time.time() - t0) * 1000),
        "sources": sources,
        "signals": signals,
        "keywords": uniq_kw[:8],
    }


# ---------------------------------------------------------------- snapshot io


def _snapshot_path():
    return os.path.join(DATA_DIR, SNAPSHOT_NAME)


def _write_snapshot(d):
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        path = _snapshot_path()
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False)
        os.replace(tmp, path)
    except Exception:
        pass


def _valid(d):
    return (isinstance(d, dict) and bool(d.get("items"))
            and int(d.get("version") or 0) >= SNAPSHOT_VERSION
            and str(d.get("updated_at") or "") >= str(SEED.get("updated_at") or ""))


def _load():
    """Snapshot from DATA_DIR; (re)seed from SEED when missing or behind SEED."""
    path = _snapshot_path()
    snap = None
    try:
        with open(path, encoding="utf-8") as f:
            snap = json.load(f)
    except Exception:
        snap = None
    if _valid(snap):
        return snap
    d = copy.deepcopy(SEED)
    d.setdefault("refreshed_at", None)
    d.setdefault("live", None)
    if isinstance(snap, dict):
        # keep what the last refresh collected even when the dataset is replaced
        d["refreshed_at"] = snap.get("refreshed_at")
        d["live"] = snap.get("live")
    _write_snapshot(d)
    return d


def _public(d):
    return {
        "ok": True,
        "updated_at": d.get("updated_at", ""),
        "period": d.get("period", ""),
        "version": d.get("version", SNAPSHOT_VERSION),
        "highlights": d.get("highlights", []),
        "items": d.get("items", []),
        "refreshed_at": d.get("refreshed_at"),
        "live": d.get("live"),
    }


# ---------------------------------------------------------------- routes


@app.get("/api/load")
def api_load():
    return jsonify(_public(_load()))


@app.route("/api/refresh", methods=["GET", "POST"])
def api_refresh():
    live = _collect_live()
    now = _now_kst().isoformat(timespec="seconds")
    with _LOCK:
        snap = _load()
        prev = snap.get("live") or {}
        prev_keys = set(prev.get("keys") or [])
        known_urls = {it.get("url") for it in snap.get("items", []) if it.get("url")}
        new_keys = [s["key"] for s in live["signals"]
                    if s["key"] not in prev_keys and s["url"] not in known_urls]
        live["keys"] = [s["key"] for s in live["signals"]]
        live["new_keys"] = new_keys
        live["new_count"] = len(new_keys)
        snap["live"] = live
        snap["refreshed_at"] = now
        _write_snapshot(snap)
        out = _public(snap)
    ok_sources = sum(1 for s in live["sources"] if s["ok"])
    out["new_count"] = live["new_count"]
    out["new_keys"] = new_keys
    out["sources_ok"] = ok_sources
    out["sources_total"] = len(live["sources"])
    out["message"] = ("새 소식 %d건" % len(new_keys)) if ok_sources else "소스 연결 실패"
    out["ok"] = ok_sources > 0
    return jsonify(out)


@app.get("/api/health")
def api_health():
    d = _load()
    return jsonify(ok=True, data_dir=os.path.abspath(DATA_DIR), items=len(d.get("items", [])),
                   version=d.get("version"), updated_at=d.get("updated_at"),
                   refreshed_at=d.get("refreshed_at"))


@app.get("/")
def index():
    """같은 폴더의 index.html을 정적 화면으로 함께 제공한다."""
    return send_from_directory(os.path.dirname(os.path.abspath(__file__)), "index.html")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
