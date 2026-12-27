# 🛒 Commerce Trend Monitor — 커머스 랭킹 · 1020 메타 트렌드 모니터

커머스 뷰티 카테고리 MD의 실무 관점에서 만든 **인터랙티브 트렌드 모니터링 웹 앱 2종**을 모은 포트폴리오 레포지토리입니다.
6개 이커머스 몰의 뷰티 랭킹을 한 화면에서 비교하는 **뷰티 MD 인사이트**와,
공개 소스 5곳을 실시간으로 확인하는 **1020 메타 유행 트렌드**를 포함합니다.

![뷰티 MD 인사이트 — 데스크톱](docs/screenshots/beauty-report-desktop.png)

| 앱 | 설명 | 형태 |
| :--- | :--- | :--- |
| [뷰티 MD 인사이트](#-1-뷰티-md-인사이트-beauty-best-report) | 6대 몰 뷰티 랭킹 · 기획 구성 · MD 인사이트 (Vol.17) | 단일 HTML (정적) |
| [1020 메타 유행 트렌드](#-2-1020-메타-유행-트렌드-meta-trend-radar) | 공개 소스 5곳 모니터링 + 29건 큐레이션 카드 | HTML + Python(Flask) 백엔드 |

---

## 📸 스크린샷

실제 브라우저(Chromium, 데스크톱 1440×900 · 모바일 390×844)로 렌더링했습니다. 콘솔 에러 없음.

| 뷰티 MD 인사이트 (모바일) | 몰별 베스트 5 — G마켓 탭 |
| :---: | :---: |
| ![뷰티 MD 인사이트 모바일](docs/screenshots/beauty-report-mobile.png) | ![G마켓 베스트 5](docs/screenshots/beauty-report-gmarket.png) |

| 1020 메타 유행 트렌드 (데스크톱) | 트렌드 카드 상세 (MD·커머스 인사이트 포함) | 1020 메타 유행 트렌드 (모바일) |
| :---: | :---: | :---: |
| ![1020 메타 유행 트렌드](docs/screenshots/meta-trend-desktop.png) | ![트렌드 상세](docs/screenshots/meta-trend-detail.png) | ![트렌드 모바일](docs/screenshots/meta-trend-mobile.png) |

---

## 💼 Why Commerce & Expected Impact — 왜 커머스 플랫폼이 이걸 해야 하나

### 왜 MD가 직접 만드는 모니터인가

* **의사결정의 출발점은 "어느 몰에서 무엇이 왜 팔리는가"** — 랭킹 · 기획 구성 · 신규 진입 브랜드는 매일 바뀌는데, 6개 몰을 사람이 같은 시각에 손으로 훑는 비용이 큽니다.
* **숫자보다 구조가 보이는 비교** — 평균 판매가 · 할인율 같은 단일 수치보다, 같은 시각의 몰별 TOP 5를 나란히 놓았을 때 **브랜드 구성 · 기획 형태 · 신규 브랜드 침투**가 보입니다.
* **트렌드는 상품보다 먼저 움직인다** — 1020 메타 유행(밈 · 검색어 · 콘텐츠 포맷)은 기획전 · 상품 소싱 · 광고 소재의 원료. 상품 랭킹만 보고 있으면 이미 늦습니다.
* **루틴을 자동화하면 사람은 판단에 집중** — 수집 · 정리 · 스냅샷을 도구가 맡고, MD는 "그래서 뭘 할 것인가"에 시간을 씁니다.

### 기대효과 (Expected Impact)

| 레버 | 내용 | 연결 지표 |
| :--- | :--- | :--- |
| **의사결정 속도** | 경쟁 몰의 신상품 · 프로모션 · 기획 변화를 같은 날 포착해 소싱 · 기획전 타이밍을 앞당김 | 스냅샷 주기 · 변동 감지 건수 |
| **기획 인사이트** | 몰별 강세 브랜드 · 기획 구성 비교로 자사 카테고리 기획과 MD 제안의 근거를 만듦 | 리포트 채택 · 기획 반영 |
| **트렌드 선행** | 메타 유행 신호를 상품 · 콘텐츠 기획으로 연결해 신규 카테고리 · 신상품 발굴 | 신규 브랜드 발굴 · 트렌드 항목 반영 |
| **운영 효율 · 재현성** | 수작업 리서치를 재현 가능한 파이프라인으로 바꿔 개인 역량을 조직 자산으로 | 리서치 소요 시간 · 갱신 성공률 |
| **체류 · 재방문 (사내 도구)** | 아침마다 열어 보는 대시보드가 되어 팀의 데일리 루틴에 붙음 | 일간 열람 · 재방문 |

> 스냅샷은 기준 시점의 공개 화면을 정리한 참고 자료이며, 효과 수치는 실측 전까지 가정하지 않습니다.

---

## 💄 1. 뷰티 MD 인사이트 (`beauty-best-report/`)

`beauty-best-report/index.html` — 빌드·서버 없이 브라우저에서 바로 열리는 단일 HTML 리포트입니다.

* **대상 몰:** 11번가 · G마켓 · 무신사 · 지그재그 · 에이블리 · 올리브영 (6대 몰)
* **카테고리:** 뷰티 전체 · 선케어 · 남성화장품 · 스킨케어 · 메이크업 · 클렌징 · 헤어바디
* **핵심 내용**
  * 몰별 베스트 TOP 5 랭킹 (상품명, 가격·할인율, 배송·리뷰 등 표기, 상품 링크)
  * 몰별 강세 브랜드 & 기획 구성 비교 (MALL SHELF)
  * MD 관점의 인사이트 뷰 (Vol.17 · 스냅샷 기준 시각 표기)
* **특징:** 탭 전환형 단일 페이지, 외부 라이브러리 없음, 빌드 불필요.

> 스냅샷은 **2026.12.25 (금) 10:00 기준** 데이터입니다. 가격·순위는 수시로 변동합니다.

### 실행

```bash
# 방법 1: 브라우저에서 파일 직접 열기
open beauty-best-report/index.html

# 방법 2: 로컬 서버로 열기
python -m http.server 8000
# → http://localhost:8000/beauty-best-report/
```

---

## 📡 2. 1020 메타 유행 트렌드 (`meta-trend-radar/`)

`meta-trend-radar/` — 1020 세대의 메타 유행을 29건 큐레이션 카드와 실시간 소스 신호로 보여주는 웹 앱입니다.

* **큐레이션 데이터셋:** 29개 트렌드 항목(카테고리·날짜·요약·MD 액션·출처·원문 링크), 핵심 하이라이트 3건 — `app.py`의 `SEED`(v4, 2026-12-25 기준)
* **실시간 새로고침 (`/api/refresh`)** — 공개 소스 5곳을 지금 다시 읽어
  `실시간 소스 새 소식(signals)`과 `급상승 검색어(keywords)`를 수집, 새로 등장한 신호는 `new_keys`로 표시
  * 캐릿 · 용데브 · 하입나우 · 카카오스타일 주간 검색어 리포트 · 케이밈
* **주요 API**
  * `GET /` — 화면(`index.html`) 제공
  * `GET /api/load` — 오늘 기준 데이터셋과 마지막 새로고침 상태
  * `GET|POST /api/refresh` — 실시간 소스 재수집 및 스냅샷 갱신
  * `GET /api/health` — 상태 확인
* **저장:** `DATA_DIR`(기본 `./`)의 `meta_trends.json` 스냅샷에 새로고침 결과를 기록

### 실행

```bash
cd meta-trend-radar
pip install -r requirements.txt
python app.py
# → http://localhost:8000/
```

또는 Flask CLI:

```bash
cd meta-trend-radar
flask --app app run --port 8000
```

> `index.html`은 큐레이션 데이터가 내장된 정적 프리뷰로도 열리며, 서버와 함께 띄우면 **업데이트 버튼**이
> `/api/refresh`를 호출해 실시간 소스를 확인합니다. 서버 없이 열면 업데이트 버튼만 동작하지 않습니다.

---

## 🧱 아키텍처 & 동작 흐름

```mermaid
flowchart LR
    subgraph SRC["Public sources"]
        S1["Mall best pages<br/>6 malls × 7 categories"]
        S2["1020 trend sources ×5<br/>public web pages"]
    end

    subgraph BUILD["Snapshot build (offline, periodic)"]
        B1["Collect & normalize<br/>rank · price · review · planning type"]
        B2["MD insight notes<br/>curated JSON"]
    end

    subgraph APP["Static front-end — no build"]
        F1["beauty-best-report/index.html<br/>category tabs × mall tabs"]
        F2["meta-trend-radar/index.html<br/>category filters · bookmarks · detail modal"]
    end

    subgraph SERVER["Flask API — meta-trend-radar/app.py"]
        API1["GET /api/load"]
        API2["GET|POST /api/refresh"]
        DB[("meta_trends.json snapshot")]
    end

    S1 --> B1 --> F1
    S2 --> B2 --> F2
    F2 --> API1 --> DB
    F2 --> API2 --> DB
    API2 --> S2
```

| 구성 | 역할 | 기술 |
| :--- | :--- | :--- |
| **뷰티 MD 인사이트** | 몰 × 카테고리 랭킹·기획 구성·MD 인사이트를 탭 전환으로 탐색하는 단일 HTML 리포트 | HTML · CSS · Vanilla JS (외부 라이브러리 0) |
| **1020 메타 트렌드 (화면)** | 29건 큐레이션 카드, 카테고리 필터, 북마크, 상세 모달, 실시간 신호 표시 | HTML · CSS · Vanilla JS |
| **1020 메타 트렌드 (서버)** | 공개 소스 5곳 재수집, 스냅샷 저장, `/api/*` 제공 | Python 3 · Flask · requests |
| **데이터** | JSON 스냅샷 파일 (`meta_trends.json`) · 공개 웹 소스 HTML 파싱 | 정적 JSON |

---

## 🛠 Tech Stack

| 구분 | 사용 기술 |
| :--- | :--- |
| 화면 | HTML5 · CSS3 · Vanilla JavaScript (단일 파일, 외부 프레임워크 없음) |
| 백엔드 | Python 3 · Flask · requests |
| 데이터 | JSON 스냅샷 파일 · 공개 웹 소스 수집(HTML 파싱) |

## 📌 Notes & Disclaimer

* 본 레포지토리는 커머스·뷰티 카테고리 MD 업무에서 쓰는 **모니터링 도구를 포트폴리오용으로 정리한 것**입니다.
* 랭킹·가격·트렌드 수치는 기준 시점의 공개 화면을 바탕으로 한 참고 자료이며, 거래·구매의 근거로 사용할 수 없습니다.
* 외부 소스의 화면 구조가 바뀌면 수집 로직(`app.py`의 소스별 파서)을 갱신해야 합니다.
* 각 상품·기사·이미지의 권리는 원 권리자에게 있으며, 원문 링크를 함께 제공합니다.
