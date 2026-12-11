# Báo cáo Day 25: SRE cho dịch vụ LLM

Họ tên: Do Phuong Nam · MSSV: 2A202603621 · Máy đo (CPU, số lõi, OS, Python): Intel Core i7-9750H @ 2.60 GHz, 6 lõi / 12 luồng, Windows 11 Home 10.0.26300, Python 3.14.6 (`meta.python` trong `results/*.json`)

Mọi số liệu dẫn kèm đường dẫn tệp trong `results/`. Kết quả cuối sinh bằng `py lab.py all` với `policy_sha256 = 432abef1…` và `alerts_sha256 = 9b70dd12…`. Mốc starter nằm trong `results/before/` (`py lab.py chaos|fairness|ramp|burn --out results/before`). Các lượt đo trung gian sau từng hook nằm trong `results/steps/<bước>/`.

## Phần A: SLI, SLO và baseline

**A1.** SLI latency là **TTFT**: thời gian từ lúc gateway nhận request đến token đầu tiên (`ttft_ms` trong log; tính cả hàng đợi, retry, backoff). SLO là p95 ≤ 800 ms. SLI availability là **tỉ lệ request trả 200** trên tổng request hợp lệ. SLO là 99% trong 30 ngày (`submission/slo.json`, giữ nguyên `ttft_p95_ms=800`, `availability=0.99`). Không gộp TTFT với TPOT vì hai số này do hai cơ chế khác nhau quyết định và tối ưu theo hai hướng ngược nhau. TTFT do **hàng đợi và admission** quyết định: chờ decode slot, retry, backoff. Ở baseline TTFT p50 là 133,5 ms, nhưng trong `results/before/ramp.csv` p95 lên tới 5370 ms ở bậc 28 req/s khi hàng đợi phình. TPOT do **tốc độ decode của model** quyết định và gần như không đổi theo tải: p50 8,87 ms, p95 9,07 ms (`results/baseline.json`). Gộp thành một "latency" (ví dụ `total_ms` ≈ TTFT + 31·TPOT ≈ 416 ms) che mất nguyên nhân: một request trả lời dài sẽ trông "chậm" dù người dùng thấy chữ ngay, còn một request kẹt hàng đợi lại bị pha loãng. Với streaming, người dùng cảm nhận TTFT. TPOT nên theo dõi riêng như một SLI phụ về chất lượng phục vụ.

**A2.** Dùng vài dòng Python đọc `results/baseline.requests.jsonl`: 137 request, 137 status 200. Sắp xếp `ttft_ms` rồi lấy phần tử chỉ số `int(0.95·137) = 130` được **p95 = 217,1 ms, khớp đúng** `results/baseline.json` (`ttft_ms.p95 = 217.1`). p50 (133,5) và p99 (269,1) cũng khớp. Harness dùng `pct()` trong `vlab/gateway.py`: `s[min(n-1, int(q·n))]`, tức không nội suy. Với n = 137 cách này trùng với nearest-rank (`ceil(0.95·n) − 1 = 130`). Nếu dùng nội suy tuyến tính (`statistics.quantiles(method="inclusive")`) thì được 201,3 ms, lệch khoảng 16 ms. Phần lệch này đến từ định nghĩa percentile chứ không phải từ dữ liệu, và với mẫu nhỏ thì đuôi chỉ do vài điểm quyết định. Baseline đạt SLO: `success_rate = 1.0`, `good_rate = 1.0`, `meets_slo = true`.

**A3.** Budget = (1 − 0,99) × 30 ngày × 1440 phút = **432 phút** được phép "xấu" trong 30 ngày. Ở 300 req/phút: 300 × 43 200 phút = 12 960 000 request/30 ngày, nhân 1% = **129 600 request lỗi** (tương đương 432 phút × 300 req/phút). Mỗi ngày đều thì là 14,4 phút hoặc 4 320 request lỗi.

## Phần B: Resilience dưới chaos

**B1.** Bảng trước/sau theo từng hook (success / p95 TTFT ms / amplification). Mỗi dòng là một lượt `lab.py chaos` sau đúng một thay đổi.

| Thay đổi | errors: success / p95 / amp | outage: success / p95 / amp | ratelimit: success / p95 / amp |
|---|---|---|---|
| starter (`results/before/chaos.json`) | 0,768 / 168,2 / 1,00 | 0,000 / – / 1,00 | 0,852 / 183,9 / 1,00 |
| + `is_retryable` {500,502,503,504}, `backoff_delay` full jitter, `max_attempts=3` (`results/steps/1-retry/`) | 1,000 / 239,2 / 1,29 | 0,000 / – / **3,00** | 0,852 / 203,2 / 1,00 |
| + `CircuitBreaker` (5 lỗi liên tiếp, `reset_s=2`) (`results/steps/2-breaker/`) | 1,000 / 247,5 / 1,29 | 0,000 / – / 0,26 | 0,852 / 197,8 / 1,00 |
| + `fallback_model="fallback-small"` (`results/steps/3-fallback/`) | 1,000 / 213,5 / 1,29 | **1,000** / 174,1 / 1,30 | 0,852 / 170,8 / 1,11 |
| thử nghiệm: retry cả 429 theo `retry-after` (`results/steps/4-retry429/`, **đã bỏ**) | 1,000 / 228,6 / 1,29 | 1,000 / 176,9 / 1,26 | 0,938 / **3109,4** / 1,48 |
| **bản cuối** (B + C, `results/chaos.json`) | **1,000 / 235,2 / 1,29** | **1,000 / 168,9 / 1,30** | 0,852 / 176,9 / 1,11 |

Cơ chế từng bước:
- **Retry.** `errors` từ 0,768 lên 1,0 vì xác suất 3 lần 503 liên tiếp là 0,2³ = 0,8%. Đổi lại amplification là 89 call / 69 request = 1,29 (≈ 1 + 0,2 + 0,04) và p95 tăng khoảng 70 ms do backoff. Ở `outage`, retry không cứu được gì mà còn nhân ba tải lên model đã chết (207 call / 69 request).
- **Breaker.** Sau 5 lỗi liên tiếp breaker mở. Trong lúc mở, `allow()` trả False nên gateway không gọi `main-large`. Mỗi `reset_s` chỉ có một probe được qua (half-open). Kết quả: 18 call cho 69 request (x0,26). Breaker làm request thất bại nhanh, nhưng một mình nó chưa cứu được availability.
- **Fallback.** Khi breaker mở, request đi thẳng sang `fallback-small` (12 slot, TTFT gốc 50 ms): `outage` đạt 1,0 với `fallback_share = 1.0`. Phân rã 90 call: 69 call fallback và 21 call vào `main-large` (5 để mở breaker, phần còn lại là probe half-open × tối đa 3 attempt).
- Bản cuối đạt mục tiêu: `errors.success_rate = 1.0 ≥ 0,97`, `outage.success_rate = 1.0 ≥ 0,95`, amplification 1,29 / 1,30 ≤ 1,6. Đánh đổi của fallback: trong outage toàn bộ câu trả lời là từ model nhỏ, chất lượng thấp hơn. `fallback_share` phải được theo dõi như một tín hiệu "đang degrade".

**B2.** Chỉ retry **500, 502, 503, 504**: đây là lỗi tạm thời phía server (quá tải, sập stream, timeout), nên lần gọi sau có xác suất thành công độc lập (B1: 0,768 → 1,0). Không retry 4xx: **400** (body/model sai) và **401/403** (key sai hoặc bị thu hồi) cho kết quả y hệt ở mọi lần thử. Retry chúng chỉ nhân tải lên provider, cộng backoff vào TTFT của chính request đó, và khiến breaker đếm "lỗi" của client thành lỗi của model, có thể mở breaker và chuyển *mọi* tenant sang fallback chỉ vì một client gửi sai. 401 bị retry còn trông như brute-force key. **429** là tín hiệu "gửi ít lại" chứ không phải lỗi tạm thời ngẫu nhiên, nên tôi quyết định không retry (xem B3). Backoff là full jitter `U(0, min(0,25 s, 0,05·2^(n−1)))`: 2 retry cộng tối đa 0,05 + 0,10 s, nên request đã retry vẫn nằm trong 800 ms. Nếu có `retry-after` thì `backoff_delay` tôn trọng nó, vì retry sớm hơn chỉ ăn thêm 429.

**B3.** Ở `ratelimit` provider trả 429 với `retry-after` ≥ 1 s (`max(1, round(wait))` trong `vlab/provider.py`). Hai lựa chọn đều đã đo:
- **Retry 429 theo `retry-after`** (`results/steps/4-retry429/chaos.json`): `success_rate` 0,852 → **0,938**, nhưng p95 TTFT 170,8 → **3109,4 ms** và `good_rate` **giảm** 0,852 → 0,827. Mỗi request được "cứu" đã chờ ≥ 1 s nên vẫn trượt SLO TTFT. Amplification là 1,48 (120 call / 81 request) vì retry tranh nhau cùng một bucket ITPM đang cạn. Breaker cũng đếm 429 là lỗi (gateway chỉ truyền `success: bool`), nên mở rồi đẩy request sang fallback (5,3%), nơi lại gặp 429 vì ITPM tính theo key chứ không theo model.
- **Không retry 429, fail nhanh** (bản cuối): success 0,852 nhưng p95 TTFT 176,9 ms, `good_rate` 0,852 cao hơn, amplification 1,11.

Tôi chọn **không retry 429**. SLO tính trên cả latency, nên "thành công sau 3 s" không phải request tốt. Retry đúng lúc quota đã cạn chỉ dồn tải. Fail nhanh trả quyết định về cho client (hiển thị "thử lại sau" hoặc xếp hàng phía batch). Cái giá là 12/81 request bị 429, tức đốt budget availability. Cách sửa đúng là sửa nguồn: xin tăng ITPM, chia key theo tenant, giảm prompt, hoặc giới hạn theo token ở gateway (C3). Một hạn chế còn lại: sau 429 ở `main-large`, gateway vẫn thử fallback cùng key và cũng nhận 429 (90 − 81 = 9 call thừa, amp 1,11). Policy hiện tại không chặn được việc này qua các hook có sẵn.

## Phần C: Công bằng giữa tenant và load shedding

**C1.** Capacity provider: thời gian phục vụ trung bình ở tải thấp là `total_ms` ≈ 415,8 ms (trung bình trên `results/baseline.requests.jsonl`; TTFT ≈ 140 ms + 31 × TPOT 8,9 ms). Vậy `main-large` phục vụ được khoảng 6 / 0,416 ≈ **14,4 req/s**. Đo thực tế ở `results/ramp.csv` được max goodput 16,67 req/s (xem D2). Ràng buộc chọn tham số:
- **`tenant_rate_per_s = 9`.** Phải lớn hơn tải hợp lệ cao nhất của một tenant: shop gửi 8 req/s ở baseline/chaos. Nhưng một tenant không được chiếm trọn capacity: 9 + 5 (shop) = 14 ≈ capacity, và mọi phần vượt do `max_inflight` cắt.
- **`tenant_burst = 18`** (≈ 2 s tải): đủ hấp thụ burst Poisson của 8 req/s.
- **`max_inflight = 14`.** Theo Little, để TTFT ≤ 800 ms thì hàng đợi trước slot tối đa khoảng (0,8 − 0,16) s × 14,4 req/s ≈ 9 request; cộng thêm request đang decode nên chọn 6 + 8 = 14.

Số đo dẫn đến lựa chọn này:

| cấu hình (rate / burst) | `baseline.success_rate` | `fairness.shop.good_rate` | nguồn |
|---|---|---|---|
| 6 / 12 | 0,715 (shop bị chính bucket của mình 429) | 0,972 | `results/steps/5-c-r6-b12-i14/` + lượt `all` đầu tiên |
| 9 / 12 | 0,985 (2 × 429, < 0,99) | 0,972 | `results/steps/6-c-r9-b12/` |
| 10 / 20 | 1,0 | 0,917 (sát ngưỡng) | `results/steps/6-c-r10-b20/` |
| **9 / 18** (chọn) | **1,0** | **0,944** | `results/baseline.json`, `results/fairness.json` |

Cấu hình 6/12 cho fairness tốt nhất nhưng làm hỏng baseline: lỗi của chính tôi chỉ lộ ra khi chạy `all`, vì các bước B chạy trước khi có bucket. Kết luận: không thể chọn rate chỉ từ một kịch bản.

**C2.** Kịch bản `noisy` 30 req/s + `shop` 5 req/s, trong khi capacity khoảng 15 req/s:

| | shop good / p95 TTFT | noisy good | toàn hệ thống: request tốt | status |
|---|---|---|---|---|
| starter (`results/before/fairness.json`) | 0,111 / 10 000,8 ms | 0,049 (≈ 15 request tốt) | 19 / 341 | 200: 294, 504: 19, 429: 28 |
| bản cuối (`results/fairness.json`) | **0,944 / 392,7 ms** | 0,325 (99 request tốt) | **133 / 341** | 200: 133, 429: 198, 503: 10 |

Với starter, mọi request được nhận rồi xếp vào hàng đợi chung của 6 slot. Lượng đến 35 req/s so với khả năng phục vụ khoảng 15 req/s làm hàng đợi tăng khoảng 20 req/s. Request của shop chờ sau hàng trăm request của noisy, nên TTFT p95 chạm timeout 10 s. Gần như *mọi* request đều "thành công" (`success` 0,86) nhưng chỉ 19 request tốt: capacity bị đốt vào việc phục vụ request đã trễ, và người dùng đã bỏ đi. Fail nhanh (429 ở bucket, 503 khi `inflight ≥ 14`) giữ hàng đợi ngắn. Phần capacity còn lại phục vụ request *còn kịp* SLO, nên tổng request tốt tăng 7 lần (19 → 133). Ngay cả noisy cũng được nhiều request tốt hơn (15 → 99). Client nhận 503 sau vài ms có thể retry ở nơi khác hoặc báo lỗi rõ ràng, tốt hơn là treo 10 s rồi nhận 504.

**C3.** Token bucket hiện tại nằm trong bộ nhớ của một process. Với **3 replica gateway** sau load balancer, mỗi replica có bucket riêng nên tenant thực tế được 3 × 9 = 27 req/s và burst 54, gấp ba hạn mức. Nếu LB phân phối lệch thì giới hạn còn không ổn định: một tenant bị 429 ở replica A trong khi replica B còn token. Thêm hoặc bớt replica làm đổi hạn mức ngầm. Bản production cần:
1. **Bucket tập trung** trên Redis với script **Lua** làm "refill theo thời gian + kiểm tra + trừ" trong một lệnh nguyên tử (tránh race GET/SET giữa các replica). Dùng thời gian của Redis (`TIME`) thay cho đồng hồ từng máy, key có TTL. Khi Redis lỗi cần chế độ dự phòng: fail-open có giới hạn cục bộ bằng rate/N.
2. **Giới hạn theo token chứ không chỉ theo request.** Provider tính ITPM theo input token (kịch bản `ratelimit`), và chi phí/slot phụ thuộc output token. Một request 8k-token nặng gấp trăm lần request 72-token. Cần bucket theo input token (trừ theo ước lượng prompt) và output token (trừ trước theo `max_tokens`, hoàn lại phần chưa dùng), cùng với quota theo tenant/tháng.
3. Hạn mức theo hạng tenant (shop/bank ưu tiên hơn batch), trả `retry-after` cho client, và đo `429 tenant_rate_limit` theo tenant trên dashboard.

## Phần D: Capacity, đầu gối, Little's law

**D1.** Goodput (req/s) theo offered load. Nguồn: `results/before/ramp.csv` (starter) và `results/ramp.csv` (bản cuối).

| offered (req/s) | 4 | 8 | 12 | 16 | 20 | 24 | 28 |
|---|---|---|---|---|---|---|---|
| starter goodput | 3,50 | 6,33 | 11,83 | **14,17** | 6,67 | 6,83 | 3,17 |
| starter p95 TTFT (ms) | 168 | 214 | 420 | 920 | 1705 | 3300 | 5370 |
| bản cuối goodput | 3,50 | 6,33 | 11,83 | 16,33 | 16,33 | 16,17 | **16,67** |
| bản cuối p95 TTFT (ms) | 167 | 197 | 421 | 639 | 718 | 755 | 750 |

- **Starter:** đầu gối nằm giữa 12 và 16 req/s. `first_step_below_slo_rps = 16`, `max_goodput_rps = 14.17` (`results/before/ramp_meta.json`). Qua đầu gối, goodput **sụp** (14,17 → 3,17 ở 28 req/s) dù `success_rate` vẫn là 1,0: hàng đợi không giới hạn làm mọi request trễ.
- **Bản cuối:** đầu gối vẫn ở 16 req/s (`first_step_below_slo_rps = 16`), vì đó là giới hạn vật lý của 6 slot và policy không tạo thêm capacity. Nhưng goodput **đi ngang** ở khoảng 16,3–16,7 req/s thay vì sụp, và p95 TTFT ≤ 755 ms ở mọi bậc. Phần vượt bị shed (503) hoặc 429, nên `good_rate` giảm (0,565 ở 28 req/s) trong khi request được nhận vẫn tốt. `max_goodput_rps = 16.67`. Ở bậc 28 req/s, goodput 16,67 = **100% max** (≥ 80%). Điểm yếu: p95 ở bậc 24 là 755 ms và p99 là 1018 ms, sát ngưỡng. Muốn thêm biên an toàn có thể hạ `max_inflight` xuống 12, đổi lại shed nhiều hơn.

**D2.** Little: `L = λ·W`.
- **Lý thuyết.** Mỗi slot bị giữ trong khoảng TTFT gốc + decode ≈ 0,12 + 31 × 0,0089 ≈ 0,40 s (TPOT đo được 8,87 ms, `results/baseline.json`). Với S = 6 slot thì λ_max = S / W ≈ 6 / 0,40 ≈ **15 req/s**; nếu dùng `total_ms` trung bình 415,8 ms thì ≈ 14,4 req/s. Lab ghi "capacity ~15 req/s".
- **So với đo được.** `max_goodput_rps = 16.67` cao hơn khoảng 10%. Nguyên nhân là cách đo của harness: goodput = số request tốt / 6 s, nhưng request đến trong 6 s vẫn tiếp tục được phục vụ sau giây thứ 6 (drain khoảng 0,8 s). 15 req/s × 6,8 s ≈ 102 request so với khoảng 100 request tốt đo được (16,67 × 6), nên khớp.
- **Kiểm Little phía gateway ở bậc 28.** Gateway giữ L ≈ `max_inflight` = 14 request. λ được nhận ≈ 16,67 req/s. W = TTFT p50 0,549 s + decode ≈ 0,275 s ≈ 0,82 s. λ·W ≈ 16,67 × 0,82 ≈ **13,7 ≈ 14 = L**: hệ thống bão hoà đúng ở mức trần inflight. Trong đó khoảng 6 đang decode và khoảng 8 đang chờ slot.
- **Ở starter.** Không có trần, L tăng theo thời gian (λ 28 > μ 15), nên W tăng không giới hạn và p95 lên 5370 ms.

**D3.** 60 req/s trong SLO, giả định cùng hình dạng request (72 input token, 32 output token, `results/baseline.requests.jsonl`) và chỉ dùng `main-large`:
- **Provider.** Số slot bận trung bình = λ·W = 60 × 0,40 ≈ 24 slot, tức tối thiểu 4 replica (6 slot mỗi replica) nếu chạy 100%. Nhưng ở 100% thì hàng đợi làm vỡ TTFT (bậc 16 req/s ≈ 107% capacity đã có p95 639 ms). Nhắm mức dùng ≤ 70%, tức khoảng 10,5 req/s/replica như bậc 12 req/s (p95 421 ms): 60 / 10,5 ≈ 5,7, **6 replica**. Cộng N+1 để chịu mất một replica hoặc một vùng: **7 replica provider (42 slot)**.
- **Gateway.** L ở gateway = 60 × (TTFT ≈ 0,25 + decode 0,28) ≈ 32 request đồng thời. Mỗi replica gateway giới hạn 14 inflight (gắn với 6 slot provider), nên tối thiểu 3 replica, **4 replica gateway** với N+1. Gateway chủ yếu chờ I/O nên CPU không phải nút thắt (trên máy đo, một process phục vụ được cả bậc 28 req/s). Khi có nhiều replica phải dùng bucket Redis (C3) và đặt `max_inflight` theo replica = tổng / số replica.
- **Giả định ẩn.** ITPM 60 000/key: 60 req/s × 72 token × 60 = 259 200 token/phút. Nếu 3 tenant chia đều thì mỗi key cần 86 400 > 60 000, tức sẽ bị 429 như kịch bản `ratelimit`. Cần xin tăng quota hoặc chia key trước khi scale. Fallback (`fallback-small`, 12 slot, W ≈ 0,05 + 31 × 0,004 ≈ 0,17 s → khoảng 70 req/s/replica) có thể đỡ tải đột biến nhưng làm giảm chất lượng.

## Phần E: Cảnh báo, runbook, postmortem

**E1.** Burn rate b nghĩa là tiêu budget nhanh gấp b lần mức "đều trong 30 ngày". Phần budget bị tiêu trong cửa sổ dài w là `b × w / (30 × 1440)`. Mỗi rule chỉ bắn khi **cả** cửa sổ dài lẫn cửa sổ ngắn (≈ 1/12 cửa sổ dài) đều vượt b (`submission/alerts.json`):

| rule | severity | cửa sổ dài / ngắn | burn | % budget trong cửa sổ dài | ý nghĩa | kết quả (`results/alerts.json`) |
|---|---|---|---|---|---|---|
| `page-fast` | page | 60 / 5 phút | 14,4 | 14,4 × 60 / 43 200 = **2%** | với tốc độ này budget 30 ngày cạn sau 50 h | page `fast_burn` sau **34 phút** |
| `page-slow` | page | 360 / 30 phút | 6 | 6 × 360 / 43 200 = **5%** | cạn sau 5 ngày | page `slow_burn` sau **273 phút** |
| `ticket-chronic` | ticket | 4320 / 360 phút | 1 | 1 × 4320 / 43 200 = **10%** | tiêu đúng bằng hoặc nhanh hơn tốc độ cho phép | ticket `chronic` sau **2200 phút** (~36,7 h), không page |

`summary`: `fast_burn_paged: true`, `slow_burn_paged: true`, `chronic_ticketed: true`, `chronic_paged: false`, `blip_paged: false`, `noise_pages: 0`.

Vì sao đúng:
- `blip` (30% lỗi trong 3 phút, burn 30) chỉ đẩy cửa sổ 60 phút lên 30 × 3 / 60 ≈ 1,5 < 14,4, nên cửa sổ dài chặn page vì nhiễu. Blip tiêu 0,29% budget, không đáng đánh thức ai.
- 6 spike 1 phút 5% (burn 5) không vượt cửa sổ 6 h.
- `chronic` (2%, burn 2) không bao giờ vượt 6 hay 14,4, nhưng vượt 1 trên 3 ngày. Nó tiêu 19,1% budget nên cần ticket để sửa trong giờ làm việc, không cần page lúc 3 giờ sáng.
- Độ trễ 34 phút của `page-fast` là toán học: cần 25 × k / 60 > 14,4, tức k ≥ 35 phút sự cố trong cửa sổ.
- Cửa sổ ngắn giúp rule tắt nhanh khi sự cố đã hết.
- So với rule starter `error-rate-5m` (burn 1, 5/5 phút) trong `results/before/alerts.json`: rule đó page cả `blip` và `chronic`, có **5 noise page**, và không tạo ticket nào.

**E2. Runbook: `page-fast` (burn > 14,4 trên cả 1 h và 5 phút).**

*Triệu chứng:* hơn 14,4% số request hỏng trong khoảng 1 giờ. Nếu kéo dài, 2% budget/giờ biến mất và budget tháng cạn sau khoảng 2 ngày.

1. **Xác nhận và nhận page (≤ 5 phút).** Ack page, mở kênh sự cố, đặt Incident Commander (IC). Mở dashboard SLO: burn rate 5 phút/1 h, `success_rate`, TTFT p95, provider calls/request (amplification), `fallback_share`, inflight.
2. **Khoanh vùng bằng log JSON** (`*.requests.jsonl`, mỗi request một dòng):
   - Đếm theo `status` và `reason`:
     - `provider_503` hoặc `provider_504`: provider lỗi hoặc chậm.
     - `breaker_open`: model chính đã bị ngắt.
     - `provider_429`: quota provider (ITPM).
     - `tenant_rate_limit`: một tenant vượt bucket.
     - `shed`: gateway quá tải.
     - `bad_api_key`: client cấu hình sai, không phải sự cố của mình.
   - Tách theo `tenant` (một tenant hay tất cả?) và `model`/`fallback` (lỗi chỉ ở `main-large`?).
   - Xem `attempts` trung bình (retry storm?), `ttft_ms` và `total_ms`.
   - Lấy `correlation_id` của vài request lỗi để tra span: `http.response.status_code`, `gen_ai.request.model` / `gen_ai.response.model`, `app.attempts`.
   - Kiểm tra trang trạng thái của provider.
3. **Giảm thiểu theo thứ tự, mỗi bước chờ 5–10 phút xem burn 5 phút giảm:**
   - a) **Provider/model lỗi** (503/504 ở `main-large`): xác nhận breaker đã mở và fallback đang phục vụ (`fallback_share` tăng). Nếu chưa, bật hoặc ép `fallback_model`, hạ `breaker_failure_threshold`. Thông báo rằng chất lượng trả lời đang degrade.
   - b) **Retry storm** (amplification > 1,6): giảm `max_attempts` xuống 2 hoặc 1.
   - c) **Một tenant ồn** gây shed hoặc TTFT cao: siết `tenant_rate_per_s`/`tenant_burst` của tenant đó, tạm dừng tenant `batch`.
   - d) **429 từ provider** (quota): giảm tải batch, không bật retry 429, liên hệ provider để tăng ITPM hoặc chuyển sang key dự phòng.
   - e) **Deploy/config mới** trong 2 h gần nhất (policy, `alerts.json`, phiên bản model): **rollback** ngay, không debug trên production.
4. **Escalate** khi:
   - sau 30 phút burn 5 phút vẫn > 14,4;
   - `fallback` cũng lỗi;
   - budget tháng tiêu > 10%;
   - sự cố ảnh hưởng tenant `bank`.

   Gọi on-call cấp 2/tech lead, mở ticket với provider, và báo account manager cho khách hàng bị ảnh hưởng.
5. **Truyền thông:** cập nhật kênh sự cố mỗi 15–30 phút (tác động, việc đang làm, mốc tiếp theo). Cập nhật trang trạng thái nếu khách hàng thấy lỗi.
6. **Đóng sự cố** khi burn 5 phút < 1 liên tục 30 phút, `page-fast` đã tự tắt, `success_rate` ≥ 99% và TTFT p95 ≤ 800 ms. Sau đó gỡ dần các biện pháp tạm (tắt ép fallback, nới bucket) và theo dõi thêm 1 h. Ghi lại budget đã tiêu và mở postmortem nếu tiêu > 2% budget.

**E3. Postmortem: sự cố `fast_burn` (không đổ lỗi)**

- **Tóm tắt.** Ngày 6 của cửa sổ replay 30 ngày (phút 7800, tức 10:00 ngày thứ 6), 25% request tới agent CSKH thất bại liên tục trong 60 phút, giờ cao điểm (khoảng 300 req/phút). Rule `page-fast` đã page on-call sau 34 phút.
- **Tác động.** Tiêu **4,66%** error budget 30 ngày (`results/alerts.json` → `incidents.fast_burn.budget_consumed = 0.0466`), khoảng 20 phút trong 432 phút budget. Khoảng 1/4 khách hàng của cả ba tenant nhận lỗi trong 1 h. Không mất dữ liệu.
- **Timeline** (phút tương đối từ lúc bắt đầu):
  - T+0: tỉ lệ lỗi tăng từ 0,1% lên 25%.
  - T+5: cửa sổ 5 phút đã vượt 14,4 nhưng cửa sổ 1 h chưa vượt.
  - T+34: `page-fast` bắn, on-call ack.
  - T+40: log cho thấy `reason = provider_503` ở `main-large`.
  - T+60: tỉ lệ lỗi về 0,1%.
  - T+65: cửa sổ 5 phút dưới ngưỡng, alert tắt.
  - Mốc T+40 trở đi là kịch bản giả định theo runbook. Dữ liệu replay chỉ có tỉ lệ lỗi theo phút.
- **Nguyên nhân gốc (giả định).** Model chính của provider trả 503 cho khoảng 25% request (lỗi phía provider, tương tự kịch bản `errors`), trong khi policy lúc đó chưa có retry và fallback, nên mỗi 503 đi thẳng tới khách hàng. Dữ liệu replay không chứa nguyên nhân, nên đây là giả thuyết cần xác minh với provider.
- **Điều làm tốt.**
  - Rule đa cửa sổ page đúng sự cố mà không page `blip` và 6 spike (`noise_pages = 0`), nên on-call tin cảnh báo.
  - Log JSON có `reason`/`model`/`correlation_id` giúp khoanh vùng nhanh.
- **Điều cần cải thiện.**
  - Page đến sau 34 phút, khi khoảng 57% thời gian sự cố đã qua.
  - Mitigation phụ thuộc thao tác tay.
  - Chưa có dashboard `fallback_share`/amplification.
  - Retry + breaker + fallback đo được trong `results/chaos.json` (`errors`: success 1,0, amp 1,29) lẽ ra đã biến sự cố này thành gần như vô hình với khách hàng.
- **Action item:**

  | # | việc | chủ sở hữu | hạn |
  |---|---|---|---|
  | 1 | Đưa policy retry (500/502/503/504, full jitter) + breaker + fallback vào production; canary trước | Gateway team (Nam) | 1 tuần |
  | 2 | Thêm rule page 30 phút / 2,5 phút ở burn 14,4 để page sớm hơn; kiểm lại bằng `lab.py burn` rằng `blip` vẫn không page | SRE on-call lead | 2 tuần |
  | 3 | Dashboard: burn 5 phút/1 h, `fallback_share`, amplification, `reason` theo tenant | Observability | 2 tuần |
  | 4 | Hợp đồng/SLO với provider và kênh báo sự cố từ provider | Platform PM | 1 tháng |
  | 5 | Game day hằng quý chạy `lab.py chaos` trên staging | SRE team | quý tới |

## Ghi chú dùng AI

**Công cụ:** Claude Code (model Claude Opus 5.5 của Anthropic), chạy trong VS Code trên máy đo ở trên.

**Lưu ý về quy định.** Theo lời tôi, giảng viên đã cho phép dùng AI thực hiện toàn bộ bài lab. Tuy nhiên `RULES.md` của repo vẫn ghi phạm vi hẹp hơn: AI chỉ dùng để giải thích khái niệm, đọc lỗi, gợi ý cách đo, góp ý câu chữ. Tôi không sửa `RULES.md` và khai báo đầy đủ ở đây. Nếu sự cho phép này không được chấp nhận, xin giảng viên xét theo đúng mức dùng AI dưới đây.

**AI đã làm:**
- đọc tài liệu và mã harness (chỉ đọc, không sửa tệp frozen);
- viết code `submission/policy.py` (retry/backoff, `is_retryable`, `CircuitBreaker`, `TokenBucket`, `should_shed`, CONFIG) và `submission/alerts.json`;
- chạy mọi lệnh `py lab.py ...` (gồm các lượt `--out results/before` và `results/steps/*`), tự tính lại p95 từ JSONL;
- chọn tham số dựa trên các lượt đo (kể cả phát hiện cấu hình `tenant_rate_per_s=6` làm hỏng baseline rồi sửa);
- soạn toàn bộ báo cáo này.

**Kiểm chứng:**
- Mọi số trong báo cáo được trích từ `results/` bằng script đọc JSON/CSV; không có số tự đặt.
- Chạy unit check nhỏ cho breaker (closed → open → half-open chỉ một probe → open/closed) và token bucket (50 thread đồng thời chỉ lấy được `burst` token).
- `py lab.py all` chạy lại trên bản cuối; `py -m labkit` để soát hình thức; đối chiếu `FROZEN.sha256`.
- `pytest tests`: 3/5 pass. 2 test (`test_provider_outage_and_rate_limit`, `test_burn_replay_flags_naive_rule`) khẳng định hành vi **của starter** (không fallback, rule ngây thơ page `blip`) nên fail với policy/alerts mới. Cả 5 pass khi chạy với bản starter.

**Phần tôi cần tự xem lại trước khi nộp:**
- tên và MSSV;
- phần nguyên nhân gốc và timeline sau T+34 của postmortem là giả định;
- chủ sở hữu action item.
