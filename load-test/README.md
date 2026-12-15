# TokenGate Load Test (`load-test`)

k6 부하 테스트 스크립트(`scripts/`) 및 Phase별 측정 결과 리포트(`results/`)를 보관한다.

## 시딩된 API Key 규약 (총 1,002개, `V2__seed_api_keys.sql` 기준)
- **Hot Keys (2개):** `tg_bench_hot_01`, `tg_bench_hot_02`
- **일반 분산 Keys (998개):** `tg_bench_user_0001` ~ `tg_bench_user_0998`
- **엣지 검증 Keys (2개):** `tg_bench_low_quota` (429 검증), `tg_bench_zero_credit` (402 검증)
