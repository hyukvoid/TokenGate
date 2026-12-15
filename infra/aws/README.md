# TokenGate Phase 5 AWS 단기 격리 벤치마크 가이드 (`infra/aws`)

로컬 단일 호스트의 자원 경합을 배제하고, Linux 커널 튜닝(`ulimit -n`, `somaxconn` 등) 전후 차이를 실측하기 위한 단기 프로비저닝·삭제 스크립트입니다.

## 1. 구성 사양 (`SPEC.md` 1.5절 기준)
| 노드 | 인스턴스 타입 | 역할 |
| :--- | :---: | :--- |
| `EC2-App` | `c7i.xlarge` (4 vCPU / 8 GB) | `gateway-api` (`-Xms2g -Xmx2g`, `phase5,thread-virtual`), `billing-worker`, `redis`, `kafka` |
| `EC2-Mock` | `c7i.large` (2 vCPU / 4 GB) | `mock-llm` (`:8090`), `mock-llm-backup` (`:8091`) |
| `EC2-LoadGen` | `c7i.xlarge` (4 vCPU / 8 GB) | `k6` 전용 부하 생성기 |
| `RDS MySQL 8.4` | `db.t4g.medium` (Single-AZ) | `tokengate` 원장 DB (백업 비활성화) |

## 2. 실행 절차
```bash
# 1) 프로비저닝
export AWS_REGION=ap-northeast-2
export KEY_NAME=<your-ec2-keypair>
./provision.sh

# 2) (Baseline 측정) OS 기본값 상태에서 EC2-LoadGen에서 k6 JSON Spike & SSE 5,000 VU 실행

# 3) (Tuned 측정) EC2-App, EC2-Mock, EC2-LoadGen에 tune-kernel.sh 적용 후 동일 k6 재실행
scp tune-kernel.sh ubuntu@$APP_IP:~ && ssh ubuntu@$APP_IP "chmod +x tune-kernel.sh && ./tune-kernel.sh"

# 4) 실측 완료 직후 비용 차단 삭제 (필수)
./teardown.sh
```
