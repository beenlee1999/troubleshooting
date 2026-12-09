`WORK CASE · LINUX · CONTAINER RUNTIME · ETCD`

# 비정상 종료 후 클러스터 전체 정지: 깨진 범위를 특정하고 재설치 없는 복구 경로를 찾다

**이남형** · 기술지원 엔지니어 · 2026.11.25 · CentOS 7 · XFS · CRI-O · etcd · Kafka · Kubernetes

서버가 비정상 종료된 뒤 파일시스템 복구(`xfs_repair`)를 거치면서 **CRI-O 메타데이터, etcd WAL, Kafka checkpoint가 동시에 깨져** 단일 마스터 Kubernetes 클러스터 전체가 기동되지 않았습니다. etcd 백업이 없어 OS·솔루션 재설치까지 검토되던 상황이었습니다. 저는 **손상 범위를 하나씩 특정**했고, etcd db **복사본으로 복원을 먼저 시험**해 재설치 없이 복구할 수 있다는 근거를 제시했습니다. 유관부서가 그 방식으로 복구를 진행했고, 결과가 시험 복원과 일치하는지 검증했습니다.

| 3곳 동시 손상 | 15,785개 | 복사본 시험 | 재설치 없음 |
|----|----|----|----|
| CRI-O · etcd WAL · Kafka checkpoint | lost+found 파일 중 원본 layers.json 발견 | 원본 무변경으로 etcd 복원 가능성 입증 | OS·솔루션 재설치 없이 클러스터 복구 |

## 01. 상황

|  |  |
|----|----|
| 환경 | CentOS 7(커널 3.10), XFS, 단일 노드 Kubernetes(kubespray), CRI-O, etcd 3.5, Kafka/Zookeeper, Redis Sentinel, OpenEBS hostpath |
| 증상 | 복구 모드로 재부팅한 뒤 kubelet·CRI-O는 떠 있지만 kube-apiserver 파드가 만들어지지 않고, `crictl images`조차 실패 |
| 영향 | 고객사 그룹웨어 서비스 전체 중단(단일 마스터). etcd 백업이 없어 재설치까지 검토됨 |
| 내 역할 | **원인 분석, 복구 방향 제시, 유관부서 작업 추적·검증** (CRI-O 저장소 교체, etcd 실제 복원, Kafka PVC 재생성은 유관부서가 수행) |

## 02. 진단 과정: 의존 순서대로 하나씩

### Step 1. 컨테이너 런타임: 설정 문제가 아니라 메타데이터 유실

kubelet 로그의 모든 파드 생성이 `layer not known`으로 실패. CRI-O(containers/storage)는 레이어·이미지·컨테이너 정보를 JSON 세 개로 관리하는데, 그중 **`overlay-layers/layers.json`만 없었음**. 컨테이너 정보 파일은 07:51에 마지막으로 수정되어 있었음

> ➜ 메타데이터 파일 자체가 없으므로 CRI-O 재시작으로는 해결 불가

### Step 2. 파일은 왜 사라졌나: xfs_repair와 lost+found

담당자가 "리페어 모드로 재부팅했다"고 해서 `/lost+found`를 확인. inode 번호를 이름으로 한 파일이 15,785개. **layers.json에만 있는 키로 검색**해 원본을 찾음(07:51, 약 3MB, 끝부분이 NUL로 채워짐)

    ls /lost+found | wc -l                               # 15785
    grep -l '"compressed-diff-digest"' /lost+found/*     # layers.json에만 있는 키로 원본 식별

> ➜ 07:5x 비정상 종료 → xfs_repair가 디렉터리 항목이 끊긴 파일을 lost+found로 옮김. 메타데이터만 맞추고 내용은 보장하지 않는다는 점이 이후 판단의 기준이 됨

### Step 3. 런타임 복구 후 etcd 기동 실패: WAL 체크섬 불일치

CRI-O 저장소 교체(기존 저장소는 보존) 뒤 컨테이너는 떴지만 etcd가 곧바로 종료: `walpb: crc mismatch`. 처음에 etcd 디렉터리를 **파일 크기만 보고** 정상으로 판단했던 것이 잘못이었음을 확인하고 바로 정정함

> ➜ WAL(변경 기록)은 깨짐. 남은 문제는 db 파일(bbolt)이 살아 있는지

### Step 4. db 파일만으로 복원 가능한가: 복사본으로 시험 (원본 무변경)

db 파일을 임시 위치로 **복사**해 검사하자 버킷 해시 계산이 실패. 해시 검사를 건너뛰는 옵션으로 **별도 시험 디렉터리에** 복원해 보니 성공(member/snap, member/wal 새로 생성)

    etcdctl snapshot status <db 복사본>                       # Error: cannot get hash of bucket
    etcdctl snapshot restore <db 복사본> --skip-hash-check --data-dir <시험 디렉터리>   # 성공

> ➜ **"WAL은 깨졌지만 db는 읽힌다 → 재설치 없이 db 기준으로 복원 가능"**이라는 근거를 확보해 복구 방향으로 제시

### Step 5. 클러스터 기동 후 Kafka만 반복 종료: 파일 내용 엉킴

`all log dirs have failed`, `MalformedInputException`. checkpoint 파일 두 개를 `od -c`로 열어 보니 Kafka 형식이 아니라 **전혀 다른 파일의 내용**이 들어 있었음

> ➜ xfs_repair 과정에서 inode가 재사용되며 이름과 내용이 엉킨 것으로 판단. 같은 원인이 ES·DB·메일 데이터에도 영향을 줬을 수 있어 점검 항목으로 남김

## 03. 복구 (역할 구분)

| 작업 | 수행 | 내용 |
|----|----|----|
| CRI-O 저장소 교체 | 유관부서 | 기존 저장소를 보존용 이름으로 옮기고 빈 저장소로 재기동, 이미지 재수신 |
| etcd 복원 | 유관부서 | 기존 데이터 디렉터리를 보존하고, db 기준 snapshot restore 결과물로 교체. **복원된 구조와 snap 파일 크기가 내 시험 복원 결과와 일치함을 검증** |
| Kafka 복구 | 유관부서 | 데이터 PVC 삭제·재생성으로 빈 데이터 기동(Cluster ID 유지) |
| Redis 확인 | 본인 | 인증 서비스 CrashLoopBackOff를 확인해 Sentinel master 지정·Redis 기동은 정상이고, 이미지 재수신과 의존 서비스 기동 중의 일시 오류임을 판단 |
| 작업 추적 | 본인 | 같은 서버에서 다른 담당자가 한 작업을 `ps` 폴링, auditd, bash history, 파일 mtime으로 역추적해 작업 순서를 재구성 |

## 04. 결과

- **OS·솔루션 재설치 없이** CRI-O·etcd·Redis·Kafka를 정상 기동해 클러스터를 복구했습니다.
- 남은 확인 사항을 정리해 공유했습니다: ES·DB·메일 데이터 무결성(inode 엉킴 영향 가능), lost+found의 애플리케이션 파일, Kafka 초기화로 인한 장애 시간대 이벤트 누락 가능성, 비정상 종료 원인

#### 기술적으로 배운 것

- `xfs_repair`는 **메타데이터 정합성만** 맞춤. 끊긴 파일은 lost+found로 가고, inode 재사용으로 "이름은 맞는데 내용이 다른 파일"이 생길 수 있음
- etcd는 WAL과 db(bbolt)로 나뉨. WAL이 깨져도 db가 읽히면 `snapshot restore --skip-hash-check`로 살릴 수 있음. **복원은 반드시 복사본으로, 별도 디렉터리에서 먼저 시험**
- CRI-O는 layers.json 하나만 없어도 런타임 전체가 멈춤

#### 재발 방지와 원칙

- 단일 마스터 환경은 **etcd 정기 스냅샷을 외부 디스크로 백업**하도록 권고
- 장애 판단은 **"크기만 확인"과 "실제로 열어서 검증"을 구분**해서 보고
- 장애 중 만든 백업은 복구가 확정될 때까지 삭제하지 않음
- 유관부서 작업 시 실행 명령 기록(공유 세션, 작업 로그)을 사전에 요청

고객사명, 경로, 사내 제품명은 일반화했습니다.
