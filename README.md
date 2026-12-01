# 수강신청 동기화 시뮬레이터

운영체제의 Producer/Consumer 및 Reader/Writer 문제를 실제 대학 수강신청 상황에 적용한 두 개의 독립된 POSIX 스레드 프로그램이다. 각 프로그램을 동기화가 없는 `unsafe` 모드와 동기화를 적용한 `safe` 모드로 실행해 race condition의 발생과 해결을 비교한다.


### 1. 수강신청 접수 큐 - Producer/Consumer

- Producer: 동시에 접속한 학생 클라이언트 5개
- Consumer: 신청을 처리하는 학사 서버 작업자 3개
- Bounded buffer: 용량이 8인 수강신청 요청 큐
- 각 요청에는 요청 ID, 학번, 과목 ID가 들어간다.
- 프로그램은 모든 요청 ID의 처리 여부를 별도로 기록하여 누락, 중복 처리, 큐 덮어쓰기를 자동 진단한다.

`unsafe` 모드는 큐의 `head`, `tail`, 슬롯 상태를 잠금 없이 읽고 쓴다. read와 write 사이에 짧은 `nanosleep()`을 두어 context switching 가능성을 높인다. 여러 Producer가 같은 슬롯에 쓰거나 여러 Consumer가 같은 요청을 읽어 누락·중복이 발생할 수 있다.

`safe` 모드는 다음 동기화 기능을 사용한다.

- `empty_slots` 세마포어: 빈 슬롯 수 관리
- `filled_slots` 세마포어: 처리 가능한 요청 수 관리
- `queue_mutex` 뮤텍스: `head`, `tail`, 큐 슬롯을 임계구역으로 보호

### 2. 수강편람 조회와 좌석 갱신 - Reader/Writer

- Reader: 수강편람에서 잔여 좌석을 반복 조회하는 학생 4명
- Writer: 수강신청을 승인하고 좌석 수를 갱신하는 서버 작업자 6명
- 공유 데이터: 과목별 정원, 현재 신청 인원, 버전, 무결성 checksum
- 세 과목을 대상으로 동시 신청 폭주 상황을 시뮬레이션한다.

`unsafe` 모드는 한 번의 신청 처리를 `현재 인원 읽기 -> 인원 갱신 -> 버전 갱신 -> checksum 갱신`으로 나누고 그 사이에 지연을 넣는다. 그 결과 다음 문제가 관찰될 수 있다.

- 여러 Writer가 같은 좌석 값을 읽고 각자 승인하여, 승인 건수와 최종 좌석 수가 불일치함
- Reader가 갱신 도중의 데이터를 읽어 서로 다른 시점의 값이 섞인 스냅샷을 얻음

`safe` 모드는 과목별 `pthread_rwlock_t`를 사용한다. 여러 Reader의 동시 조회는 허용하지만 Writer의 갱신은 배타적으로 수행한다. Writer가 갱신하는 동안 Reader는 부분적으로 변경된 상태를 볼 수 없다.

## 개발 및 실행 환경

- Linux 또는 WSL
- GCC 또는 Clang
- POSIX Threads, POSIX Semaphores 및 Reader-Writer Locks
- `make`

## 컴파일

Makefile을 사용하는 경우:

```bash
make
```

직접 컴파일하는 경우:

```bash
gcc -std=c11 -O0 -g -Wall -Wextra -Wpedantic producer_consumer.c -o producer_consumer -pthread
gcc -std=c11 -O0 -g -Wall -Wextra -Wpedantic reader_writer.c -o reader_writer -pthread
```

컴파일된 실행 파일을 삭제하는 경우:

```bash
make clean
```

## 실행

```bash
# Producer/Consumer의 동기화 없는 실험만 실행
./producer_consumer --mode unsafe

# Producer/Consumer의 동기화 적용 실험만 실행
./producer_consumer --mode safe

# Reader/Writer의 동기화 없는 실험만 실행
./reader_writer --mode unsafe

# Reader/Writer의 동기화 적용 실험만 실행
./reader_writer --mode safe

# 옵션 도움말
./producer_consumer --help
./reader_writer --help
```

## 출력 항목 해석

Producer/Consumer 출력:

- `generated requests`: 생성하도록 계획된 전체 요청 수
- `processed deliveries`: Consumer가 실제 처리한 총 횟수
- `missing request IDs`: 한 번도 처리되지 않은 요청 ID 수
- `duplicate deliveries`: 두 번 이상 처리된 중복 횟수
- `queue overwrite attempts`: 사용 중인 큐 슬롯을 덮어쓰려고 한 횟수
- `race condition detected`: race condition 발생 여부

Reader/Writer 출력:

- `confirmed`: Writer들이 학생에게 승인했다고 기록한 신청 수
- `final`: 공유 수강편람에 최종 저장된 신청 인원
- `expected`: 초기 인원과 승인 건수를 합친 논리적 예상 인원
- `state/accounting mismatch`: 예상 인원과 실제 최종 인원의 차이
- `inconsistent snapshots`: checksum이 맞지 않아 갱신 도중의 상태로 판정된 Reader 조회 수
- `race condition detected`: race condition 발생 여부



