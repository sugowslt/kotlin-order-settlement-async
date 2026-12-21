# Async Settlement

주문과 결제 이벤트를 Kafka로 받아 MySQL 정산 원장에 기록하는 Kotlin·Spring Boot 서비스입니다. 중복 소비와 처리 실패가 원장에 어떤 영향을 주는지 확인할 수 있습니다.

`주문 이벤트 API → Kafka → Consumer → MySQL 정산 원장`

[로컬 실행](#실행) · [결제 승인 정산](#결제-승인-정산) · [결제 부분 취소 정산](#결제-부분-취소-정산) · [테스트](#테스트)

| 이벤트 | 원장에 남는 것 |
| --- | --- |
| 주문 생성 | 주문 ID별 정산 기록 |
| 결제 승인 | 거래 금액과 순정산액이 담긴 승인 원장 |
| 부분 취소 | 원 승인과 분리된 취소일의 조정 내역 |

**실패 처리**: 소비에 실패하면 재시도하고, 한도를 넘기면 DLT에 격리합니다. 처리 이력을 확인한 뒤 누락된 ID만 다시 보낼 수 있습니다.

## 핵심 구현

- `POST /api/v1/events/orders`는 Kafka가 주문 이벤트를 받았다고 확인한 뒤 `202 Accepted`로 응답
- Kafka 레코드 키를 `order:{orderId}`로 고정해 같은 주문의 파티션 순서 보장
- `X-Trace-Id` 헤더와 이벤트 `traceId`를 함께 전달해 발행·소비 로그 추적
- Producer 멱등성(`enable.idempotence=true`, `acks=all`) 적용
- `eventId`, `idempotencyKey`, `orderId`에 DB 유니크 제약을 적용해 중복 정산 방지
- 지수 백오프 재시도 후 `order-created.v1-dlt`로 실패 이벤트 격리
- 원본 토픽과 DLT를 각각 3개 파티션으로 구성해 DLT 파티션 보존
- Flyway로 H2 테스트 스키마와 MySQL 실행 스키마 분리 관리

## 기술 스택

- Kotlin, Spring Boot, Spring Kafka
- MySQL 8, JPA/Hibernate, Flyway
- Kafka, Docker Compose
- Gradle, JUnit 5

## 실행

### 1. 로컬 인프라

```bash
docker compose up -d
docker compose ps
```

- MySQL: `localhost:3307`
- Kafka: `localhost:9092`
- Adminer: `http://localhost:18080`
- Kafka UI: `http://localhost:18082`

### 2. 애플리케이션

MySQL을 사용하는 `prod` 프로필에는 다음 환경변수가 필요합니다.

```text
SPRING_PROFILES_ACTIVE=prod
DB_URL=jdbc:mysql://localhost:3307/order_settlement?allowPublicKeyRetrieval=true
DB_USERNAME=app
DB_PASSWORD=app
```

```bash
cd app
./gradlew bootRun
```

- Health: `http://localhost:8080/actuator/health`

## API 확인

주문 이벤트를 발행합니다.

```http
POST /api/v1/events/orders
Content-Type: application/json

{
  "orderId": 1001,
  "userId": 42,
  "amount": 15000.00,
  "currency": "KRW",
  "traceId": "order-trace-1001",
  "idempotencyKey": "order-create-1001",
  "forceFail": false
}
```

| 응답 | 의미 |
| --- | --- |
| `202 PUBLISHED` | Kafka가 발행을 확인했습니다. Consumer가 원장에 기록했는지는 별도로 조회해야 합니다. |
| `400 Bad Request` | 주문 정보가 유효하지 않습니다. 금액은 0.01 이상, 정수부 17자리·소수부 2자리까지 허용합니다. |
| `503 PUBLISH_UNCONFIRMED` | 발행에 실패했거나 제한 시간 안에 Kafka의 응답을 받지 못했습니다. |

기본 대기 시간은 5초(`app.kafka.publish-timeout-ms`)입니다. 시간이 지난 뒤에도 Kafka에 이벤트가 도착할 수 있습니다. `503`을 받으면 먼저 원장을 조회하고, 재시도가 필요하면 `orderId`와 `idempotencyKey`를 포함해 같은 요청을 다시 보냅니다.

주문 ID로 정산 원장을 조회합니다.

```http
GET /api/v1/settlements/1001
```

`forceFail=true`로 발행하면 Consumer 재시도와 DLT 이동을 확인할 수 있습니다.

## 결제 승인 정산

결제 API와 같은 Kafka를 사용하고 `SPRING_PROFILES_ACTIVE=prod,approval-settlement`로 실행하면 `payment-approval-settlement.v1` 이벤트를 소비합니다. 이 프로필의 기본 HTTP 포트는 `8081`입니다. `GET /api/v1/approval-settlements?date=YYYY-MM-DD`로 한국 시간 기준 실제 원장을 조회합니다.

소비자는 주문 정산과 별개인 `approval_settlements`에 결제별 gross·net 금액을 저장합니다. 같은 이벤트가 다시 오면 기존 행을 유지하며, 같은 결제에서 금액이 달라진 이벤트는 `payment-approval-settlement.v1-dlt`로 이동합니다.

```mermaid
flowchart TD
    Kafka["Kafka · payment-approval-settlement.v1"] --> Consumer["승인 정산 Consumer"]
    Consumer --> Valid{"버전·결제 ID·금액 검증"}
    Valid -->|통과| Insert["결제 ID로 원장에 삽입"]
    Valid -->|실패| DLT["payment-approval-settlement.v1-dlt"]
    Insert -->|신규 결제| Ledger[("MySQL 실제 원장")]
    Insert -->|이미 기록됨| Compare{"저장된 이벤트 및 금액과 일치?"}
    Compare -->|일치| Keep["기존 원장 행 유지"]
    Compare -->|불일치| DLT
    Ledger --> API["기준일 실제 원장 조회 API"]
```

2026-12-10 로컬 Kafka 3.7.1과 MySQL 8.0.44에서 정상 승인, 소비 지연, 누락 건 복구, 반복 재처리, 금액 불일치의 DLT 전달을 확인했습니다.

## 결제 부분 취소 정산

취소 조정은 승인과 별도 토픽·원장으로 처리합니다. 서울 시간의 취소 날짜를 기준으로 조회하며, 같은 취소 ID가 재전달돼도 한 번만 반영합니다. 취소가 승인보다 먼저 도착해도 별도 원장에 남습니다.

- 취소 토픽: `payment-cancellation-settlement.v1`
- 날짜별 취소 원장: `GET /api/v1/approval-settlements/adjustments?date=YYYY-MM-DD`
- MySQL 기록 실패와 Kafka DLT 이동, 복구 후 대상 취소만 재처리하는 시나리오를 로컬에서 검증했습니다. [결제 API 저장소](https://github.com/sugowslt/kotlin-payment-core-api)

## 테스트

```bash
cd app
./gradlew test
```

테스트는 H2 MySQL 호환 모드와 별도 Flyway 마이그레이션을 사용하므로 Docker 없이 실행할 수 있습니다.

주문 발행 테스트는 Kafka 응답을 지연시키거나 실패시켜 `202`와 `503`을 구분하는지 확인합니다. 정산 테스트는 금액 범위와 중복 처리, 승인·취소 원장의 날짜 경계를 검증합니다.

### 부하 테스트 주문 ID

여러 워커가 같은 주문 ID를 보내면 서로 다른 요청도 중복으로 처리됩니다. 부하 테스트 스크립트 4개는 워밍업을 포함해 단계마다 주문 ID 범위를 나누고, 각 워커는 동시 실행 수만큼 건너뛰며 ID를 배정합니다.

`-OrderIdBase`로 첫 주문 ID를 지정할 수 있습니다. 예를 들어 시작값이 1001이고 워커가 3개라면 첫 워커는 1001, 1004, 1007을 사용합니다. 시작값을 생략하면 임의로 정합니다. 같은 원장에서 여러 번 실행할 때는 매번 출력되는 범위가 겹치지 않도록 시작값을 지정하거나 별도 원장을 사용하세요.

저장소 루트에서 `pwsh -File scripts/test-benchmark-order-ids.ps1`을 실행하면 실제 요청을 보내지 않고 ID 중복과 범위 초과를 확인할 수 있습니다.

## 구현 과정에서 확인한 문제

- Consumer 예외를 내부에서 삼키면 offset이 커밋되어 재시도가 불가능해지므로 예외를 다시 던지도록 구성했습니다.
- DLT가 원본 파티션을 유지하려면 두 토픽의 파티션 수가 같아야 하므로 토픽 생성 설정과 테스트에서 함께 보장합니다.
- 애플리케이션 조회 후 중복을 판단하는 방식만으로는 동시 소비를 막을 수 없어 DB 유니크 제약을 최종 방어선으로 사용합니다.

## 프로젝트 보기

루트의 `viewer.html`을 브라우저로 열면 주요 흐름과 결과를 한 화면에서 확인할 수 있습니다.
