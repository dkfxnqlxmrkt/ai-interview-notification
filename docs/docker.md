# 컨테이너 이미지 빌드·실행

`Dockerfile`(레포 루트)로 알림 서비스 이미지를 만든다. 구성은 backend와 같다: `eclipse-temurin:25-jdk`에서 `bootJar`를 만들어 레이어로 풀고, `eclipse-temurin:25-jre`에서 비루트 `app`(uid 10001)으로 실행한다. 컨테이너 포트는 8080이다.

- 이미지 빌드에서는 테스트를 돌리지 않는다. 테스트는 `./gradlew build`에서 돌린다.
- `.dockerignore`는 허용 목록이다. `.env*`·`build/`·`.git`·`src/test/`는 빌드 컨텍스트에 들어가지 않는다.
- 프로필 없이 실행한다. 로그는 JSON(설계 문서 4-2 형식)이다. `local` 프로필은 `localhost` 고정이라 컨테이너에서 쓰지 않는다.

```bash
docker build -t ai-interview-notification:local .
```

`develop`에 병합하면 CI의 `image` job이 `ghcr.io/dkfxnqlxmrkt/ai-interview-notification`에 `develop`·`develop-<git sha>` 태그로 올린다.

## 환경변수

뜻이 같은 값은 backend와 이름이 같다. 다만 `DB_*`는 이 서비스 전용 DB의 값이다. backend의 값을 그대로 넣지 않는다.

| 이름 | 뜻 | 필수 | 기본값 | 비밀 |
| --- | --- | --- | --- | --- |
| `DB_HOST` | PostgreSQL 주소 | | `localhost` | |
| `DB_PORT` | PostgreSQL 포트 | | `5432` | |
| `DB_NAME` | 이 서비스 전용 DB | | `ai_interview_notification` | |
| `DB_USER` | 전용 DB의 소유자 계정 | | `ai_interview_notification` | |
| `DB_PASSWORD` | 위 계정의 비밀번호 | ✓ | | ✓ |
| `KAFKA_BOOTSTRAP_SERVERS` | 브로커 주소 | ✓ | | |
| `ACCOUNT_BASE_URL` | 계정 서비스(`ai-interview-account`) 주소(예: `http://account:8080`). JWKS(`/.well-known/jwks.json`)와 연락처(`/internal/v1/users/{userId}/contact`)를 여기서 받는다 | ✓ | | |
| `CORS_ALLOWED_ORIGINS` | 프론트엔드 Origin. 쉼표로 구분 | ✓ | | |
| `APP_NOTIFICATION_EMAIL_ENABLED` | 리포트 완료 이메일을 보낼지. 이 서비스만 보낸다(인증 코드 메일은 account가 `MAIL_*`로 보낸다) | | `false` | |
| `MAIL_HOST` | SMTP 주소. 이메일을 켰을 때만 쓴다(아래 `MAIL_*`도 같다) | | `localhost` | |
| `MAIL_PORT` | SMTP 포트 | | `1025` | |
| `MAIL_USERNAME` | SMTP 계정. 있을 때만 인증한다 | | (빈 값) | ✓ |
| `MAIL_PASSWORD` | SMTP 비밀번호 | | (빈 값) | ✓ |
| `MAIL_FROM` | 보내는 사람 주소 | | `no-reply@ai-interview.localhost` | |
| `SERVER_PORT` | HTTP 포트 | | `8080` | |
| `JAVA_TOOL_OPTIONS` | JVM 옵션. 바꾸면 기본값을 통째로 덮어쓴다 | | `-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError` | |

`local` 프로필은 infra `.env`를 backend와 함께 읽으므로 DB 키만 다르다: `NOTIFICATION_DB_NAME`, `NOTIFICATION_DB_USER`, `NOTIFICATION_DB_PASSWORD`(비밀. 없으면 `DB_PASSWORD`). `NOTIFICATION_DB_PASSWORD=`처럼 빈 값으로 두면 빈 비밀번호로 접속하므로, `DB_PASSWORD`를 쓰려면 줄을 지우거나 주석 처리한다.

## 배포할 때 필요한 것

- **DB**: 전용 DB와 계정을 먼저 만든다. 슈퍼유저 권한은 필요 없지만 계정이 DB의 소유자여야 한다. PostgreSQL 15부터는 소유자가 아니면 `public` 스키마에 테이블을 만들지 못해 Flyway가 실패한다. DB에 붙지 못하면 앱이 뜨지 않는다.

  ```sql
  CREATE ROLE ai_interview_notification LOGIN PASSWORD '...';
  CREATE DATABASE ai_interview_notification OWNER ai_interview_notification;
  ```

- **Kafka 토픽**: `user.withdrawn`은 account가, `report.generated`와 `report.generated.dlq`는 backend가 만든다. DLQ의 파티션 수는 원본 토픽과 같아야 한다.
- **메일 재시도**: 계정 API(연결 실패·시간 초과·5xx)나 SMTP 서버에 연결하지 못하는 실패는 1초부터 두 배씩, 최대 1분 간격으로 이벤트가 Kafka에 들어온 때부터 1시간까지 재시도한다. 그 밖의 처리 실패는 1·2·4초 간격으로 3번 재시도한다. 모두 실패하면 `report.generated.dlq`로 옮긴다. 형식 오류는 바로 옮긴다. 간격 상한과 제한 시간은 `application.yml`의 `app.notification.email.retry.max-interval`(3분 이하)·`timeout`이다.
- **probe**: `/actuator/health/liveness`, `/actuator/health/readiness`(인증 없음).
  - readiness는 화면 알림 Consumer가 두 토픽의 시작 위치를 모두 잡아야 UP이 된다. Kafka나 토픽이 없으면 죽지 않고 기다린다. 한 번 UP이 되면 Kafka가 끊겨도 내리지 않는다.
  - 계정 API와 SMTP는 떠 있지 않아도 된다. 계정 API에서 공개키를 받지 못하는 동안 토큰이 있는 요청은 `500 INTERNAL_ERROR`다.
- **Ingress**: SSE라서 응답 버퍼링을 끄고(`X-Accel-Buffering: no`를 보낸다) 유휴 제한을 하트비트 간격 25초보다 길게 둔다.
- **파티션 추가**: 화면 알림 Consumer는 파티션 목록을 기동할 때 한 번만 얻는다. 토픽의 파티션을 늘리면 Pod를 다시 띄운다.
- **키 교체**: 공개키를 5분 동안 캐시하고, 모르는 `kid`가 오면 바로 다시 받는다. 뺀 키는 최대 5분 더 통한다.

### 종료

`SIGTERM`을 받으면 열린 SSE 연결을 바로 닫고, 처리 중인 메일 한 건은 발송·기록·offset 커밋까지 끝낸 뒤 꺼진다. 새 메시지는 가져오지 않는다. 재시도를 기다리는 중이면 바로 멈추고, 그 메시지는 다시 뜬 Pod가 이어서 처리한다(제한 시간은 처음부터 다시 세지 않는다). DB 연결 풀은 그 뒤에 닫힌다.

| 단계 | 최대 시간 | 근거 |
| --- | --- | --- |
| `preStop`(Service에서 빠지기를 기다림. 넣는다면) | 5초 | 권장값 |
| 화면 알림 Consumer 종료 | 2초 | `BroadcastConsumer.stop()` |
| 처리 중인 메일 한 건 | 17초 | 연락처 연결 1 + 응답 3, SMTP 연결 3 + 응답 5 + 쓰기 3, 커밋 여유 2. `spring.lifecycle.timeout-per-shutdown-phase` |
| 진행 중인 HTTP 요청 | 4초 | 가장 오래 걸리는 것이 JWKS 조회(연결 1 + 응답 3) |
| 합계 | 28초 | `terminationGracePeriodSeconds` 30초(k8s 기본값) 안 |

SMTP 응답 제한 5초는 메일 한 통이 아니라 서버 응답 하나마다 적용된다. 여러 응답이 제한 직전까지 늦으면 17초를 넘길 수 있다. 그때는 커밋하지 못한 메시지를 다음 Pod가 다시 처리하고, 이미 나간 메일이 있으면 같은 `Message-ID`(`<eventId@notification.ai-interview>`)로 한 통이 더 간다.

## 실행 예

compose 네트워크(`ai-interview-infra_default`)에 붙이는 예다. 전용 DB와 계정이 있어야 한다.

```bash
docker run --rm --name ai-interview-notification-dev \
  --network ai-interview-infra_default -p 18082:8080 \
  -e DB_HOST=postgres -e DB_PASSWORD \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
  -e ACCOUNT_BASE_URL=http://account:8080 \
  -e CORS_ALLOWED_ORIGINS=http://localhost:5173 \
  ai-interview-notification:local

curl localhost:18082/actuator/health/readiness
```

`-e DB_PASSWORD`는 셸의 환경변수를 그대로 넘긴다. 명령 기록에 비밀번호가 남지 않는다.

## 측정값 (2026-12-28, Docker 29.10, 임시 PostgreSQL·Kafka 컨테이너, 연결된 사용자 없음)

| 항목 | 값 |
| --- | --- |
| 이미지 크기 | 580MB |
| 첫 빌드 시간 | 약 2분 34초(Gradle 캐시 없음) |
| 기동 시간: `docker run` → readiness UP | 3.5~4.3초(4회) |
| Ready 5초 뒤 메모리(`docker stats`) | 제한 없음: 314~318MiB / `--memory=512m`: 217MiB(이메일을 켜면 222MiB) |
| 종료 시간: `docker stop` | 0.9~1.1초(4회, 처리 중인 메일 없음) |
