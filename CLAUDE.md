# CLAUDE.md

AI 면접 시스템의 알림 서비스 레포지토리. 멀티레포 구성·의존 관계는 워크스페이스 `CLAUDE.md` 참고.

## 기술 스택

- Java 25, Spring Boot 4.2, Gradle 9 (Wrapper 사용)
- Spring Web MVC(`SseEmitter`), Actuator, Lombok, Jackson 3 (`tools.jackson.*`)
- Spring Security 7: JWT Resource Server(RS256, 공개키는 account `GET /.well-known/jwks.json`)
- Kafka(Spring Kafka): `report.generated`·`user.withdrawn` 소비. 발행은 이메일 DLQ뿐이다.
- PostgreSQL(이 서비스 전용 DB), Flyway, `JdbcTemplate`(JPA 없음), Spring Mail

## 검증 명령

커밋·PR 전에 돌린다.

```bash
./gradlew build          # 빌드 + spotlessCheck(포맷 검사) + 테스트. PR 전 필수
./gradlew spotlessCheck  # 포맷 검사만 (Java 변경이 없을 때 등)
./gradlew spotlessApply  # 포맷 고치기
./gradlew test --tests '*ClassName*'   # 단일 테스트
```

- 테스트에는 Docker와 이웃 폴더 `../ai-interview-backend`(계약 폴더 `src/test/resources/contracts`)가 필요하다. 계약 폴더가 다른 곳에 있으면 환경변수 `CONTRACTS_DIR`로 알려 준다. 폴더가 없으면 테스트가 실패한다.
  - Testcontainers가 `pgvector/pgvector:pg17`·`apache/kafka:3.8.0`·`axllent/mailpit:v1.35.1`을 띄운다. account는 WireMock(`support/AccountStub`)이 대신한다.
  - Pod 2개 동작을 확인하려고 `@SpringBootTest` 대신 `support/TestInfra.startApp(...)`으로 앱을 직접 여러 번 띄운다. 설정은 배포할 때와 같은 환경변수 이름으로 넣는다.
  - JWT 서명 키는 테스트 JVM마다 새로 만든다. 테스트용 개인키를 커밋하지 않는다.
  - 토픽·DB·메일함을 테스트끼리 공유하므로 사용자 ID를 매번 다르게 만들고(`TestEvents.newUserId()`), 그 값으로 걸러서 본다.
  - 이메일을 켠 앱은 모두 같은 Consumer Group을 쓴다. 다른 테스트가 메시지를 나눠 갖지 않도록 테스트가 끝나면 닫는다.

### CI (GitHub Actions)

- `.github/workflows/ci.yml`: `develop` 대상 PR과 `develop` push마다 `./gradlew build`를 돌린다. 계약은 backend `develop`에서 받는다. 실패하면 `build/reports/tests`를 artifact `test-reports`로 올린다.
- 체크 이름은 `test`이고 `develop` 브랜치 보호의 필수 체크다. 워크플로에 `paths` 필터를 걸지 않고, job 이름을 바꾸면 브랜치 보호의 필수 체크 이름도 같이 바꾼다.
- `develop` push에서는 `test` 통과 뒤 `image` job이 `ghcr.io/dkfxnqlxmrkt/ai-interview-notification`에 `develop-<git sha>`·`develop` 태그로 올린다(PR에서는 건너뜀).

## 로컬 실행

```bash
./gradlew bootRun --args='--spring.profiles.active=local'   # http://localhost:8082
```

- `ai-interview-infra` compose의 PostgreSQL(`localhost:5432`)·Kafka(`localhost:9092`)가 필요하다. account(`localhost:8080`)는 나중에 떠도 된다.
- DB는 backend와 따로 쓴다. 비밀값은 `../ai-interview-infra/.env`에서 읽고, 키는 `NOTIFICATION_DB_NAME`·`NOTIFICATION_DB_USER`(기본 `ai_interview_notification`), `NOTIFICATION_DB_PASSWORD`(없으면 `DB_PASSWORD`)다. DB와 계정은 infra가 만든다.
- `NOTIFICATION_DB_PASSWORD=`처럼 빈 값으로 두면 빈 비밀번호로 접속한다. `DB_PASSWORD`를 쓰려면 줄을 지우거나 주석 처리한다.
- 두 토픽이 모두 있어야 readiness가 UP이 된다. `user.withdrawn`은 account가, `report.generated`는 backend가 선언한다.
- 리포트 완료 메일은 이 서비스만 보낸다(`APP_NOTIFICATION_EMAIL_ENABLED`, 기본 꺼짐). 인증 코드 메일은 account가 `MAIL_*`로 보낸다.
- 화면은 frontend dev 서버가 `/api/v1/notifications`를 8082로 넘겨 이 서비스에 연결한다.
- 환경변수 전체는 `docs/docker.md`에 있다.

## 프로젝트 구조

- 기본 패키지: `com.aiinterview.notification`
  - `event`: 받는 이벤트의 형식 검사, 토픽·헤더 이름
  - `sse`: 구독 API, 연결 관리(`SseEmitterRegistry`), 화면 알림 Consumer(`BroadcastConsumer`)
  - `email`: 이메일 Consumer와 실패 처리, 연락처 조회, 발송
  - `global/error`·`global/trace`·`global/logging`·`global/security`: 공통 에러 응답, `X-Trace-Id`, JSON 로그, 인증·CORS
- DB 마이그레이션: `src/main/resources/db/migration/V{n}__{설명}.sql`

## 개발 규칙

### 화면 알림과 이메일은 읽는 방식이 다르다

| | 화면(`BroadcastConsumer`) | 이메일(`EmailNotificationConsumer`) |
| --- | --- | --- |
| 읽는 Pod | 모든 Pod | Pod 하나 |
| Consumer Group | 없음. 모든 파티션을 직접 할당하고 커밋하지 않는다 | `notification-email` |
| 실패 | 로그만 남기고 넘어간다 | 기다리면 풀리는 실패는 1시간까지, 나머지는 1·2·4초 재시도 후 `report.generated.dlq` |
| 중복 | 걸러내지 않는다 | `processed_events`로 걸러낸다 |

- 화면 Consumer에 DLQ·재시도를 넣지 않는다. 모든 Pod가 같은 메시지를 읽으므로 Pod 수만큼 쌓인다.
- readiness는 화면 Consumer가 시작 위치를 잡아야 UP이고, 한 번 UP이 되면 Kafka가 끊겨도 내리지 않는다.
- 토픽을 만들지 않는다. `user.withdrawn`은 account가, `report.generated`와 `.dlq`는 backend가 선언한다.

### 이메일

- 처리 기록 → 연락처 조회 → 발송 → 커밋을 한 트랜잭션에서 한다. 순서를 바꾸거나 `@Async`로 빼지 않는다.
- 제한 시간(`spring.http.clients`, `spring.mail.properties`)을 바꾸면 `spring.lifecycle.timeout-per-shutdown-phase`도 맞춘다. 계산은 `application.yml`에 있다.
- 이메일 주소와 이름을 로그, 예외 메시지, DLQ 헤더에 남기지 않는다. 라이브러리 예외 메시지에도 들어 있으므로 원인 예외로 붙이지 않고 `EmailNotificationException`으로 종류만 남긴다.
- 기다리면 풀리는 실패(`TemporaryEmailException`)는 계정 API 연결 실패·시간 초과·5xx와 메일 서버 연결 실패뿐이다. SMTP에 연결된 뒤의 실패는 넣지 않는다. 서버가 메일을 이미 받았을 수 있어 같은 메일이 여러 번 간다.
- 재시도 간격 상한과 제한 시간은 `app.notification.email.retry`에 있다. 기다리는 동안 그 Pod의 다른 메일도 기다린다.

### 계약

- 이벤트·SSE·에러 응답·연락처 응답의 원본은 backend `src/test/resources/contracts/`다. 이 레포에 복사하지 않는다.
- 토큰, 이벤트 형식, 응답은 backend와 같아야 한다. 바꿔야 하면 Confluence 문서 → backend → 이 레포 순서로 한다.

### DB

- 스키마 변경은 새 Flyway 마이그레이션 파일로 추가한다. 이미 적용된 `V*.sql`은 수정하지 않는다.
- backend DB에 접속하지 않는다. 회원 정보는 연락처 API로 받는다.

### 보안

- 비밀값은 커밋하지 않고 `${ENV_VAR}` 형태로 주입한다. 공개 레포다.
- `.env`, `application-secret*.yml` 등 민감 파일을 읽거나 커밋하지 않는다.

## Git 워크플로

Git 규칙은 아래 문서를 따른다. (규칙 원본은 Confluence, 레포 내 요약은 CONTRIBUTING.md — 이 파일에 중복 작성하지 않는다.)

@CONTRIBUTING.md

Claude Code 작업 시 추가 사항:

- 커밋은 `git commit -m`/`-F`로 작성하므로 `.gitmessage.txt` 템플릿이 적용되지 않는다. 위 Commit Convention의 body/footer 형식을 직접 따른다.
- 작업 사이클: `/aic:start AIS-n` → 구현 → `/aic:commit` → `/aic:pr` → `/aic:finish` (공통 플러그인 `aic`)
- Java 파일을 수정하면 PostToolUse 훅이 해당 파일을 Spotless로 자동 포맷한다. 같은 파일을 이어서 수정할 때는 최신 내용을 다시 읽는다.

## 커밋 규칙

- 스테이징 제외: `.env*`(`.env.example` 제외), `application-secret*.yml`, `build/`, `.gradle/`
- 같은 커밋에 둘 것: Flyway 마이그레이션과 그것을 쓰는 코드
- scope: 패키지명(`sse`, `email`, `event`) 또는 영역(`db`, `kafka`, `security`, `claude`, `config`)

## PR 확인 사항

- 리뷰어 주의 항목(`.claude/aic.json`의 `reviewFlags`)에 걸리면 본문 "주요 변경 사항"에 적는다.
  - DB 마이그레이션: 새 파일명과 스키마 변경 요약
  - 설정 파일: 새 환경변수와 기본값, 로컬·운영에 필요한 값. `docs/docker.md` 표도 고친다.
  - SSE API·에러 코드·Kafka 소비: 계약과의 호환성
  - 보안 설정·빌드 의존성: 바뀐 인증·CORS 규칙, 추가·변경한 의존성
- Docker가 실행 중이 아니어서 테스트를 못 돌렸으면 그 사실을 그대로 적는다. 결과를 추측해 적지 않는다.
- 병합 전 `gh pr checks`로 CI 체크 `test` 통과를 확인한다.
- 테스트 항목 형식: "`./gradlew build` 통과 (테스트 n개)". 일부만 돌렸으면 실제로 돌린 명령을 적는다.

## graphify

함수·메서드의 **호출부를 찾을 때** `graphify callers NAME`을 쓴다. 그 밖의 탐색은 grep·파일 읽기를 그대로 쓴다.

- `ambiguous`가 나오면 `Class.method`나 `FILE:NAME`으로 다시 조회한다. 출력에 `rg cross-check skipped`가 있으면 grep으로 다시 확인한다.
- 조회하기 전에 그래프가 없거나(새 worktree 등) 코드가 바뀌었으면 `graphify update .`를 실행한다(AST만, API 비용 없음).
- `graphify-out/`은 커밋하지 않는다(`.gitignore`).
