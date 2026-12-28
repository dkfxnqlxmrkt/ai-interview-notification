# ai-interview-notification

AI 모의 면접 시스템의 알림 서비스. Kafka 이벤트를 받아 화면(SSE)과 이메일로 알린다.

- `GET /api/v1/notifications/subscribe`: 리포트 완료·실패를 SSE로 알린다.
- 리포트가 완성되면 이메일을 보낸다(기본 꺼짐).

실행·검증 명령은 [CLAUDE.md](CLAUDE.md), 이미지와 환경변수는 [docs/docker.md](docs/docker.md), Git 규칙은 [CONTRIBUTING.md](CONTRIBUTING.md)를 본다.
