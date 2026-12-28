-- 이메일 Consumer가 처리한 이벤트. 같은 이벤트로 메일을 두 번 보내지 않게 한다 (설계 문서 3-3의 3장 2번, 5-1)
CREATE TABLE processed_events (
    event_id       UUID         NOT NULL,
    consumer_group VARCHAR(100) NOT NULL,
    processed_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_id, consumer_group)
);
