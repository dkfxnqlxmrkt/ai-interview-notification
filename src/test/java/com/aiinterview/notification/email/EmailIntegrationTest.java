package com.aiinterview.notification.email;

import static com.aiinterview.notification.support.TestInfra.DLQ;
import static com.aiinterview.notification.support.TestInfra.REPORT_GENERATED;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.serverError;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.aiinterview.notification.event.EventHeaders;
import com.aiinterview.notification.support.AccountStub;
import com.aiinterview.notification.support.EmailGroup;
import com.aiinterview.notification.support.Mailbox;
import com.aiinterview.notification.support.TestEvents;
import com.aiinterview.notification.support.TestInfra;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

/** 이메일을 켠 Pod 2개 (설계 문서 3-3의 5-1). 메일은 Mailpit이 실제로 받은 것을 센다. */
class EmailIntegrationTest {

    static ConfigurableApplicationContext firstApp;
    static ConfigurableApplicationContext secondApp;
    static JdbcTemplate jdbcTemplate;

    final long userId = TestEvents.newUserId();
    final String email = "user-" + userId + "@example.com";
    final UUID eventId = UUID.randomUUID();

    @BeforeAll
    static void startApps() {
        firstApp = TestInfra.startApp("--APP_NOTIFICATION_EMAIL_ENABLED=true");
        secondApp = TestInfra.startApp("--APP_NOTIFICATION_EMAIL_ENABLED=true");
        jdbcTemplate = firstApp.getBean(JdbcTemplate.class);
        EmailGroup.awaitReady(2);
    }

    @AfterAll
    static void stopApps() {
        firstApp.close();
        secondApp.close();
    }

    @Test
    void 같은_이벤트를_다시_받아도_메일은_한_통이다() throws Exception {
        AccountStub.serveContact(userId, email);
        String event = TestEvents.completed(eventId, userId);

        // 파티션이 다르면 두 인스턴스가 같은 이벤트를 동시에 처리할 수 있다.
        for (int partition = 0; partition < 3; partition++) {
            TestEvents.send(TestInfra.KAFKA, REPORT_GENERATED, partition, userId, event);
        }
        TestEvents.send(REPORT_GENERATED, userId, TestEvents.failed(UUID.randomUUID(), userId));
        awaitCaughtUp();

        assertThat(Mailbox.rawMessages(email)).singleElement().satisfies(message -> {
            assertThat(Mailbox.messageId(message)).isEqualTo("<" + eventId + "@notification.ai-interview>");
            assertThat(message).contains("From: no-reply@ai-interview.localhost");
        });
        assertThat(processedCount()).isEqualTo(1);
        AccountStub.SERVER.verify(getRequestedFor(urlEqualTo(AccountStub.contactPath(userId)))
                .withHeader("X-Trace-Id", equalTo("worker-trace")));
    }

    @Test
    void 연락처_조회가_실패하면_재시도해_한_통을_보낸다() throws Exception {
        String path = AccountStub.contactPath(userId);
        AccountStub.SERVER.stubFor(
                get(path).inScenario(path).willReturn(serverError()).willSetStateTo("recovered"));
        AccountStub.SERVER.stubFor(get(path)
                .inScenario(path)
                .whenScenarioStateIs("recovered")
                .willReturn(okJson(AccountStub.contact(email))));

        TestEvents.send(REPORT_GENERATED, userId, TestEvents.completed(eventId, userId));
        awaitCaughtUp();

        assertThat(Mailbox.rawMessages(email)).hasSize(1);
        AccountStub.SERVER.verify(2, getRequestedFor(urlEqualTo(path)));
        assertThat(TestEvents.read(DLQ, userId)).isEmpty();
    }

    @Test
    void 계정_API가_7초_넘게_실패해도_복구되면_한_통을_보낸다() throws Exception {
        String path = AccountStub.contactPath(userId);
        AccountStub.serveContactStatus(userId, 503, "");

        TestEvents.send(REPORT_GENERATED, userId, TestEvents.completed(eventId, userId));
        // 처음 한 번과 1·2·4초 뒤의 세 번이 모두 실패한 다음 복구한다.
        await().atMost(Duration.ofSeconds(30))
                .until(() -> AccountStub.SERVER
                                .findAll(getRequestedFor(urlEqualTo(path)))
                                .size()
                        >= 4);
        AccountStub.serveContact(userId, email);
        awaitCaughtUp();

        assertThat(TestEvents.read(DLQ, userId)).isEmpty();
        assertThat(Mailbox.rawMessages(email)).hasSize(1);
        assertThat(processedCount()).isEqualTo(1);
    }

    @Test
    void 탈퇴한_회원이면_보내지_않고_끝낸다() throws Exception {
        AccountStub.serveContactStatus(userId, 404, "{\"code\": \"USER_NOT_FOUND\"}");

        TestEvents.send(REPORT_GENERATED, userId, TestEvents.completed(eventId, userId));
        awaitCaughtUp();

        AccountStub.SERVER.verify(1, getRequestedFor(urlEqualTo(AccountStub.contactPath(userId))));
        assertThat(Mailbox.rawMessages(email)).isEmpty();
        assertThat(processedCount()).isEqualTo(1);
        assertThat(TestEvents.read(DLQ, userId)).isEmpty();
    }

    @Test
    void 계속_실패하면_기록을_되돌리고_개인정보_없이_DLQ로_보낸다() {
        // 계약과 다른 응답에 개인정보가 섞여 온 경우. 파싱 오류 메시지에 값이 들어간다.
        AccountStub.serveContactStatus(userId, 200, "{\"email\": {\"value\": \"" + email + "\"}, \"name\": \"홍길동\"}");
        String event = TestEvents.completed(eventId, userId);

        TestEvents.send(REPORT_GENERATED, userId, event);

        await().atMost(Duration.ofSeconds(30))
                .until(() -> !TestEvents.read(DLQ, userId).isEmpty());
        ConsumerRecord<String, String> dead = TestEvents.read(DLQ, userId).getFirst();
        assertThat(dead.value()).isEqualTo(event);
        assertThat(EventHeaders.value(dead.headers(), EventHeaders.RETRY_COUNT)).isEqualTo("3");
        assertThat(EventHeaders.value(dead.headers(), EventHeaders.TRACE_ID)).isEqualTo("worker-trace");
        for (Header header : dead.headers()) {
            assertThat(new String(header.value(), StandardCharsets.UTF_8))
                    .as(header.key())
                    .doesNotContain(email, "홍길동");
        }
        AccountStub.SERVER.verify(4, getRequestedFor(urlEqualTo(AccountStub.contactPath(userId))));
        assertThat(processedCount()).isZero();
    }

    @Test
    void 형식이_잘못된_메시지는_재시도_없이_DLQ로_보낸다() {
        TestEvents.send(REPORT_GENERATED, userId, "{not-json");

        await().atMost(Duration.ofSeconds(10))
                .until(() -> !TestEvents.read(DLQ, userId).isEmpty());
        ConsumerRecord<String, String> dead = TestEvents.read(DLQ, userId).getFirst();
        assertThat(EventHeaders.value(dead.headers(), EventHeaders.RETRY_COUNT)).isEqualTo("0");
    }

    @Test
    void 발송_뒤_커밋이_실패해_다시_보내도_Message_ID가_같다() throws Exception {
        AccountStub.serveContact(userId, email);
        failFirstCommit();
        try {
            TestEvents.send(REPORT_GENERATED, userId, TestEvents.completed(eventId, userId));
            awaitCaughtUp();
        } finally {
            jdbcTemplate.execute("DROP TRIGGER fail_first_commit ON processed_events");
        }

        List<String> messages = Mailbox.rawMessages(email);
        assertThat(messages)
                .hasSize(2)
                .allSatisfy(message -> assertThat(Mailbox.messageId(message))
                        .isEqualTo("<" + eventId + "@notification.ai-interview>"));
        assertThat(processedCount()).isEqualTo(1);
    }

    /** 이 이벤트의 첫 커밋만 DB가 거절하게 한다. 지연 제약 트리거는 커밋할 때 실행되고, 시퀀스는 롤백돼도 값이 남는다. */
    private void failFirstCommit() {
        jdbcTemplate.execute("CREATE SEQUENCE IF NOT EXISTS commit_attempts");
        jdbcTemplate.execute("""
                CREATE OR REPLACE FUNCTION fail_first_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF nextval('commit_attempts') = 1 THEN
                        RAISE EXCEPTION 'simulated commit failure';
                    END IF;
                    RETURN NULL;
                END $$
                """);
        jdbcTemplate.execute("""
                CREATE CONSTRAINT TRIGGER fail_first_commit AFTER INSERT ON processed_events
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.event_id = '%s')
                EXECUTE FUNCTION fail_first_commit()
                """.formatted(eventId));
    }

    /** 보낸 이벤트를 모두 처리하고 offset을 커밋할 때까지 기다린다. 커밋 전에는 메일이 더 갈 수 있다. */
    private static void awaitCaughtUp() {
        await().atMost(Duration.ofSeconds(30)).until(EmailGroup::caughtUp);
    }

    private int processedCount() {
        return jdbcTemplate.queryForObject(
                "SELECT count(*) FROM processed_events WHERE event_id = ? AND consumer_group = 'notification-email'",
                Integer.class,
                eventId);
    }
}
