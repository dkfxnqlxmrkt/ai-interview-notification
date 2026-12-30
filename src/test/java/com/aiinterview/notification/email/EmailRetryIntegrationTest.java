package com.aiinterview.notification.email;

import static com.aiinterview.notification.support.TestInfra.DLQ;
import static com.aiinterview.notification.support.TestInfra.REPORT_GENERATED;
import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import com.aiinterview.notification.event.EventHeaders;
import com.aiinterview.notification.support.AccountStub;
import com.aiinterview.notification.support.EmailGroup;
import com.aiinterview.notification.support.TestEvents;
import com.aiinterview.notification.support.TestInfra;
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.http.Fault;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.web.client.RestClient;

/** 기다리면 풀리는 실패의 구분과 재시도 제한 시간. 제한 시간을 3초로 줄인 앱을 쓴다. */
class EmailRetryIntegrationTest {

    static final Duration TIMEOUT = Duration.ofSeconds(3);

    static ConfigurableApplicationContext app;

    final long userId = TestEvents.newUserId();

    @BeforeAll
    static void startApp() {
        app = TestInfra.startApp(
                "--APP_NOTIFICATION_EMAIL_ENABLED=true",
                "--app.notification.email.retry.max-interval=1s",
                "--app.notification.email.retry.timeout=" + TIMEOUT.toSeconds() + "s");
        EmailGroup.awaitReady(1);
    }

    @AfterAll
    static void stopApp() {
        app.close();
    }

    @Test
    void 제한_시간이_지나면_DLQ로_보낸다() {
        AccountStub.serveContactStatus(userId, 503, "");

        TestEvents.send(REPORT_GENERATED, userId, TestEvents.completed(UUID.randomUUID(), userId));

        ConsumerRecord<String, String> dead = awaitDeadLetter();
        ConsumerRecord<String, String> original =
                TestEvents.read(REPORT_GENERATED, userId).getFirst();
        assertThat(retryCount(dead)).isPositive();
        assertThat(requests()).isEqualTo(retryCount(dead) + 1);
        AccountStub.SERVER.findAll(getRequestedFor(urlEqualTo(AccountStub.contactPath(userId)))).stream()
                .mapToLong(request -> request.getLoggedDate().getTime())
                .max()
                .ifPresent(last -> assertThat(last - original.timestamp())
                        .as("마지막 시도는 제한 시각에 한다")
                        .isGreaterThanOrEqualTo(TIMEOUT.toMillis()));
    }

    @Test
    void 제한_시각이_이미_지난_메시지도_한_번은_처리한다() {
        AccountStub.serveContactStatus(userId, 503, "");

        TestEvents.sendAt(
                Instant.now().minus(Duration.ofHours(2)),
                REPORT_GENERATED,
                userId,
                TestEvents.completed(UUID.randomUUID(), userId));

        assertThat(retryCount(awaitDeadLetter())).isZero();
        assertThat(requests()).isEqualTo(1);
    }

    static Stream<Arguments> accountResponses() {
        return Stream.of(
                Arguments.of("5xx", aResponse().withStatus(500), TemporaryEmailException.class),
                Arguments.of(
                        "연결 끊김", aResponse().withFault(Fault.CONNECTION_RESET_BY_PEER), TemporaryEmailException.class),
                Arguments.of("응답 시간 초과", okJson("{}").withFixedDelay(4_000), TemporaryEmailException.class),
                Arguments.of(
                        "본문 시간 초과",
                        okJson("{\"email\": \"a@example.com\"}").withChunkedDribbleDelay(5, 10_000),
                        TemporaryEmailException.class),
                Arguments.of("4xx", aResponse().withStatus(400), EmailNotificationException.class),
                Arguments.of("계약과 다른 응답", okJson("{\"email\": {}}"), EmailNotificationException.class),
                Arguments.of("잘린 JSON", okJson("{\"email\": "), EmailNotificationException.class));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("accountResponses")
    void 계정_API_실패를_구분한다(String name, ResponseDefinitionBuilder response, Class<?> expected) {
        AccountStub.SERVER.stubFor(get(AccountStub.contactPath(userId)).willReturn(response));

        assertThat(catchThrowable(() -> app.getBean(AccountClient.class).findContact(userId)))
                .isInstanceOf(expected);
    }

    @Test
    void 계정_API에_연결하지_못하면_일시적_실패다() {
        AccountClient unreachable = new AccountClient(app.getBean(RestClient.Builder.class), "http://localhost:1");

        assertThatThrownBy(() -> unreachable.findContact(userId)).isInstanceOf(TemporaryEmailException.class);
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 181})
    void 간격_상한은_0보다_크고_3분_이하여야_한다(long seconds) {
        assertThatThrownBy(() -> new EmailRetryProperties(Duration.ofSeconds(seconds), Duration.ofHours(1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private ConsumerRecord<String, String> awaitDeadLetter() {
        await().atMost(Duration.ofSeconds(30))
                .until(() -> !TestEvents.read(DLQ, userId).isEmpty());
        return TestEvents.read(DLQ, userId).getFirst();
    }

    private int requests() {
        return AccountStub.SERVER
                .findAll(getRequestedFor(urlEqualTo(AccountStub.contactPath(userId))))
                .size();
    }

    private static int retryCount(ConsumerRecord<?, ?> record) {
        return Integer.parseInt(EventHeaders.value(record.headers(), EventHeaders.RETRY_COUNT));
    }
}
