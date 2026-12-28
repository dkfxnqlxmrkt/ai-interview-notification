package com.aiinterview.notification.sse;

import static com.aiinterview.notification.support.TestInfra.REPORT_GENERATED;
import static com.aiinterview.notification.support.TestInfra.USER_WITHDRAWN;
import static org.assertj.core.api.Assertions.assertThat;

import com.aiinterview.notification.support.Contracts;
import com.aiinterview.notification.support.SseClient;
import com.aiinterview.notification.support.TestEvents;
import com.aiinterview.notification.support.TestInfra;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;

/** Pod 2개(앱 인스턴스 2개)의 화면 알림 (설계 문서 3-2의 2-3, 3-3의 5-1). */
class BroadcastIntegrationTest {

    static ConfigurableApplicationContext firstApp;
    static ConfigurableApplicationContext secondApp;

    final long userId = TestEvents.newUserId();

    @BeforeAll
    static void startApps() {
        firstApp = TestInfra.startApp();
        secondApp = TestInfra.startApp();
        for (ConfigurableApplicationContext app : List.of(firstApp, secondApp)) {
            Awaitility.await()
                    .until(() -> TestInfra.get(TestInfra.uri(app, "/actuator/health/readiness"))
                                    .statusCode()
                            == 200);
        }
    }

    @AfterAll
    static void stopApps() {
        firstApp.close();
        secondApp.close();
    }

    @Test
    void 구독하면_backend와_같은_헤더와_CONNECTED를_보낸다() throws Exception {
        SseClient client = SseClient.connect(firstApp, userId);

        HttpResponse<Stream<String>> response = client.response;
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type"))
                .hasValueSatisfying(type -> assertThat(type).startsWith("text/event-stream"));
        assertThat(response.headers().firstValue("X-Accel-Buffering")).hasValue("no");
        assertThat(response.headers().allValues("Cache-Control").toString()).contains("no-cache");
        assertThat(client.named("CONNECTED")).singleElement().satisfies(event -> {
            assertThat(event.id()).isNull();
            Contracts.valid(Contracts.SSE_CONNECTED, event.data());
        });
    }

    @Test
    void 어느_Pod에_연결돼_있어도_연결마다_한_번씩_받는다() throws Exception {
        List<SseClient> clients = List.of(
                SseClient.connect(firstApp, userId),
                SseClient.connect(firstApp, userId),
                SseClient.connect(secondApp, userId));
        SseClient other = SseClient.connect(secondApp, TestEvents.newUserId());
        UUID completed = UUID.randomUUID();
        UUID failed = UUID.randomUUID();

        TestEvents.send(REPORT_GENERATED, userId, TestEvents.completed(completed, userId));
        TestEvents.send(REPORT_GENERATED, userId, TestEvents.failed(failed, userId));

        for (SseClient client : clients) {
            assertThat(client.awaitNamed("REPORT_FAILED")).singleElement().satisfies(event -> {
                assertThat(event.id()).isEqualTo(failed.toString());
                assertThat(Contracts.valid(Contracts.SSE_REPORT_FAILED, event.data()))
                        .isEqualTo("{\"sessionId\":1024}");
            });
            assertThat(client.named("REPORT_READY")).singleElement().satisfies(event -> {
                assertThat(event.id()).isEqualTo(completed.toString());
                assertThat(Contracts.valid(Contracts.SSE_REPORT_READY, event.data()))
                        .isEqualTo("{\"sessionId\":1024,\"reportId\":305,\"totalScore\":87.5}");
            });
        }
        assertThat(other.named("REPORT_READY")).isEmpty();
        assertThat(other.named("REPORT_FAILED")).isEmpty();
    }

    @Test
    void 탈퇴하면_모든_Pod의_연결을_닫는다() throws Exception {
        SseClient first = SseClient.connect(firstApp, userId);
        SseClient second = SseClient.connect(secondApp, userId);
        SseClient other = SseClient.connect(firstApp, TestEvents.newUserId());

        TestEvents.send(USER_WITHDRAWN, userId, TestEvents.withdrawn(userId));

        first.closed.get(10, TimeUnit.SECONDS);
        second.closed.get(10, TimeUnit.SECONDS);
        assertThat(other.closed).isNotDone();
    }

    @Test
    void 잘못된_메시지_뒤에_온_정상_메시지도_받는다() throws Exception {
        SseClient client = SseClient.connect(firstApp, userId);
        UUID eventId = UUID.randomUUID();
        String valid = TestEvents.completed(eventId, userId);

        // 키가 같아 모두 같은 파티션에 차례로 들어간다.
        TestEvents.send(REPORT_GENERATED, userId, "{not-json");
        TestEvents.send(REPORT_GENERATED, userId, null);
        TestEvents.send(REPORT_GENERATED, userId, valid.replace("COMPLETED", "UNKNOWN"));
        TestEvents.send(REPORT_GENERATED, userId, valid.replace("305", "null"));
        TestEvents.send(REPORT_GENERATED, userId, valid.replace("REPORT_GENERATED", "OTHER"));
        TestEvents.send(REPORT_GENERATED, userId, valid);

        assertThat(client.awaitNamed("REPORT_READY"))
                .extracting(SseClient.Event::id)
                .containsExactly(eventId.toString());
        assertThat(TestEvents.read(TestInfra.DLQ, userId)).isEmpty();
    }

    @Test
    void 종료하면_열린_연결을_바로_닫고_기다리지_않는다() throws Exception {
        ConfigurableApplicationContext app = TestInfra.startApp();
        SseClient client = SseClient.connect(app, userId);

        long start = System.nanoTime();
        app.close();

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        client.closed.get(1, TimeUnit.SECONDS);
    }
}
