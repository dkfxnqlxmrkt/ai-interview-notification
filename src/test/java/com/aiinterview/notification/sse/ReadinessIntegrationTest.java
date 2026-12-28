package com.aiinterview.notification.sse;

import static com.aiinterview.notification.support.TestInfra.REPORT_GENERATED;
import static com.aiinterview.notification.support.TestInfra.USER_WITHDRAWN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.aiinterview.notification.support.SseClient;
import com.aiinterview.notification.support.TestEvents;
import com.aiinterview.notification.support.TestInfra;
import java.time.Duration;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;

/** 화면 알림 Consumer가 시작 위치를 잡아야 Ready가 된다. 토픽이 없는 전용 Kafka를 쓴다. */
class ReadinessIntegrationTest {

    final long userId = TestEvents.newUserId();

    @Test
    void Kafka와_토픽이_늦게_떠도_기다렸다가_Ready가_되고_끊겨도_내리지_않는다() throws Exception {
        try (KafkaContainer kafka = new KafkaContainer(TestInfra.KAFKA_IMAGE)) {
            kafka.start();
            pause(kafka);
            try (ConfigurableApplicationContext app =
                            TestInfra.startApp("--KAFKA_BOOTSTRAP_SERVERS=" + kafka.getBootstrapServers());
                    Admin admin = TestInfra.admin(kafka)) {
                assertThat(readiness(app)).isEqualTo(503);
                assertThat(liveness(app)).isEqualTo(200);

                unpause(kafka);
                TestInfra.createTopics(kafka, 5, REPORT_GENERATED);
                Thread.sleep(Duration.ofSeconds(5));
                assertThat(readiness(app)).as("user.withdrawn 토픽이 아직 없다").isEqualTo(503);
                assertThat(admin.listTopics().names().get()).as("토픽을 만들지 않는다").containsExactly(REPORT_GENERATED);

                TestInfra.createTopics(kafka, 1, USER_WITHDRAWN);
                await().atMost(Duration.ofSeconds(30)).until(() -> readiness(app) == 200);

                // Ready가 된 직후의 메시지도, 파티션 수가 3이 아니어도 받는다.
                SseClient client = SseClient.connect(app, userId);
                UUID first = UUID.randomUUID();
                TestEvents.send(kafka, REPORT_GENERATED, 4, userId, TestEvents.failed(first, userId));
                assertThat(client.awaitNamed("REPORT_FAILED"))
                        .extracting(SseClient.Event::id)
                        .containsExactly(first.toString());

                pause(kafka);
                Thread.sleep(Duration.ofSeconds(5));
                assertThat(readiness(app)).isEqualTo(200);
                unpause(kafka);

                UUID second = UUID.randomUUID();
                TestEvents.send(kafka, REPORT_GENERATED, 0, userId, TestEvents.failed(second, userId));
                await().atMost(Duration.ofSeconds(60))
                        .until(() -> client.named("REPORT_FAILED").size() == 2);

                assertThat(admin.listGroups().all().get())
                        .as("이메일이 꺼져 있으면 Consumer Group이 없다")
                        .isEmpty();
            }
        }
    }

    @Test
    void Kafka_주소를_찾지_못해도_이메일을_켠_앱이_죽지_않고_기다린다() throws Exception {
        try (ConfigurableApplicationContext app = TestInfra.startApp(
                "--KAFKA_BOOTSTRAP_SERVERS=kafka.invalid:9092", "--APP_NOTIFICATION_EMAIL_ENABLED=true")) {
            Thread.sleep(Duration.ofSeconds(3));
            assertThat(readiness(app)).isEqualTo(503);
            assertThat(liveness(app)).isEqualTo(200);
        }
    }

    private static int readiness(ConfigurableApplicationContext app) {
        return TestInfra.get(TestInfra.uri(app, "/actuator/health/readiness")).statusCode();
    }

    private static int liveness(ConfigurableApplicationContext app) {
        return TestInfra.get(TestInfra.uri(app, "/actuator/health/liveness")).statusCode();
    }

    private static void pause(KafkaContainer kafka) {
        DockerClientFactory.instance()
                .client()
                .pauseContainerCmd(kafka.getContainerId())
                .exec();
    }

    private static void unpause(KafkaContainer kafka) {
        DockerClientFactory.instance()
                .client()
                .unpauseContainerCmd(kafka.getContainerId())
                .exec();
    }
}
