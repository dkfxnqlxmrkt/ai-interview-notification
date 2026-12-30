package com.aiinterview.notification.email;

import static com.aiinterview.notification.support.TestInfra.DLQ;
import static com.aiinterview.notification.support.TestInfra.REPORT_GENERATED;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import com.aiinterview.notification.NotificationApplication;
import com.aiinterview.notification.support.AccountStub;
import com.aiinterview.notification.support.EmailGroup;
import com.aiinterview.notification.support.Mailbox;
import com.aiinterview.notification.support.TestEvents;
import com.aiinterview.notification.support.TestInfra;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessagePreparator;

/** 메일을 보내는 도중에 종료해도 그 한 건은 발송·기록·offset 커밋까지 끝낸다. 재시도를 기다리는 중이면 바로 멈춘다. */
class EmailShutdownIntegrationTest {

    static final String EMAIL_ENABLED = "--APP_NOTIFICATION_EMAIL_ENABLED=true";

    final CountDownLatch sending = new CountDownLatch(1);

    @Test
    void 발송_중에_종료하면_끝낸_뒤_종료하고_다시_띄워도_한_통이다() throws Exception {
        long userId = TestEvents.newUserId();
        long nextUserId = TestEvents.newUserId();
        AccountStub.serveContact(userId, email(userId));
        AccountStub.serveContact(nextUserId, email(nextUserId));
        ConfigurableApplicationContext app = TestInfra.startApp(slowMailApp(), EMAIL_ENABLED);
        EmailGroup.awaitReady(1);
        UUID eventId = UUID.randomUUID();

        TestEvents.send(TestInfra.KAFKA, REPORT_GENERATED, 0, userId, TestEvents.completed(eventId, userId));
        TestEvents.send(
                TestInfra.KAFKA, REPORT_GENERATED, 0, nextUserId, TestEvents.completed(UUID.randomUUID(), nextUserId));
        assertThat(sending.await(20, TimeUnit.SECONDS)).isTrue();
        assertThat(Mailbox.rawMessages(email(userId))).isEmpty();
        app.close();

        assertThat(Mailbox.rawMessages(email(userId))).hasSize(1);
        assertThat(Mailbox.rawMessages(email(nextUserId)))
                .as("종료를 시작한 뒤에는 다음 메시지를 처리하지 않는다")
                .isEmpty();

        try (ConfigurableApplicationContext restarted = TestInfra.startApp(EMAIL_ENABLED)) {
            EmailGroup.awaitReady(1);
            await().atMost(Duration.ofSeconds(20)).until(EmailGroup::caughtUp);
            assertThat(Mailbox.rawMessages(email(userId))).hasSize(1);
            assertThat(Mailbox.rawMessages(email(nextUserId))).hasSize(1);
            assertThat(restarted
                            .getBean(JdbcTemplate.class)
                            .queryForObject(
                                    "SELECT count(*) FROM processed_events WHERE event_id = ?", Integer.class, eventId))
                    .isEqualTo(1);
        }
    }

    @Test
    void 재시도를_기다리는_중에_종료하면_바로_멈추고_다시_뜬_앱이_이어서_보낸다() {
        long userId = TestEvents.newUserId();
        String path = AccountStub.contactPath(userId);
        AccountStub.serveContactStatus(userId, 503, "");
        ConfigurableApplicationContext app = TestInfra.startApp(EMAIL_ENABLED);
        EmailGroup.awaitReady(1);

        TestEvents.send(REPORT_GENERATED, userId, TestEvents.completed(UUID.randomUUID(), userId));
        // 네 번째 실패 뒤에는 8초를 기다린다.
        await().atMost(Duration.ofSeconds(30))
                .until(() -> AccountStub.SERVER
                                .findAll(getRequestedFor(urlEqualTo(path)))
                                .size()
                        == 4);
        HikariPoolMXBean pool = app.getBean(HikariDataSource.class).getHikariPoolMXBean();
        await().atMost(Duration.ofSeconds(2)).until(() -> pool.getActiveConnections() == 0);
        long closeStarted = System.nanoTime();
        app.close();

        assertThat(Duration.ofNanos(System.nanoTime() - closeStarted))
                .as("남은 대기 시간을 채우지 않고 종료한다")
                .isLessThan(Duration.ofSeconds(5));
        AccountStub.SERVER.verify(4, getRequestedFor(urlEqualTo(path)));

        AccountStub.serveContact(userId, email(userId));
        try (ConfigurableApplicationContext restarted = TestInfra.startApp(EMAIL_ENABLED)) {
            await().atMost(Duration.ofSeconds(30))
                    .until(() -> !Mailbox.rawMessages(email(userId)).isEmpty());
            await().atMost(Duration.ofSeconds(20)).until(EmailGroup::caughtUp);
        }
        assertThat(Mailbox.rawMessages(email(userId))).hasSize(1);
        assertThat(TestEvents.read(DLQ, userId)).isEmpty();
    }

    /** SMTP가 느린 상황. 발송을 시작했다고 알리고 3초 뒤에 실제로 보낸다. */
    private SpringApplicationBuilder slowMailApp() {
        return new SpringApplicationBuilder(NotificationApplication.class)
                .initializers(context -> context.getBeanFactory().addBeanPostProcessor(new BeanPostProcessor() {
                    @Override
                    public Object postProcessAfterInitialization(Object bean, String beanName) {
                        return bean instanceof JavaMailSender sender ? slow(sender) : bean;
                    }
                }));
    }

    private JavaMailSender slow(JavaMailSender sender) {
        JavaMailSender slow = mock(JavaMailSender.class, delegatesTo(sender));
        doAnswer(invocation -> {
                    sending.countDown();
                    Thread.sleep(Duration.ofSeconds(3));
                    sender.send(invocation.<MimeMessagePreparator>getArgument(0));
                    return null;
                })
                .when(slow)
                .send(any(MimeMessagePreparator.class));
        return slow;
    }

    private static String email(long userId) {
        return "user-" + userId + "@example.com";
    }
}
