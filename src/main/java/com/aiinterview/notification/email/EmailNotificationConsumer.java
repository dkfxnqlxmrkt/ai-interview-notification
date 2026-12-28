package com.aiinterview.notification.email;

import com.aiinterview.notification.event.EventParser;
import com.aiinterview.notification.event.KafkaTopics;
import com.aiinterview.notification.event.ReportGeneratedEvent;
import com.aiinterview.notification.event.ReportGeneratedEvent.Status;
import com.aiinterview.notification.sse.BroadcastConsumer;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.stereotype.Component;

/**
 * 리포트 완료 메일용 {@code report.generated} Consumer (설계 문서 3-3의 5-1). 이메일이 꺼져 있으면 만들지 않으므로 Consumer Group도
 * 생기지 않는다.
 */
@Component
@ConditionalOnBooleanProperty("app.notification.email.enabled")
@RequiredArgsConstructor
class EmailNotificationConsumer {

    /** {@code processed_events.consumer_group}에도 이 값을 쓴다. */
    static final String GROUP = "notification-email";

    private final EventParser eventParser;
    private final EmailNotificationService service;
    private final KafkaListenerEndpointRegistry listeners;

    /**
     * Kafka 주소를 찾지 못하면 리스너 시작이 실패해 앱이 죽는다. 그래서 자동으로 시작하지 않고, {@link BroadcastConsumer}가 Kafka에 붙은 뒤에
     * 시작한다.
     */
    @EventListener(BroadcastConsumer.Positioned.class)
    void start() {
        listeners.getListenerContainer(GROUP).start();
    }

    // 한 건씩 가져온다. 종료할 때 컨테이너는 가져온 메시지를 모두 처리하고 offset을 커밋한 뒤 멈추므로, 한 건이어야 종료 대기 시간 안에 끝난다.
    @KafkaListener(
            id = GROUP,
            topics = KafkaTopics.REPORT_GENERATED,
            autoStartup = "false",
            properties = "max.poll.records=1")
    void consume(String message) {
        ReportGeneratedEvent event = eventParser.reportGenerated(message);
        if (event.status() == Status.COMPLETED) {
            service.notifyReportReady(event);
        }
    }
}
