package com.aiinterview.notification.sse;

import com.aiinterview.notification.event.EventHeaders;
import com.aiinterview.notification.event.EventParser;
import com.aiinterview.notification.event.KafkaTopics;
import com.aiinterview.notification.event.ReportGeneratedEvent;
import com.aiinterview.notification.global.trace.TraceIdFilter;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.MDC;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Component;

/**
 * {@code report.generated}·{@code user.withdrawn}을 읽어 이 Pod에 열린 SSE 연결에 전한다 (설계 문서 3-3의 5-1).
 *
 * <p>사용자가 어느 Pod에 연결돼 있는지 모르므로 모든 Pod가 모든 메시지를 읽어야 한다. 그래서 Consumer Group 없이 모든 파티션을 직접 할당하고 최신
 * 위치부터 읽으며 offset을 커밋하지 않는다. {@code @KafkaListener}를 쓰지 않는 것은 파티션 수를 기동 뒤 브로커에서 얻고, 시작 위치를 실제로 잡은
 * 때를 알아야 하기 때문이다.
 *
 * <p>처리에 실패한 메시지는 로그만 남기고 넘어간다. 모든 Pod가 같은 메시지를 읽으므로 DLQ로 보내면 Pod 수만큼 쌓인다. 놓친 알림은 화면이 다시 연결할 때
 * 세션 상태를 조회해 메운다.
 *
 * <p>readiness 그룹에 {@code broadcastConsumer}로 들어간다. 시작 위치를 잡기 전에는 DOWN이고, 한 번 UP이 되면 Kafka가 끊겨도
 * 내리지 않는다. 내리면 모든 Pod가 한꺼번에 빠져 이미 열린 연결까지 잃는다.
 *
 * <p>shortcut: 파티션 목록은 기동할 때 한 번만 얻는다. 토픽의 파티션을 늘리면 Pod를 다시 띄워야 새 파티션을 읽는다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BroadcastConsumer implements SmartLifecycle, HealthIndicator {

    private static final Duration RETRY_DELAY = Duration.ofSeconds(1);

    private final ConsumerFactory<String, String> consumerFactory;
    private final EventParser eventParser;
    private final SseEmitterRegistry registry;
    private final ApplicationEventPublisher eventPublisher;

    private volatile boolean running;
    private volatile boolean ready;
    private volatile Consumer<String, String> consumer;
    private Thread thread;

    /** 모든 파티션의 시작 위치를 잡았다. Kafka에 연결할 수 있고 토픽이 있다는 뜻이기도 하다. */
    public record Positioned() {}

    /** SSE {@code REPORT_READY} 데이터 */
    record ReportReadyData(Long sessionId, Long reportId, BigDecimal totalScore) {}

    /** SSE {@code REPORT_FAILED} 데이터 */
    record ReportFailedData(Long sessionId) {}

    @Override
    public void start() {
        running = true;
        thread = Thread.ofPlatform().daemon().name("broadcast-consumer").start(this::run);
    }

    @Override
    public void stop() {
        running = false;
        Consumer<String, String> current = consumer;
        if (current != null) {
            current.wakeup();
        }
        try {
            thread.join(Duration.ofSeconds(2));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public Health health() {
        return ready ? Health.up().build() : Health.down().build();
    }

    private void run() {
        while (running) {
            // Kafka 주소를 아직 찾지 못하면 Consumer 생성부터 실패하므로 생성도 다시 시도한다.
            try (Consumer<String, String> created = consumerFactory.createConsumer()) {
                consumer = created;
                assignLatest(created);
                eventPublisher.publishEvent(new Positioned());
                ready = true;
                while (running) {
                    poll(created);
                }
            } catch (WakeupException e) {
                // 종료 중이다.
            } catch (RuntimeException e) {
                log.warn("Broadcast consumer is not ready, retrying", e);
                pause();
            }
        }
    }

    private void assignLatest(Consumer<String, String> consumer) {
        List<TopicPartition> partitions = new ArrayList<>();
        for (String topic : List.of(KafkaTopics.REPORT_GENERATED, KafkaTopics.USER_WITHDRAWN)) {
            for (PartitionInfo info : awaitPartitions(consumer, topic)) {
                partitions.add(new TopicPartition(topic, info.partition()));
            }
        }
        consumer.assign(partitions);
        consumer.seekToEnd(partitions);
        // seekToEnd는 다음 poll까지 미뤄진다. position()을 불러 지금 위치를 확정해야 Ready 뒤에 온 메시지를 놓치지 않는다.
        partitions.forEach(consumer::position);
        log.info("Broadcast consumer positioned at the end of {}", partitions);
    }

    private List<PartitionInfo> awaitPartitions(Consumer<String, String> consumer, String topic) {
        while (running) {
            List<PartitionInfo> partitions = consumer.partitionsFor(topic);
            if (partitions != null && !partitions.isEmpty()) {
                return partitions;
            }
            log.info("Waiting for topic {}", topic);
            pause();
        }
        throw new WakeupException();
    }

    /** 오류가 나도 Consumer를 새로 만들지 않는다. 새로 만들면 최신 위치부터 다시 읽어 그 사이 메시지를 놓친다. */
    private void poll(Consumer<String, String> consumer) {
        ConsumerRecords<String, String> records;
        try {
            records = consumer.poll(Duration.ofSeconds(1));
        } catch (WakeupException e) {
            return;
        } catch (RuntimeException e) {
            log.error("Broadcast consumer poll failed, retrying", e);
            pause();
            return;
        }
        records.forEach(this::handle);
    }

    private void handle(ConsumerRecord<String, String> record) {
        String traceId = EventHeaders.value(record.headers(), EventHeaders.TRACE_ID);
        MDC.put(TraceIdFilter.MDC_KEY, traceId != null ? traceId : TraceIdFilter.newTraceId());
        try {
            if (record.topic().equals(KafkaTopics.USER_WITHDRAWN)) {
                registry.disconnect(eventParser.withdrawnUserId(record.value()));
            } else {
                sendReport(eventParser.reportGenerated(record.value()));
            }
        } catch (RuntimeException e) {
            log.error(
                    "Broadcast message skipped. topic={}, partition={}, offset={}, eventId={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    EventHeaders.value(record.headers(), EventHeaders.EVENT_ID),
                    e);
        } finally {
            MDC.remove(TraceIdFilter.MDC_KEY);
        }
    }

    private void sendReport(ReportGeneratedEvent event) {
        String eventId = event.eventId().toString();
        switch (event.status()) {
            case COMPLETED ->
                registry.send(
                        event.userId(),
                        "REPORT_READY",
                        eventId,
                        new ReportReadyData(event.sessionId(), event.reportId(), event.totalScore()));
            case FAILED ->
                registry.send(event.userId(), "REPORT_FAILED", eventId, new ReportFailedData(event.sessionId()));
        }
    }

    private static void pause() {
        try {
            Thread.sleep(RETRY_DELAY);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
