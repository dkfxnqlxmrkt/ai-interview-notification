package com.aiinterview.notification.email;

import com.aiinterview.notification.event.EventHeaders;
import com.aiinterview.notification.event.InvalidEventException;
import com.aiinterview.notification.event.KafkaTopics;
import com.aiinterview.notification.global.trace.TraceIdFilter;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.slf4j.MDC;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.core.JacksonException;

/**
 * 이메일 Consumer의 실패 처리 (설계 문서 3-3의 2장, 3장 4번). Boot가 아래 빈을 {@code @KafkaListener} 컨테이너에 적용한다.
 *
 * <ul>
 *   <li>기다리면 풀리는 실패({@link TemporaryEmailException}): 1초부터 두 배씩 {@link EmailRetryProperties#maxInterval()}까지 간격을
 *       늘리며, 소식이 Kafka에 들어온 때부터 {@link EmailRetryProperties#timeout()}까지 재시도한다
 *   <li>그 밖의 처리 실패: 1초 → 2초 → 4초 간격으로 3회 재시도한다
 *   <li>재시도가 모두 실패하면 {@code <원본 토픽>.dlq}의 같은 파티션에 넣는다
 *   <li>다시 해도 성공할 수 없는 오류(JSON 파싱 실패, {@link InvalidEventException})는 바로 DLQ
 *   <li>DLQ 메시지의 {@code X-Retry-Count}는 재시도 횟수(실패 종류가 바뀌거나 Pod가 다시 뜨면 다시 센다)로 바꾸고, {@code traceId}·{@code dlqTopic}을 담은 {@code ERROR} 로그를 남긴다
 * </ul>
 *
 * <p>기다리는 동안에는 그 Pod가 맡은 다른 메일도 기다린다. 종료를 시작하면 컨테이너가 대기를 바로 멈추고, 커밋하지 않은 메시지는 다시 뜬 Pod가 이어서
 * 처리한다.
 */
@Slf4j
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(EmailRetryProperties.class)
class EmailKafkaConfig {

    private static final String DLQ_TOPIC_MDC_KEY = "dlqTopic";
    private static final long INITIAL_INTERVAL_MS = 1_000;

    @Bean
    CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate, EmailRetryProperties retry) {
        DeadLetterPublishingRecoverer dlqRecoverer = new DlqRecoverer(kafkaTemplate);
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(INITIAL_INTERVAL_MS);
        backOff.setMultiplier(2);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, ex) -> {
                    logDeadLetter(record, ex);
                    dlqRecoverer.accept(record, ex);
                },
                backOff);
        errorHandler.addNotRetryableExceptions(JacksonException.class, InvalidEventException.class);
        errorHandler.setBackOffFunction(
                (record, ex) -> ex instanceof TemporaryEmailException ? untilDeadline(record, retry) : null);
        errorHandler.setRetryListeners(EmailKafkaConfig::logFailure);
        return errorHandler;
    }

    /** 마지막 대기는 제한 시각에 맞게 자른다. 제한 시각이 이미 지났으면 재시도하지 않는다. */
    private static BackOff untilDeadline(ConsumerRecord<?, ?> record, EmailRetryProperties retry) {
        long deadline = record.timestamp() + retry.timeout().toMillis();
        ExponentialBackOff intervals = new ExponentialBackOff(INITIAL_INTERVAL_MS, 2);
        intervals.setMaxInterval(retry.maxInterval().toMillis());
        return () -> {
            BackOffExecution next = intervals.start();
            return () -> {
                long remaining = deadline - System.currentTimeMillis();
                return remaining <= 0 ? BackOffExecution.STOP : Math.min(next.nextBackOff(), remaining);
            };
        };
    }

    /** DLQ에 적을 재시도 횟수를 알기 위해 레코드에 전달 횟수 헤더({@code kafka_deliveryAttempt})를 붙인다. */
    @Bean
    ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>> deliveryAttemptHeader() {
        return container -> container.getContainerProperties().setDeliveryAttemptHeader(true);
    }

    /** 메시지 헤더 {@code X-Trace-Id}를 처리하는 동안 MDC에 넣는다. */
    @Bean
    RecordInterceptor<Object, Object> traceIdRecordInterceptor() {
        return new RecordInterceptor<>() {
            @Override
            public ConsumerRecord<Object, Object> intercept(
                    ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
                MDC.put(TraceIdFilter.MDC_KEY, traceId(record));
                return record;
            }

            @Override
            public void afterRecord(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
                MDC.remove(TraceIdFilter.MDC_KEY);
            }
        };
    }

    private static String traceId(ConsumerRecord<?, ?> record) {
        String traceId = EventHeaders.value(record.headers(), EventHeaders.TRACE_ID);
        return traceId != null ? traceId : TraceIdFilter.newTraceId();
    }

    /** 최대 1시간 반복되므로 실패할 때마다 한 줄만 남긴다. 스택 트레이스는 DLQ로 보낼 때만 남긴다. */
    private static void logFailure(ConsumerRecord<?, ?> record, Exception ex, int attempt) {
        Throwable cause = ex instanceof ListenerExecutionFailedException && ex.getCause() != null ? ex.getCause() : ex;
        try (var ignored = MDC.putCloseable(TraceIdFilter.MDC_KEY, traceId(record))) {
            log.warn(
                    "Email notification failed. partition={}, offset={}, eventId={}, attempt={}, cause={}",
                    record.partition(),
                    record.offset(),
                    EventHeaders.value(record.headers(), EventHeaders.EVENT_ID),
                    attempt,
                    cause.toString());
        }
    }

    private static void logDeadLetter(ConsumerRecord<?, ?> record, Exception ex) {
        String dlqTopic = KafkaTopics.dlq(record.topic());
        String previousTraceId = MDC.get(TraceIdFilter.MDC_KEY);
        String traceId = EventHeaders.value(record.headers(), EventHeaders.TRACE_ID);
        if (traceId != null) {
            MDC.put(TraceIdFilter.MDC_KEY, traceId);
        }
        MDC.put(DLQ_TOPIC_MDC_KEY, dlqTopic);
        try {
            log.error(
                    "Kafka message moved to DLQ. topic={}, partition={}, offset={}, key={}, eventId={}, retryCount={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.key(),
                    EventHeaders.value(record.headers(), EventHeaders.EVENT_ID),
                    retryCount(record.headers()),
                    ex);
        } finally {
            MDC.remove(DLQ_TOPIC_MDC_KEY);
            if (previousTraceId != null) {
                MDC.put(TraceIdFilter.MDC_KEY, previousTraceId);
            } else {
                MDC.remove(TraceIdFilter.MDC_KEY);
            }
        }
    }

    /** 원본 처리 1회를 뺀 재시도 횟수. 전달 횟수 헤더가 없으면 0 */
    private static int retryCount(Headers headers) {
        Header attempt = headers.lastHeader(KafkaHeaders.DELIVERY_ATTEMPT);
        if (attempt == null || attempt.value().length != Integer.BYTES) {
            return 0;
        }
        return Math.max(ByteBuffer.wrap(attempt.value()).getInt() - 1, 0);
    }

    private static final class DlqRecoverer extends DeadLetterPublishingRecoverer {

        DlqRecoverer(KafkaTemplate<String, String> kafkaTemplate) {
            super(
                    kafkaTemplate,
                    (record, ex) -> new TopicPartition(KafkaTopics.dlq(record.topic()), record.partition()));
        }

        @Override
        protected ProducerRecord<Object, Object> createProducerRecord(
                ConsumerRecord<?, ?> record, TopicPartition topicPartition, Headers headers, byte[] key, byte[] value) {
            int retryCount = retryCount(record.headers());
            headers.remove(KafkaHeaders.DELIVERY_ATTEMPT);
            headers.remove(EventHeaders.RETRY_COUNT);
            headers.add(EventHeaders.RETRY_COUNT, String.valueOf(retryCount).getBytes(StandardCharsets.UTF_8));
            return super.createProducerRecord(record, topicPartition, headers, key, value);
        }
    }
}
