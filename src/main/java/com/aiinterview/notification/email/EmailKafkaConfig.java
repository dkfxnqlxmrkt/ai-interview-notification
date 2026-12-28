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
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.KafkaHeaders;
import tools.jackson.core.JacksonException;

/**
 * 이메일 Consumer의 실패 처리 (설계 문서 3-3의 2장, 3장 4번). Boot가 아래 빈을 {@code @KafkaListener} 컨테이너에 적용한다.
 *
 * <ul>
 *   <li>1초 → 2초 → 4초 간격으로 3회 재시도하고, 모두 실패하면 {@code <원본 토픽>.dlq}의 같은 파티션에 넣는다
 *   <li>다시 해도 성공할 수 없는 오류(JSON 파싱 실패, {@link InvalidEventException})는 바로 DLQ
 *   <li>DLQ 메시지의 {@code X-Retry-Count}는 실제 재시도 횟수로 바꾸고, {@code traceId}·{@code dlqTopic}을 담은 {@code ERROR} 로그를 남긴다
 * </ul>
 */
@Slf4j
@Configuration(proxyBeanMethods = false)
class EmailKafkaConfig {

    private static final String DLQ_TOPIC_MDC_KEY = "dlqTopic";

    @Bean
    CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        DeadLetterPublishingRecoverer dlqRecoverer = new DlqRecoverer(kafkaTemplate);
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(1_000);
        backOff.setMultiplier(2);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, ex) -> {
                    logDeadLetter(record, ex);
                    dlqRecoverer.accept(record, ex);
                },
                backOff);
        errorHandler.addNotRetryableExceptions(JacksonException.class, InvalidEventException.class);
        return errorHandler;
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
                String traceId = EventHeaders.value(record.headers(), EventHeaders.TRACE_ID);
                MDC.put(TraceIdFilter.MDC_KEY, traceId != null ? traceId : TraceIdFilter.newTraceId());
                return record;
            }

            @Override
            public void afterRecord(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
                MDC.remove(TraceIdFilter.MDC_KEY);
            }
        };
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
