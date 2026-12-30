package com.aiinterview.notification.support;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.kafka.KafkaContainer;

/** AI Worker·account 대신 이벤트를 만들어 보내고 토픽을 읽는다. 정상 이벤트는 보내기 전에 계약으로 검증한다. */
public final class TestEvents {

    private TestEvents() {}

    /** 토픽·DB·메일함을 테스트끼리 공유하므로 사용자를 매번 다르게 만든다. */
    public static long newUserId() {
        return ThreadLocalRandom.current().nextLong(1_000_000_000L, 1_000_000_000_000L);
    }

    public static String completed(UUID eventId, long userId) {
        return report(eventId, userId, "305", "87.5", "COMPLETED");
    }

    public static String failed(UUID eventId, long userId) {
        return report(eventId, userId, "null", "null", "FAILED");
    }

    private static String report(UUID eventId, long userId, String reportId, String totalScore, String status) {
        return Contracts.valid(
                Contracts.REPORT_GENERATED, """
                {"eventId": "%s", "traceId": "worker-trace", "eventType": "REPORT_GENERATED",
                 "occurredAt": "2026-12-03T11:40:08+09:00",
                 "payload": {"sessionId": 1024, "userId": %d, "reportId": %s, "totalScore": %s, "status": "%s"}}
                """.formatted(eventId, userId, reportId, totalScore, status));
    }

    public static String withdrawn(long userId) {
        return Contracts.valid(Contracts.USER_WITHDRAWN, """
                {"eventId": "%s", "traceId": "account-trace", "eventType": "USER_WITHDRAWN",
                 "occurredAt": "2026-12-28T15:00:00+09:00", "payload": {"userId": %d}}
                """.formatted(UUID.randomUUID(), userId));
    }

    public static void send(String topic, long userId, String value) {
        send(TestInfra.KAFKA, topic, null, userId, value);
    }

    /** @param partition {@code null}이면 키(userId)로 정한다 */
    public static void send(KafkaContainer kafka, String topic, Integer partition, long userId, String value) {
        send(kafka, new ProducerRecord<>(topic, partition, String.valueOf(userId), value));
    }

    /** 이미 오래전에 들어온 이벤트를 흉내 낸다. */
    public static void sendAt(Instant timestamp, String topic, long userId, String value) {
        send(
                TestInfra.KAFKA,
                new ProducerRecord<>(topic, null, timestamp.toEpochMilli(), String.valueOf(userId), value));
    }

    private static void send(KafkaContainer kafka, ProducerRecord<String, String> record) {
        record.headers().add("X-Trace-Id", "worker-trace".getBytes(StandardCharsets.UTF_8));
        record.headers().add("X-Retry-Count", "0".getBytes(StandardCharsets.UTF_8));
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", kafka.getBootstrapServers()),
                new StringSerializer(),
                new StringSerializer())) {
            producer.send(record).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException(e);
        }
    }

    /** 지금까지 쌓인 메시지 중 이 사용자의 것. 그룹 없이 처음부터 끝까지 읽는다. */
    public static List<ConsumerRecord<String, String>> read(String topic, long userId) {
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(
                Map.of("bootstrap.servers", TestInfra.KAFKA.getBootstrapServers()),
                new StringDeserializer(),
                new StringDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(info -> new TopicPartition(topic, info.partition()))
                    .toList();
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            while (partitions.stream().anyMatch(partition -> consumer.position(partition) < ends.get(partition))) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                    if (String.valueOf(userId).equals(record.key())) {
                        found.add(record);
                    }
                });
            }
        }
        return found;
    }
}
