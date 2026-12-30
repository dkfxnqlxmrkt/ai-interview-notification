package com.aiinterview.notification.event;

/** Kafka 토픽 이름 (설계 문서 3-3의 1장). 토픽은 account({@code user.withdrawn})와 backend(나머지)가 선언하고 이 서비스는 만들지 않는다. */
public final class KafkaTopics {

    public static final String REPORT_GENERATED = "report.generated";
    public static final String USER_WITHDRAWN = "user.withdrawn";

    private KafkaTopics() {}

    /** 실패 격리 토픽. Spring Kafka 기본값(접미사 {@code -dlt})을 쓰지 않는다. */
    public static String dlq(String topic) {
        return topic + ".dlq";
    }
}
