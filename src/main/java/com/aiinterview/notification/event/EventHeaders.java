package com.aiinterview.notification.event;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

/** 공통 Kafka 헤더 (설계 문서 3-3의 2장). 로그 추적용이고, 처리에는 본문 값을 쓴다. */
public final class EventHeaders {

    public static final String TRACE_ID = "X-Trace-Id";
    public static final String EVENT_ID = "X-Event-Id";
    public static final String RETRY_COUNT = "X-Retry-Count";

    private EventHeaders() {}

    /** 헤더가 없으면 {@code null} */
    public static String value(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
