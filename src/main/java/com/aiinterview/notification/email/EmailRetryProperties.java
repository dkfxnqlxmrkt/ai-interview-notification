package com.aiinterview.notification.email;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 일시적 실패({@link TemporaryEmailException})의 재시도 설정.
 *
 * @param maxInterval 재시도 간격의 상한. 기다리는 동안 poll하지 않으므로 {@code max.poll.interval.ms}(5분)에서 처리 시간을 뺀 3분을 넘을 수 없다.
 * @param timeout 소식이 Kafka에 들어온 때부터 재시도하는 시간. 지나면 DLQ로 보낸다.
 */
@ConfigurationProperties("app.notification.email.retry")
record EmailRetryProperties(Duration maxInterval, Duration timeout) {

    private static final Duration MAX_INTERVAL_LIMIT = Duration.ofMinutes(3);

    EmailRetryProperties {
        if (maxInterval == null || !maxInterval.isPositive() || maxInterval.compareTo(MAX_INTERVAL_LIMIT) > 0) {
            throw new IllegalArgumentException("app.notification.email.retry.max-interval은 0보다 크고 3분 이하여야 합니다.");
        }
        if (timeout == null || !timeout.isPositive()) {
            throw new IllegalArgumentException("app.notification.email.retry.timeout은 0보다 커야 합니다.");
        }
    }
}
