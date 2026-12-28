package com.aiinterview.notification.event;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * 검증한 {@code report.generated} (설계 문서 3-3의 2-3).
 *
 * @param reportId {@code FAILED}면 {@code null}
 * @param totalScore {@code FAILED}면 {@code null}
 */
public record ReportGeneratedEvent(
        UUID eventId, Long sessionId, Long userId, Long reportId, BigDecimal totalScore, Status status) {

    public enum Status {
        COMPLETED,
        FAILED
    }
}
