package com.aiinterview.notification.event;

import com.aiinterview.notification.event.ReportGeneratedEvent.Status;
import java.math.BigDecimal;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/**
 * Kafka 메시지 본문을 읽고 필요한 값이 있는지 확인한다. 계약과 다르면 {@link InvalidEventException}이나
 * {@code JacksonException}을 던진다.
 */
@Component
@RequiredArgsConstructor
public class EventParser {

    private final JsonMapper jsonMapper;

    /** 본문의 공통 형식 중 이 서비스가 쓰는 값 (설계 문서 3-3의 2장). */
    private record Envelope<T>(String eventId, String eventType, T payload) {}

    private record ReportPayload(Long sessionId, Long userId, Long reportId, BigDecimal totalScore, Status status) {}

    private record WithdrawnPayload(Long userId) {}

    public ReportGeneratedEvent reportGenerated(String message) {
        Envelope<ReportPayload> envelope = read(message, "REPORT_GENERATED", new TypeReference<>() {});
        ReportPayload payload = envelope.payload();
        if (payload.sessionId() == null || payload.userId() == null || payload.status() == null) {
            throw new InvalidEventException("payload의 sessionId·userId·status는 필수입니다.");
        }
        if (payload.status() == Status.COMPLETED && payload.reportId() == null) {
            throw new InvalidEventException("COMPLETED이면 reportId가 필요합니다. sessionId=" + payload.sessionId());
        }
        return new ReportGeneratedEvent(
                eventId(envelope),
                payload.sessionId(),
                payload.userId(),
                payload.reportId(),
                payload.totalScore(),
                payload.status());
    }

    /** @return {@code user.withdrawn}의 탈퇴한 사용자 */
    public Long withdrawnUserId(String message) {
        Envelope<WithdrawnPayload> envelope = read(message, "USER_WITHDRAWN", new TypeReference<>() {});
        if (envelope.payload().userId() == null) {
            throw new InvalidEventException("payload의 userId는 필수입니다.");
        }
        return envelope.payload().userId();
    }

    private <T> Envelope<T> read(String message, String eventType, TypeReference<Envelope<T>> type) {
        Envelope<T> envelope = message == null ? null : jsonMapper.readValue(message, type);
        if (envelope == null || envelope.payload() == null || !eventType.equals(envelope.eventType())) {
            throw new InvalidEventException(eventType + " 메시지가 아니거나 payload가 없습니다.");
        }
        return envelope;
    }

    private static UUID eventId(Envelope<?> envelope) {
        try {
            return UUID.fromString(envelope.eventId());
        } catch (IllegalArgumentException | NullPointerException ex) {
            throw new InvalidEventException("eventId가 UUID가 아닙니다: " + envelope.eventId());
        }
    }
}
