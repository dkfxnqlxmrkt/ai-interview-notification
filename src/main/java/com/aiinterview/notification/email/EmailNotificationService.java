package com.aiinterview.notification.email;

import com.aiinterview.notification.event.ReportGeneratedEvent;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 리포트 완료 메일을 한 번만 보낸다 (설계 문서 3-3의 5-1).
 *
 * <p>처리 기록, 연락처 조회, 발송을 한 트랜잭션에서 한다. 실패하면 기록도 롤백돼 Kafka 재시도 때 다시 보낸다. 메일을 보낸 직후 커밋 전에 Pod가 죽으면 한
 * 통이 더 갈 수 있다. 메일이 빠지는 것보다 드물게 두 번 가는 쪽을 골랐다.
 */
@Slf4j
@Service
@RequiredArgsConstructor
class EmailNotificationService {

    private final JdbcTemplate jdbcTemplate;
    private final AccountClient accountClient;
    private final ReportEmailSender emailSender;

    @Transactional
    public void notifyReportReady(ReportGeneratedEvent event) {
        if (!markProcessed(event)) {
            log.info("Duplicate report email skipped. eventId={}, sessionId={}", event.eventId(), event.sessionId());
            return;
        }
        Optional<UserContact> contact = accountClient.findContact(event.userId());
        if (contact.isEmpty()) {
            log.warn("Report email skipped: user not found. eventId={}, userId={}", event.eventId(), event.userId());
            return;
        }
        emailSender.send(contact.get(), event);
        log.info("Report email sent. eventId={}, sessionId={}", event.eventId(), event.sessionId());
    }

    /** 다른 Pod가 같은 이벤트를 처리하는 중이면 그 트랜잭션이 끝날 때까지 기다린다. */
    private boolean markProcessed(ReportGeneratedEvent event) {
        return jdbcTemplate.update(
                        "INSERT INTO processed_events (event_id, consumer_group) VALUES (?, ?) ON CONFLICT DO NOTHING",
                        event.eventId(),
                        EmailNotificationConsumer.GROUP)
                == 1;
    }
}
