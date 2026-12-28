package com.aiinterview.notification;

import static org.assertj.core.api.Assertions.assertThat;

import com.aiinterview.notification.event.EventParser;
import com.aiinterview.notification.event.ReportGeneratedEvent;
import com.aiinterview.notification.event.ReportGeneratedEvent.Status;
import com.aiinterview.notification.support.Contracts;
import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** backend 계약 예시를 이 서비스가 읽을 수 있는지 확인한다. 보내는 쪽(SSE·에러 응답)은 통합 테스트가 같은 계약으로 검증한다. */
class ContractTest {

    final EventParser parser = new EventParser(JsonMapper.builder().build());

    @Test
    void report_generated_예시를_읽는다() {
        assertThat(parser.reportGenerated(Contracts.read("events/examples/report.generated--completed.json")))
                .isEqualTo(new ReportGeneratedEvent(
                        UUID.fromString("770e8400-e29b-41d4-a716-446655440002"),
                        1024L,
                        42L,
                        305L,
                        new BigDecimal("87.5"),
                        Status.COMPLETED));
        assertThat(parser.reportGenerated(Contracts.read("events/examples/report.generated--failed.json"))
                        .status())
                .isEqualTo(Status.FAILED);
    }

    @Test
    void user_withdrawn_예시를_읽는다() {
        assertThat(parser.withdrawnUserId(Contracts.read("events/examples/user.withdrawn.json")))
                .isEqualTo(42L);
    }
}
