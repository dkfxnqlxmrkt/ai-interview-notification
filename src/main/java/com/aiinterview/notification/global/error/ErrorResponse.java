package com.aiinterview.notification.global.error;

import com.aiinterview.notification.global.trace.TraceIdFilter;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import org.slf4j.MDC;

/** API 공통 에러 응답 (설계 문서 3-2의 1-3). 입력값을 받는 API가 없어 {@code fieldErrors}는 두지 않는다. */
public record ErrorResponse(
        OffsetDateTime timestamp, int status, String code, String message, String path, String traceId) {

    /** 서버 기본 시간대와 무관하게 3-2 문서 1-3 형식(+09:00)으로 맞춘다. */
    private static final ZoneId ZONE = ZoneId.of("Asia/Seoul");

    public static ErrorResponse of(ErrorCode errorCode, String path) {
        return new ErrorResponse(
                OffsetDateTime.now(ZONE),
                errorCode.getStatus().value(),
                errorCode.name(),
                errorCode.getMessage(),
                path,
                MDC.get(TraceIdFilter.MDC_KEY));
    }
}
