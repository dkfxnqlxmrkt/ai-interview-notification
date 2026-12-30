package com.aiinterview.notification.email;

import java.util.StringJoiner;
import org.springframework.mail.MailSendException;

/**
 * 이메일 알림 처리 실패. 기다리면 풀리는 실패는 {@link TemporaryEmailException}으로 던진다.
 *
 * <p>메시지와 스택 트레이스가 로그와 DLQ 헤더에 남으므로 원인 예외를 붙이지 않고 종류만 적는다. 원인의 메시지에는 받는 사람 주소(SMTP
 * 거절)나 연락처 응답 본문이 들어 있을 수 있다.
 */
class EmailNotificationException extends RuntimeException {

    EmailNotificationException(String message) {
        super(message);
    }

    EmailNotificationException(String message, Exception original) {
        super(message + ": " + types(original));
    }

    static String types(Throwable original) {
        StringJoiner types = new StringJoiner(" < ");
        for (Throwable e = original; e != null; e = next(e)) {
            types.add(e.getClass().getSimpleName());
        }
        return types.toString();
    }

    /** {@link MailSendException}은 SMTP 거절을 원인이 아니라 메시지별 예외로 준다. */
    private static Throwable next(Throwable e) {
        return e instanceof MailSendException send && send.getMessageExceptions().length > 0
                ? send.getMessageExceptions()[0]
                : e.getCause();
    }
}
