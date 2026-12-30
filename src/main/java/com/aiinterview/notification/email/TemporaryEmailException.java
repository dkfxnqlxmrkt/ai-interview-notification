package com.aiinterview.notification.email;

/**
 * 기다리면 풀리는 실패(계정 API·메일 서버에 연결하지 못함, 계정 API 시간 초과·5xx). {@link EmailKafkaConfig}가 더 오래 재시도한다.
 *
 * <p>{@link EmailNotificationException}을 상속하지 않는다. 상속하면 재시도 중에 실패 종류가 바뀌어도 에러 핸들러가 같은 예외로 보고 이전 간격을 이어
 * 쓴다. 메시지에 개인정보를 남기지 않는 규칙은 같다.
 */
class TemporaryEmailException extends RuntimeException {

    TemporaryEmailException(String message) {
        super(message);
    }

    TemporaryEmailException(String message, Exception original) {
        super(message + ": " + EmailNotificationException.types(original));
    }
}
