package com.aiinterview.notification.email;

import com.aiinterview.notification.global.trace.TraceIdFilter;
import java.io.IOException;
import java.util.Optional;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;

/** 내부 계정 API 클라이언트 (설계 문서 3-2의 4장). 제한 시간은 {@code spring.http.clients} 설정을 쓴다. */
@Component
class AccountClient {

    private final RestClient restClient;

    AccountClient(RestClient.Builder builder, @Value("${app.account.base-url}") String baseUrl) {
        this.restClient = builder.baseUrl(baseUrl).build();
    }

    /** @return 회원이 없으면(404, 탈퇴 등) 빈 값 */
    Optional<UserContact> findContact(Long userId) {
        UserContact contact;
        try {
            contact = restClient
                    .get()
                    .uri("/internal/v1/users/{userId}/contact", userId)
                    .header(TraceIdFilter.HEADER, MDC.get(TraceIdFilter.MDC_KEY))
                    .retrieve()
                    .body(UserContact.class);
        } catch (HttpClientErrorException.NotFound e) {
            return Optional.empty();
        } catch (RestClientResponseException e) {
            String message = "연락처 조회 실패. userId=" + userId + ", status="
                    + e.getStatusCode().value();
            throw e.getStatusCode().is5xxServerError()
                    ? new TemporaryEmailException(message)
                    : new EmailNotificationException(message);
        } catch (RestClientException e) {
            String message = "연락처 조회 실패. userId=" + userId;
            // 본문을 읽다가 끊기거나 시간이 초과되면 ResourceAccessException이 아니라 IOException을 감싼 예외가 온다.
            throw e instanceof ResourceAccessException || e.getMostSpecificCause() instanceof IOException
                    ? new TemporaryEmailException(message, e)
                    : new EmailNotificationException(message, e);
        }
        if (contact == null || contact.email() == null || contact.name() == null) {
            throw new EmailNotificationException("연락처 응답이 계약과 다릅니다. userId=" + userId);
        }
        return Optional.of(contact);
    }
}
