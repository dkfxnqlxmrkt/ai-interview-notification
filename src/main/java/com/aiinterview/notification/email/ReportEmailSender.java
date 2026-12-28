package com.aiinterview.notification.email;

import com.aiinterview.notification.event.ReportGeneratedEvent;
import java.math.BigDecimal;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.MailException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Component;

/** 리포트 완료 메일을 만들어 보낸다. 재시도는 Kafka Consumer가 한다. */
@Component
class ReportEmailSender {

    private final JavaMailSender mailSender;
    private final String from;

    ReportEmailSender(JavaMailSender mailSender, @Value("${app.notification.email.from}") String from) {
        this.mailSender = mailSender;
        this.from = from;
    }

    /** {@code Message-ID}는 이벤트마다 같다. 같은 메일이 두 번 가도 받는 쪽이 중복으로 알아볼 수 있다. */
    void send(UserContact contact, ReportGeneratedEvent event) {
        try {
            mailSender.send(message -> {
                MimeMessageHelper helper = new MimeMessageHelper(message, "UTF-8");
                helper.setFrom(from);
                helper.setTo(contact.email());
                helper.setSubject("[AI 면접] 면접 리포트가 준비됐습니다");
                helper.setText("""
                        %s님, 면접 리포트가 준비됐습니다.

                        종합 점수: %s점

                        AI 면접 서비스에 접속해 문항별 피드백과 강약점을 확인해 보세요.
                        """.formatted(contact.name(), score(event.totalScore())));
                message.setHeader("Message-ID", "<" + event.eventId() + "@notification.ai-interview>");
            });
        } catch (MailException e) {
            throw new EmailNotificationException("리포트 메일 발송 실패. sessionId=" + event.sessionId(), e);
        }
    }

    private static String score(BigDecimal totalScore) {
        return totalScore == null ? "-" : totalScore.stripTrailingZeros().toPlainString();
    }
}
