package com.aiinterview.notification.email;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import com.aiinterview.notification.event.ReportGeneratedEvent;
import com.aiinterview.notification.event.ReportGeneratedEvent.Status;
import jakarta.mail.SendFailedException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mail.MailSendException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessagePreparator;

class ReportEmailSenderTest {

    @Test
    void SMTP가_주소를_담아_거절해도_예외에는_남지_않는다() {
        JavaMailSender mailSender = mock(JavaMailSender.class);
        doThrow(new MailSendException(Map.of("mail", new SendFailedException("550 <user@example.com> User unknown"))))
                .when(mailSender)
                .send(any(MimeMessagePreparator.class));
        ReportEmailSender sender = new ReportEmailSender(mailSender, "no-reply@ai-interview.localhost");
        ReportGeneratedEvent event =
                new ReportGeneratedEvent(UUID.randomUUID(), 1024L, 42L, 305L, BigDecimal.TEN, Status.COMPLETED);

        Throwable thrown = catchThrowable(() -> sender.send(new UserContact("user@example.com", "홍길동"), event));

        StringWriter stackTrace = new StringWriter();
        thrown.printStackTrace(new PrintWriter(stackTrace));
        assertThat(stackTrace.toString())
                .contains("sessionId=1024", "MailSendException < SendFailedException")
                .doesNotContain("user@example.com", "홍길동");
    }
}
