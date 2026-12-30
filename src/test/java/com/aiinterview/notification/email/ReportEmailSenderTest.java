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
import java.net.ServerSocket;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mail.MailSendException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.JavaMailSenderImpl;
import org.springframework.mail.javamail.MimeMessagePreparator;

class ReportEmailSenderTest {

    private static final ReportGeneratedEvent EVENT =
            new ReportGeneratedEvent(UUID.randomUUID(), 1024L, 42L, 305L, BigDecimal.TEN, Status.COMPLETED);

    @Test
    void 메일_서버에_연결하지_못하면_일시적_실패다() throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }

        assertThat(sendTo(closedPort))
                .isInstanceOf(TemporaryEmailException.class)
                .hasMessageContaining("MailSendException < MailConnectException < ConnectException");
    }

    @Test
    void 연결된_뒤의_시간_초과는_일시적_실패가_아니다() throws Exception {
        // 연결은 받지만 응답하지 않는 서버
        try (ServerSocket silent = new ServerSocket(0)) {
            assertThat(sendTo(silent.getLocalPort()))
                    .isInstanceOf(EmailNotificationException.class)
                    .hasMessageContaining("SocketTimeoutException");
        }
    }

    private static Throwable sendTo(int port) {
        JavaMailSenderImpl mailSender = new JavaMailSenderImpl();
        mailSender.setHost("localhost");
        mailSender.setPort(port);
        mailSender.getJavaMailProperties().put("mail.smtp.connectiontimeout", "1000");
        mailSender.getJavaMailProperties().put("mail.smtp.timeout", "500");
        ReportEmailSender sender = new ReportEmailSender(mailSender, "no-reply@ai-interview.localhost");
        return catchThrowable(() -> sender.send(new UserContact("user@example.com", "홍길동"), EVENT));
    }

    @Test
    void SMTP가_주소를_담아_거절해도_예외에는_남지_않는다() {
        JavaMailSender mailSender = mock(JavaMailSender.class);
        doThrow(new MailSendException(Map.of("mail", new SendFailedException("550 <user@example.com> User unknown"))))
                .when(mailSender)
                .send(any(MimeMessagePreparator.class));
        ReportEmailSender sender = new ReportEmailSender(mailSender, "no-reply@ai-interview.localhost");

        Throwable thrown = catchThrowable(() -> sender.send(new UserContact("user@example.com", "홍길동"), EVENT));

        assertThat(thrown).isInstanceOf(EmailNotificationException.class);

        StringWriter stackTrace = new StringWriter();
        thrown.printStackTrace(new PrintWriter(stackTrace));
        assertThat(stackTrace.toString())
                .contains("sessionId=1024", "MailSendException < SendFailedException")
                .doesNotContain("user@example.com", "홍길동");
    }
}
