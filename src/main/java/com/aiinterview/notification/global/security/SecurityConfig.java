package com.aiinterview.notification.global.security;

import com.aiinterview.notification.global.trace.TraceIdFilter;
import jakarta.servlet.DispatcherType;
import java.time.Duration;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.security.oauth2.server.resource.autoconfigure.JwkSetUriJwtDecoderBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.ObjectPostProcessor;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.server.resource.web.authentication.BearerTokenAuthenticationFilter;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.CorsConfigurationSource;
import org.springframework.web.cors.UrlBasedCorsConfigurationSource;

/**
 * 인증·인가 설정. Access Token은 계정 서비스(지금은 backend)의 JWKS로 확인한다(RS256, {@code exp}·{@code iss}. 설계 문서 3-2의 1-1).
 * 디코더는 Boot가 {@code spring.security.oauth2.resourceserver.jwt} 설정으로 만들고, JWKS는 첫 토큰을 확인할 때 받는다.
 */
@Configuration(proxyBeanMethods = false)
public class SecurityConfig {

    @Bean
    SecurityFilterChain securityFilterChain(HttpSecurity http, JsonAuthenticationEntryPoint entryPoint)
            throws Exception {
        http.csrf(AbstractHttpConfigurer::disable)
                .cors(Customizer.withDefaults())
                .logout(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                // SSE가 끝날 때의 재디스패치(ASYNC)와 오류 페이지(ERROR)는 최초 요청에서 이미 인가했으므로 허용한다.
                .authorizeHttpRequests(auth -> auth.dispatcherTypeMatchers(DispatcherType.ASYNC, DispatcherType.ERROR)
                        .permitAll()
                        .requestMatchers("/actuator/health/**")
                        .permitAll()
                        .anyRequest()
                        .authenticated())
                .oauth2ResourceServer(resourceServer -> resourceServer
                        .jwt(Customizer.withDefaults())
                        .authenticationEntryPoint(entryPoint)
                        .withObjectPostProcessor(failureHandler(entryPoint)))
                .exceptionHandling(exceptions -> exceptions.authenticationEntryPoint(entryPoint));
        return http.build();
    }

    /** 기본 처리기는 JWKS 조회 실패를 다시 던져 공통 형식이 아닌 오류 페이지로 응답한다. 이것도 entryPoint가 응답하게 한다. */
    private static ObjectPostProcessor<BearerTokenAuthenticationFilter> failureHandler(
            JsonAuthenticationEntryPoint entryPoint) {
        return new ObjectPostProcessor<>() {
            @Override
            public <O extends BearerTokenAuthenticationFilter> O postProcess(O filter) {
                filter.setAuthenticationFailureHandler(entryPoint::commence);
                return filter;
            }
        };
    }

    /** JWKS 조회에 {@code spring.http.clients} 제한 시간을 적용한다. 기본 30초를 그대로 두면 backend 장애 때 요청이 오래 쌓인다. */
    @Bean
    @SuppressWarnings("removal") // Spring Security의 JWKS 디코더가 RestOperations만 받는다.
    JwkSetUriJwtDecoderBuilderCustomizer jwksTimeout(
            @Value("${spring.http.clients.connect-timeout}") Duration connectTimeout,
            @Value("${spring.http.clients.read-timeout}") Duration readTimeout) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(connectTimeout);
        requestFactory.setReadTimeout(readTimeout);
        return builder -> builder.restOperations(new RestTemplate(requestFactory));
    }

    @Bean
    CorsConfigurationSource corsConfigurationSource(@Value("${app.cors.allowed-origins}") List<String> allowedOrigins) {
        CorsConfiguration config = new CorsConfiguration();
        config.setAllowedOrigins(allowedOrigins);
        config.setAllowedMethods(List.of("GET"));
        config.setAllowedHeaders(List.of("Authorization", "Content-Type", TraceIdFilter.HEADER));
        config.setExposedHeaders(List.of(TraceIdFilter.HEADER));
        config.setMaxAge(3600L);
        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/**", config);
        return source;
    }
}
