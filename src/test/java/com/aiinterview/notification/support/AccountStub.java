package com.aiinterview.notification.support;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWK;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;

/** backend(계정 API) 대역. JWKS와 연락처를 내려주고 Access Token을 만든다. 서명 키는 커밋하지 않고 테스트 JVM마다 새로 만든다. */
public final class AccountStub {

    public static final WireMockServer SERVER = new WireMockServer(options().dynamicPort());
    public static final RSAKey KEY = generateKey();

    static {
        SERVER.start();
        serveKeys(KEY);
    }

    private AccountStub() {}

    public static RSAKey generateKey() {
        try {
            return new RSAKeyGenerator(2048).keyIDFromThumbprint(true).generate();
        } catch (JOSEException e) {
            throw new IllegalStateException(e);
        }
    }

    public static void serveKeys(RSAKey... keys) {
        SERVER.stubFor(get("/.well-known/jwks.json")
                .willReturn(
                        okJson(new JWKSet(List.<JWK>of(keys)).toPublicJWKSet().toString())));
    }

    public static String contactPath(long userId) {
        return "/internal/v1/users/" + userId + "/contact";
    }

    public static String contact(String email) {
        return Contracts.valid(Contracts.USER_CONTACT, "{\"email\": \"%s\", \"name\": \"홍길동\"}".formatted(email));
    }

    public static void serveContact(long userId, String email) {
        SERVER.stubFor(get(contactPath(userId)).willReturn(okJson(contact(email))));
    }

    public static void serveContactStatus(long userId, int status, String body) {
        SERVER.stubFor(get(contactPath(userId))
                .willReturn(aResponse().withStatus(status).withBody(body)));
    }

    public static String token(long userId) {
        return token(KEY, JWSAlgorithm.RS256, userId, "ai-interview", Duration.ofMinutes(30));
    }

    /** backend {@code AccessTokenIssuer}와 같은 형식의 토큰 */
    public static String token(RSAKey key, JWSAlgorithm algorithm, long userId, String issuer, Duration ttl) {
        Instant now = Instant.now();
        SignedJWT jwt = new SignedJWT(
                new JWSHeader.Builder(algorithm).keyID(key.getKeyID()).build(),
                new JWTClaimsSet.Builder()
                        .subject(String.valueOf(userId))
                        .claim("role", "ROLE_USER")
                        .issuer(issuer)
                        .issueTime(Date.from(now.minus(Duration.ofHours(1))))
                        .expirationTime(Date.from(now.plus(ttl)))
                        .build());
        try {
            jwt.sign(new RSASSASigner(key));
        } catch (JOSEException e) {
            throw new IllegalStateException(e);
        }
        return jwt.serialize();
    }
}
