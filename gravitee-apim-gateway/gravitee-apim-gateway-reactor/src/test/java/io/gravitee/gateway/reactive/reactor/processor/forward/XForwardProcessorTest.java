/*
 * Copyright © 2015 The Gravitee team (http://gravitee.io)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.gravitee.gateway.reactive.reactor.processor.forward;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.gravitee.gateway.api.http.HttpHeaderNames;
import io.gravitee.gateway.api.http.HttpHeaders;
import io.gravitee.gateway.reactive.reactor.processor.AbstractProcessorTest;
import io.gravitee.reporter.api.v4.metric.Metrics;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import lombok.AllArgsConstructor;
import lombok.Builder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * @author Guillaume LAMIRAND (guillaume.lamirand at graviteesource.com)
 * @author GraviteeSource Team
 */
public class XForwardProcessorTest extends AbstractProcessorTest {

    private XForwardProcessor xForwardProcessor;

    private static Stream<Arguments> provideParameters() {
        return Stream.of(
            Arguments.of("197.225.30.74", "197.225.30.74"),
            Arguments.of("197.225.30.74:5000", "197.225.30.74"),
            Arguments.of("197.225.30.74, 10.0.0.1, 10.0.0.2", "197.225.30.74"),
            Arguments.of("197.225.30.74:5000, 10.0.0.1:5000, 10.0.0.2:5000", "197.225.30.74"),
            Arguments.of("2001:0db8:85a3:0000:0000:8a2e:0370:7334", "2001:0db8:85a3:0000:0000:8a2e:0370:7334"),
            Arguments.of("2001:db8:85a3:0:0:8a2e:370:7334", "2001:db8:85a3:0:0:8a2e:370:7334"),
            Arguments.of("2001:db8:85a3::8a2e:370:7334", "2001:db8:85a3::8a2e:370:7334"),
            Arguments.of("197.225.30.74:5000, 2001:0db8:85a3:0000:0000:8a2e:0370:7334", "197.225.30.74"),
            Arguments.of("2001:0db8:85a3:0000:0000:8a2e:0370:7334, 197.225.30.74:5000", "2001:0db8:85a3:0000:0000:8a2e:0370:7334")
        );
    }

    @BeforeEach
    public void setUp() {
        xForwardProcessor = new XForwardProcessor();
        ctx.metrics(Metrics.builder().build());
    }

    @Test
    void shouldNotChangeRemoteAddressWithXForwardedForHeader() {
        xForwardProcessor.execute(ctx).test().assertResult();
        verify(mockRequest, times(4)).headers();
        assertThat(ctx.metrics().getRemoteAddress()).isNull();
    }

    @ParameterizedTest(name = "header {0}; remote address {1}")
    @MethodSource("provideParameters")
    void shouldOverrideRemoteAddressWithForwardedForHeader(String header, String remoteAddress) {
        spyRequestHeaders.set(HttpHeaderNames.X_FORWARDED_FOR, header);
        xForwardProcessor.execute(ctx).test().assertResult();
        verify(mockRequest).remoteAddress(remoteAddress);
        assertThat(ctx.metrics().getRemoteAddress()).isEqualTo(remoteAddress);
    }

    @ParameterizedTest
    @MethodSource("provideForwardedTestsData")
    void test_generateOriginalUrl(ForwardedTestData data, String expected) {
        when(mockRequest.scheme()).thenReturn("http");
        when(mockRequest.originalHost()).thenReturn("client-instance.com");
        when(mockRequest.headers()).thenReturn(data.headers);
        when(mockRequest.uri()).thenReturn(data.uri);

        String originalUrl = XForwardProcessor.generateOriginalUrl(mockRequest);

        assertThat(originalUrl).isEqualTo(expected);
    }

    @AllArgsConstructor
    @Builder
    private static class ForwardedTestData {

        public HttpHeaders headers;
        public String uri;
    }

    private static Stream<Arguments> provideForwardedTestsData() {
        // No forwarded headers — use default scheme + host
        HttpHeaders arg1Headers = HttpHeaders.create();
        ForwardedTestData arg1Data = ForwardedTestData.builder().headers(arg1Headers).uri("/test").build();

        // RFC 7239: Forwarded with semicolon-separated params (single element)
        HttpHeaders arg2Headers = HttpHeaders.create();
        arg2Headers.set(HttpHeaderNames.FORWARDED, "for=192.0.2.43;proto=http;host=client-proxy-instance.com");
        ForwardedTestData arg2Data = ForwardedTestData.builder().headers(arg2Headers).uri("/test").build();

        // X-Forwarded-* headers: proto + host
        HttpHeaders arg3Headers = HttpHeaders.create();
        arg3Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg3Headers.set(HttpHeaderNames.X_FORWARDED_PROTO, "https");
        arg3Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "client-proxy-instance.com");
        ForwardedTestData arg3Data = ForwardedTestData.builder().headers(arg3Headers).uri("").build();

        // X-Forwarded-* with default port (80 for http) — port omitted
        HttpHeaders arg4Headers = HttpHeaders.create();
        arg4Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg4Headers.set(HttpHeaderNames.X_FORWARDED_PROTO, "http");
        arg4Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "client-proxy-instance.com");
        arg4Headers.set(HttpHeaderNames.X_FORWARDED_PORT, "80");
        ForwardedTestData arg4Data = ForwardedTestData.builder().headers(arg4Headers).uri("/test").build();

        // X-Forwarded-* with non-default port
        HttpHeaders arg5Headers = HttpHeaders.create();
        arg5Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg5Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "client-proxy-instance.com");
        arg5Headers.set(HttpHeaderNames.X_FORWARDED_PORT, "8080");
        ForwardedTestData arg5Data = ForwardedTestData.builder().headers(arg5Headers).uri("/test").build();

        // X-Forwarded-Host with multiple hosts (comma-separated), default port for https
        HttpHeaders arg6Headers = HttpHeaders.create();
        arg6Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg6Headers.set(HttpHeaderNames.X_FORWARDED_PROTO, "https");
        arg6Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "client-proxy-instance1.com,client-proxy-instance2.com");
        arg6Headers.set(HttpHeaderNames.X_FORWARDED_PORT, "443");
        ForwardedTestData arg6Data = ForwardedTestData.builder().headers(arg6Headers).uri("").build();

        // X-Forwarded-Host with multiple hosts, non-default port
        HttpHeaders arg7Headers = HttpHeaders.create();
        arg7Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg7Headers.set(HttpHeaderNames.X_FORWARDED_PROTO, "https");
        arg7Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "client-proxy-instance1.com,client-proxy-instance2.com");
        arg7Headers.set(HttpHeaderNames.X_FORWARDED_PORT, "8080");
        ForwardedTestData arg7Data = ForwardedTestData.builder().headers(arg7Headers).uri("").build();

        // X-Forwarded-Host comma-separated, no port header
        HttpHeaders arg8Headers = HttpHeaders.create();
        arg8Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg8Headers.set(HttpHeaderNames.X_FORWARDED_PROTO, "http");
        arg8Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "client-proxy-instance1.com,client-proxy-instance2.com");
        ForwardedTestData arg8Data = ForwardedTestData.builder().headers(arg8Headers).uri("/test").build();

        // X-Forwarded-Host comma-separated, default port 80
        HttpHeaders arg9Headers = HttpHeaders.create();
        arg9Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg9Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "client-proxy-instance1.com,client-proxy-instance2.com");
        arg9Headers.set(HttpHeaderNames.X_FORWARDED_PORT, "80");
        ForwardedTestData arg9Data = ForwardedTestData.builder().headers(arg9Headers).uri("/test").build();

        // X-Forwarded-Host with spaces around comma, non-default port
        HttpHeaders arg10Headers = HttpHeaders.create();
        arg10Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg10Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "client-proxy-instance1.com , client-proxy-instance2.com");
        arg10Headers.set(HttpHeaderNames.X_FORWARDED_PORT, "8080");
        ForwardedTestData arg10Data = ForwardedTestData.builder().headers(arg10Headers).uri("/test").build();

        // X-Forwarded-Prefix
        HttpHeaders arg11Headers = HttpHeaders.create();
        arg11Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg11Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "client-proxy-instance1.com , client-proxy-instance2.com");
        arg11Headers.set(HttpHeaderNames.X_FORWARDED_PORT, "8080");
        arg11Headers.set(HttpHeaderNames.X_FORWARDED_PREFIX, "/app");
        ForwardedTestData arg11Data = ForwardedTestData.builder().headers(arg11Headers).uri("/test").build();

        // RFC 7239: Forwarded with spaces around semicolons
        HttpHeaders arg12Headers = HttpHeaders.create();
        arg12Headers.set(HttpHeaderNames.FORWARDED, "for=192.0.2.43 ; proto=http ; host=client-proxy-instance.com");
        ForwardedTestData arg12Data = ForwardedTestData.builder().headers(arg12Headers).uri("").build();

        // RFC 7239: Forwarded with mixed case parameter names (case-insensitive)
        HttpHeaders arg13Headers = HttpHeaders.create();
        arg13Headers.set(HttpHeaderNames.FORWARDED, "for=192.0.2.43 ; Proto=http ; HOST=client-proxy-instance.com");
        ForwardedTestData arg13Data = ForwardedTestData.builder().headers(arg13Headers).uri("").build();

        // RFC 7239: Comma-separated elements are SEPARATE forwarded-elements per RFC.
        // Each element represents a different proxy. "for=192.0.2.43" is the first
        // element (client-facing) and has no proto/host, so defaults are used.
        HttpHeaders arg14Headers = HttpHeaders.create();
        arg14Headers.set(HttpHeaderNames.FORWARDED, "for=192.0.2.43 , proto=http , host=client-proxy-instance.com");
        ForwardedTestData arg14Data = ForwardedTestData.builder().headers(arg14Headers).uri("").build();

        // X-Forwarded-Host with port already in the host value
        HttpHeaders arg15Headers = HttpHeaders.create();
        arg15Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg15Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "client-proxy-instance1.com:8080 , client-proxy-instance2.com");
        arg15Headers.set(HttpHeaderNames.X_FORWARDED_PORT, "8080");
        arg15Headers.set(HttpHeaderNames.X_FORWARDED_PREFIX, "/app");
        ForwardedTestData arg15Data = ForwardedTestData.builder().headers(arg15Headers).uri("/test").build();

        // X-Forwarded-Host with scheme in host value
        HttpHeaders arg16Headers = HttpHeaders.create();
        arg16Headers.set(HttpHeaderNames.X_FORWARDED_FOR, "192.168.1.15");
        arg16Headers.set(HttpHeaderNames.X_FORWARDED_HOST, "http://client-proxy-instance1.com:8080 , client-proxy-instance2.com");
        arg16Headers.set(HttpHeaderNames.X_FORWARDED_PORT, "8080");
        arg16Headers.set(HttpHeaderNames.X_FORWARDED_PREFIX, "/app");
        ForwardedTestData arg16Data = ForwardedTestData.builder().headers(arg16Headers).uri("/test").build();

        return Stream.of(
            Arguments.of(arg1Data, "http://client-instance.com/test"),
            Arguments.of(arg2Data, "http://client-proxy-instance.com/test"),
            Arguments.of(arg3Data, "https://client-proxy-instance.com"),
            Arguments.of(arg4Data, "http://client-proxy-instance.com/test"),
            Arguments.of(arg5Data, "http://client-proxy-instance.com:8080/test"),
            Arguments.of(arg6Data, "https://client-proxy-instance1.com"),
            Arguments.of(arg7Data, "https://client-proxy-instance1.com:8080"),
            Arguments.of(arg8Data, "http://client-proxy-instance1.com/test"),
            Arguments.of(arg9Data, "http://client-proxy-instance1.com/test"),
            Arguments.of(arg10Data, "http://client-proxy-instance1.com:8080/test"),
            Arguments.of(arg11Data, "http://client-proxy-instance1.com:8080/app/test"),
            Arguments.of(arg12Data, "http://client-proxy-instance.com"),
            Arguments.of(arg13Data, "http://client-proxy-instance.com"),
            // RFC 7239: comma-separated = separate elements, first has only "for", no proto/host
            Arguments.of(arg14Data, "http://client-instance.com"),
            Arguments.of(arg15Data, "http://client-proxy-instance1.com:8080/app/test"),
            Arguments.of(arg16Data, "http://client-proxy-instance1.com:8080/app/test")
        );
    }

    /**
     * RFC 7239 specific tests for the Forwarded header parsing.
     */
    @Nested
    class Rfc7239ForwardedHeaderTests {

        @ParameterizedTest(name = "{0}")
        @MethodSource("provideRfc7239ForwardedTestsData")
        void test_rfc7239_generateOriginalUrl(String description, ForwardedTestData data, String expected) {
            when(mockRequest.scheme()).thenReturn("http");
            when(mockRequest.originalHost()).thenReturn("gateway.example.com");
            when(mockRequest.headers()).thenReturn(data.headers);
            when(mockRequest.uri()).thenReturn(data.uri);

            String originalUrl = XForwardProcessor.generateOriginalUrl(mockRequest);

            assertThat(originalUrl).isEqualTo(expected);
        }

        private static Stream<Arguments> provideRfc7239ForwardedTestsData() {
            return Stream.of(
                // --- RFC 7239 Section 4: Basic syntax ---

                // Single element with all parameters separated by semicolons
                rfc7239Test(
                    "basic semicolon-separated params",
                    "for=192.0.2.60;proto=http;by=203.0.113.43;host=example.com",
                    "/path",
                    "http://example.com/path"
                ),

                // --- RFC 7239 Section 4: Case insensitivity of parameter names ---
                rfc7239Test(
                    "case-insensitive param names: FOR, PROTO, HOST",
                    "FOR=192.0.2.60;PROTO=https;HOST=example.com",
                    "/",
                    "https://example.com/"
                ),
                rfc7239Test(
                    "mixed case param names: For, Proto, Host",
                    "For=192.0.2.60;Proto=https;Host=example.com",
                    "/",
                    "https://example.com/"
                ),

                // --- RFC 7239 Section 4: Quoted string values ---
                rfc7239Test(
                    "quoted host value",
                    "proto=https;host=\"example.com\"",
                    "/test",
                    "https://example.com/test"
                ),
                rfc7239Test(
                    "quoted proto value",
                    "\"proto\"=https;host=example.com",
                    "/test",
                    // "proto" as quoted key won't match since keys aren't typically quoted;
                    // only values are quoted per RFC. Falls back to defaults.
                    "http://gateway.example.com/test"
                ),

                // --- RFC 7239 Section 6: IPv6 addresses must be quoted with brackets ---
                rfc7239Test(
                    "IPv6 for value with brackets and port (quoted)",
                    "For=\"[2001:db8:cafe::17]:4711\";proto=https;host=example.com",
                    "/",
                    "https://example.com/"
                ),
                rfc7239Test(
                    "IPv6 host value with brackets (quoted)",
                    "proto=https;host=\"[2001:db8:cafe::17]\"",
                    "/",
                    "https://[2001:db8:cafe::17]/"
                ),
                rfc7239Test(
                    "IPv6 host value with brackets and port (quoted)",
                    "proto=http;host=\"[2001:db8:cafe::17]:8080\"",
                    "/path",
                    "http://[2001:db8:cafe::17]:8080/path"
                ),

                // --- RFC 7239 Section 5.2: Multiple forwarded-elements (comma-separated) ---
                // First element is the client-facing proxy
                rfc7239Test(
                    "multiple elements comma-separated: first element wins",
                    "for=192.0.2.43;proto=https;host=first.example.com, for=198.51.100.17;proto=http;host=second.example.com",
                    "/",
                    "https://first.example.com/"
                ),
                rfc7239Test(
                    "multiple elements: first has proto+host, second has different",
                    "proto=https;host=origin.example.com, proto=http;host=proxy.example.com",
                    "/api",
                    "https://origin.example.com/api"
                ),

                // --- RFC 7239 Section 4: Mixed semicolons (params) and commas (elements) ---
                rfc7239Test(
                    "mixed semicolons and commas in complex chain",
                    "for=192.0.2.43;proto=https;host=a.example.com, for=10.0.0.1;proto=http;host=b.example.com, for=10.0.0.2",
                    "/resource",
                    "https://a.example.com/resource"
                ),

                // --- RFC 7239 Section 6: Obfuscated identifiers ---
                rfc7239Test(
                    "obfuscated for identifier",
                    "for=\"_gazonk\";proto=https;host=example.com",
                    "/",
                    "https://example.com/"
                ),
                rfc7239Test(
                    "obfuscated for with host",
                    "for=_hidden;host=proxy.example.com",
                    "/page",
                    "http://proxy.example.com/page"
                ),

                // --- RFC 7239 Section 6: unknown token ---
                rfc7239Test(
                    "unknown for identifier",
                    "for=unknown;proto=https;host=example.com",
                    "/",
                    "https://example.com/"
                ),

                // --- Whitespace handling ---
                rfc7239Test(
                    "extra whitespace around semicolons and values",
                    "for=192.0.2.43 ; proto=https ; host=example.com",
                    "/",
                    "https://example.com/"
                ),
                rfc7239Test(
                    "extra whitespace around commas",
                    "for=192.0.2.43;proto=https;host=a.example.com , for=10.0.0.1;host=b.example.com",
                    "/",
                    "https://a.example.com/"
                ),

                // --- Edge case: first element has no host/proto, should use defaults ---
                rfc7239Test(
                    "first element only has for, uses defaults for scheme and host",
                    "for=192.0.2.43, for=198.51.100.17;proto=https;host=proxy.example.com",
                    "/test",
                    "http://gateway.example.com/test"
                ),

                // --- Edge case: first element has proto but no host ---
                rfc7239Test(
                    "first element has proto only",
                    "proto=https, for=10.0.0.1;host=proxy.example.com",
                    "/",
                    "https://gateway.example.com/"
                ),

                // --- Edge case: first element has host but no proto ---
                rfc7239Test(
                    "first element has host only",
                    "host=origin.example.com, for=10.0.0.1;proto=https",
                    "/path",
                    "http://origin.example.com/path"
                ),

                // --- Edge case: empty forwarded-element between commas ---
                rfc7239Test(
                    "empty element between commas is skipped",
                    "for=192.0.2.43;proto=https;host=example.com, ,for=10.0.0.1",
                    "/",
                    "https://example.com/"
                ),

                // --- Edge case: Forwarded header with only proto ---
                rfc7239Test(
                    "forwarded with only proto param",
                    "proto=https",
                    "/secure",
                    "https://gateway.example.com/secure"
                ),

                // --- Edge case: Forwarded header with only host ---
                rfc7239Test(
                    "forwarded with only host param",
                    "host=other.example.com",
                    "/page",
                    "http://other.example.com/page"
                ),

                // --- Quoted value with escaped characters ---
                rfc7239Test(
                    "quoted value with backslash escape",
                    "host=\"example\\.com\";proto=https",
                    "/",
                    "https://example.com/"
                ),

                // --- Host value with port ---
                rfc7239Test(
                    "host param with port in value",
                    "proto=http;host=\"example.com:8080\"",
                    "/api",
                    "http://example.com:8080/api"
                ),

                // --- Forwarded takes precedence over X-Forwarded-* ---
                rfc7239ForwardedPrecedenceTest()
            );
        }

        private static Arguments rfc7239Test(String description, String forwarded, String uri, String expected) {
            HttpHeaders headers = HttpHeaders.create();
            headers.set(HttpHeaderNames.FORWARDED, forwarded);
            ForwardedTestData data = ForwardedTestData.builder().headers(headers).uri(uri).build();
            return Arguments.of(description, data, expected);
        }

        private static Arguments rfc7239ForwardedPrecedenceTest() {
            HttpHeaders headers = HttpHeaders.create();
            // Forwarded header takes precedence over X-Forwarded-* per the implementation
            headers.set(HttpHeaderNames.FORWARDED, "proto=https;host=forwarded.example.com");
            headers.set(HttpHeaderNames.X_FORWARDED_PROTO, "http");
            headers.set(HttpHeaderNames.X_FORWARDED_HOST, "xforwarded.example.com");
            ForwardedTestData data = ForwardedTestData.builder().headers(headers).uri("/").build();
            return Arguments.of("Forwarded takes precedence over X-Forwarded-*", data, "https://forwarded.example.com/");
        }
    }

    /**
     * Unit tests for parseForwardedHeader method directly.
     */
    @Nested
    class ParseForwardedHeaderTests {

        @Test
        void shouldReturnEmptyListForNull() {
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(null);
            assertThat(result.size()).isEqualTo(0);
        }

        @Test
        void shouldReturnEmptyListForEmptyString() {
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader("");
            assertThat(result.size()).isEqualTo(0);
        }

        @Test
        void shouldParseSingleElementWithAllParams() {
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(
                "for=192.0.2.60;proto=http;by=203.0.113.43;host=example.com"
            );
            assertThat(result.size()).isEqualTo(1);
            assertThat(result.get(0).get("for")).isEqualTo("192.0.2.60");
            assertThat(result.get(0).get("proto")).isEqualTo("http");
            assertThat(result.get(0).get("by")).isEqualTo("203.0.113.43");
            assertThat(result.get(0).get("host")).isEqualTo("example.com");
        }

        @Test
        void shouldParseMultipleCommaSeparatedElements() {
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(
                "for=192.0.2.43, for=198.51.100.17"
            );
            assertThat(result.size()).isEqualTo(2);
            assertThat(result.get(0).get("for")).isEqualTo("192.0.2.43");
            assertThat(result.get(1).get("for")).isEqualTo("198.51.100.17");
        }

        @Test
        void shouldHandleQuotedIPv6WithBracketsAndPort() {
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(
                "For=\"[2001:db8:cafe::17]:4711\""
            );
            assertThat(result.size()).isEqualTo(1);
            assertThat(result.get(0).get("for")).isEqualTo("[2001:db8:cafe::17]:4711");
        }

        @Test
        void shouldHandleQuotedHostWithComma() {
            // Comma inside quotes should not split elements
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(
                "host=\"with,comma\";proto=https"
            );
            assertThat(result.size()).isEqualTo(1);
            assertThat(result.get(0).get("host")).isEqualTo("with,comma");
            assertThat(result.get(0).get("proto")).isEqualTo("https");
        }

        @Test
        void shouldHandleQuotedValueWithSemicolon() {
            // Semicolon inside quotes should not split parameters
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(
                "host=\"with;semicolon\";proto=http"
            );
            assertThat(result.size()).isEqualTo(1);
            assertThat(result.get(0).get("host")).isEqualTo("with;semicolon");
            assertThat(result.get(0).get("proto")).isEqualTo("http");
        }

        @Test
        void shouldHandleEscapedQuotesInValue() {
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(
                "host=\"example\\.com\""
            );
            assertThat(result.size()).isEqualTo(1);
            assertThat(result.get(0).get("host")).isEqualTo("example.com");
        }

        @Test
        void shouldLowercaseParameterNames() {
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(
                "FOR=192.0.2.43;PROTO=https;HOST=example.com;BY=proxy.com"
            );
            assertThat(result.size()).isEqualTo(1);
            assertThat(result.get(0).get("for")).isEqualTo("192.0.2.43");
            assertThat(result.get(0).get("proto")).isEqualTo("https");
            assertThat(result.get(0).get("host")).isEqualTo("example.com");
            assertThat(result.get(0).get("by")).isEqualTo("proxy.com");
        }

        @Test
        void shouldHandleObfuscatedIdentifier() {
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(
                "for=\"_gazonk\""
            );
            assertThat(result.size()).isEqualTo(1);
            assertThat(result.get(0).get("for")).isEqualTo("_gazonk");
        }

        @Test
        void shouldHandleComplexChainWithMixedSemicolonsAndCommas() {
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(
                "for=192.0.2.43;proto=https;host=a.com, for=\"[2001:db8::1]\";proto=http;host=b.com, for=_hidden"
            );
            assertThat(result.size()).isEqualTo(3);
            assertThat(result.get(0).get("for")).isEqualTo("192.0.2.43");
            assertThat(result.get(0).get("proto")).isEqualTo("https");
            assertThat(result.get(0).get("host")).isEqualTo("a.com");
            assertThat(result.get(1).get("for")).isEqualTo("[2001:db8::1]");
            assertThat(result.get(1).get("proto")).isEqualTo("http");
            assertThat(result.get(1).get("host")).isEqualTo("b.com");
            assertThat(result.get(2).get("for")).isEqualTo("_hidden");
        }

        @Test
        void shouldHandleWhitespaceAroundSemicolonsAndEquals() {
            List<Map<String, String>> result = XForwardProcessor.parseForwardedHeader(
                " for = 192.0.2.43 ; proto = https ; host = example.com "
            );
            assertThat(result.size()).isEqualTo(1);
            assertThat(result.get(0).get("for")).isEqualTo("192.0.2.43");
            assertThat(result.get(0).get("proto")).isEqualTo("https");
            assertThat(result.get(0).get("host")).isEqualTo("example.com");
        }
    }
}
