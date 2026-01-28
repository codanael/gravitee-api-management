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

import io.gravitee.gateway.api.http.HttpHeaderNames;
import io.gravitee.gateway.reactive.api.context.ContextAttributes;
import io.gravitee.gateway.reactive.api.context.http.HttpBaseRequest;
import io.gravitee.gateway.reactive.core.context.HttpExecutionContextInternal;
import io.gravitee.gateway.reactive.core.processor.Processor;
import io.reactivex.rxjava3.core.Completable;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.util.StringUtils;

/**
 * @author David BRASSELY (david.brassely at graviteesource.com)
 * @author Guillaume LAMIRAND (guillaume.lamirand at graviteesource.com)
 * @author GraviteeSource Team
 */
public class XForwardProcessor implements Processor {

    /**
     * {@link Pattern} for a comma delimited string that support whitespace characters
     */
    private static final Pattern COMMA_SEPARATED_VALUES_PATTERN = Pattern.compile("\\s*,\\s*");

    @Override
    public String getId() {
        return "processor-x-forward-for";
    }

    @Override
    public Completable execute(final HttpExecutionContextInternal ctx) {
        return Completable.fromRunnable(() -> {
            final HttpBaseRequest request = ctx.request();

            ctx.setAttribute(ContextAttributes.ATTR_REQUEST_ORIGINAL_URL, generateOriginalUrl(ctx.request()));

            String xForwardedForHeader = request.headers().get(HttpHeaderNames.X_FORWARDED_FOR);

            if (StringUtils.hasText(xForwardedForHeader)) {
                Arrays.stream(COMMA_SEPARATED_VALUES_PATTERN.split(xForwardedForHeader))
                    .findFirst()
                    .ifPresent(xForwardFor -> {
                        int idx = xForwardFor.indexOf(':');
                        String[] splits = xForwardFor.split(":");

                        xForwardFor = (idx == -1) || (splits.length > 2) ? xForwardFor.trim() : xForwardFor.substring(0, idx).trim();

                        // X-Forwarded-For header must be reconstructed to include the gateway host address
                        ctx.request().remoteAddress(xForwardFor);

                        // And override the remote address provided by container in metrics
                        ctx.metrics().setRemoteAddress(xForwardFor);
                    });
            }
        });
    }

    static String generateOriginalUrl(HttpBaseRequest request) {
        String scheme = request.scheme();
        String originalHost = request.originalHost();
        String uri = request.uri();

        String forwardedHeaderValue = request.headers().get(HttpHeaderNames.FORWARDED);
        String protoHeaderValue = request.headers().get(HttpHeaderNames.X_FORWARDED_PROTO);
        String hostHeaderValue = request.headers().get(HttpHeaderNames.X_FORWARDED_HOST);

        if (!StringUtils.hasText(forwardedHeaderValue) && !StringUtils.hasText(protoHeaderValue) && !StringUtils.hasText(hostHeaderValue)) {
            return scheme + "://" + originalHost + uri;
        }

        if (forwardedHeaderValue != null) {
            // RFC 7239: parse the first forwarded-element only (closest to the client)
            List<Map<String, String>> elements = parseForwardedHeader(forwardedHeaderValue);
            if (!elements.isEmpty()) {
                Map<String, String> first = elements.get(0);
                String protoParam = first.get("proto");
                if (protoParam != null) {
                    scheme = protoParam;
                }
                String hostParam = first.get("host");
                if (hostParam != null) {
                    originalHost = hostParam;
                }
            }
        } else {
            if (protoHeaderValue != null) {
                scheme = protoHeaderValue;
            }

            if (hostHeaderValue != null) {
                int commaIndex = hostHeaderValue.indexOf(',');
                originalHost = commaIndex == -1 ? hostHeaderValue : hostHeaderValue.substring(0, commaIndex).trim();
            }
        }

        String originalHostWithScheme = scheme + "://" + originalHost;
        if (originalHost.matches("^[a-zA-Z][a-zA-Z0-9+.-]*://.*")) {
            originalHostWithScheme = originalHost;
        }

        String portHeaderValue = request.headers().get(HttpHeaderNames.X_FORWARDED_PORT);
        if (portHeaderValue != null) {
            URI hostUri = URI.create(originalHostWithScheme);
            if (
                hostUri.getPort() == -1 &&
                ((scheme.equals("http") && !portHeaderValue.equals("80")) || (scheme.equals("https") && !portHeaderValue.equals("443")))
            ) {
                originalHostWithScheme += ":" + portHeaderValue;
            }
        }

        String prefixHeaderValue = request.headers().get(HttpHeaderNames.X_FORWARDED_PREFIX);
        if (prefixHeaderValue != null) {
            uri = prefixHeaderValue + uri;
        }

        return originalHostWithScheme + uri;
    }

    /**
     * Parses an RFC 7239 Forwarded header value into a list of forwarded-elements.
     * Each element is a map of parameter name (lowercased) to unquoted value.
     *
     * Grammar:
     *   Forwarded         = 1#forwarded-element
     *   forwarded-element = [ forwarded-pair ] *( ";" [ forwarded-pair ] )
     *   forwarded-pair    = token "=" value
     *   value             = token / quoted-string
     *
     * Commas separate forwarded-elements (different proxies in the chain).
     * Semicolons separate parameters within a single forwarded-element.
     * Values may be quoted-strings (required for IPv6, port notation, etc.).
     */
    static List<Map<String, String>> parseForwardedHeader(String headerValue) {
        List<Map<String, String>> elements = new ArrayList<>();
        if (headerValue == null || headerValue.isEmpty()) {
            return elements;
        }

        // Split into forwarded-elements by comma, respecting quoted strings
        List<String> rawElements = splitRespectingQuotes(headerValue, ',');
        for (String rawElement : rawElements) {
            Map<String, String> params = new LinkedHashMap<>();
            // Split each element into pairs by semicolon, respecting quoted strings
            List<String> pairs = splitRespectingQuotes(rawElement, ';');
            for (String pair : pairs) {
                String trimmed = pair.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                int eqIdx = trimmed.indexOf('=');
                if (eqIdx == -1) {
                    continue;
                }
                String name = trimmed.substring(0, eqIdx).trim().toLowerCase();
                String value = trimmed.substring(eqIdx + 1).trim();
                value = unquote(value);
                params.put(name, value);
            }
            if (!params.isEmpty()) {
                elements.add(params);
            }
        }
        return elements;
    }

    /**
     * Splits a string by a delimiter character, but ignores delimiters inside quoted strings.
     */
    private static List<String> splitRespectingQuotes(String input, char delimiter) {
        List<String> parts = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        boolean escaped = false;

        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            if (escaped) {
                current.append(c);
                escaped = false;
            } else if (c == '\\' && inQuotes) {
                escaped = true;
                current.append(c);
            } else if (c == '"') {
                inQuotes = !inQuotes;
                current.append(c);
            } else if (c == delimiter && !inQuotes) {
                parts.add(current.toString());
                current = new StringBuilder();
            } else {
                current.append(c);
            }
        }
        parts.add(current.toString());
        return parts;
    }

    /**
     * Removes surrounding quotes and unescapes a quoted-string value per RFC 7230.
     */
    private static String unquote(String value) {
        if (value.length() >= 2 && value.charAt(0) == '"' && value.charAt(value.length() - 1) == '"') {
            value = value.substring(1, value.length() - 1);
            // Unescape quoted-pair: \char -> char
            StringBuilder sb = new StringBuilder(value.length());
            boolean escaped = false;
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if (escaped) {
                    sb.append(c);
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else {
                    sb.append(c);
                }
            }
            return sb.toString();
        }
        return value;
    }
}
