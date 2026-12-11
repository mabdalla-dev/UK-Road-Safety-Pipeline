package com.mabdalla.roadsafety.auth;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.azurebfs.extensions.CustomTokenProviderAdaptee;

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Date;

public class ContainerAppsManagedIdentityTokenProvider
        implements CustomTokenProviderAdaptee {

    private static final String STORAGE_RESOURCE =
            "https://storage.azure.com/";

    private static final String API_VERSION = "2019-08-01";

    private static final long REFRESH_BUFFER_MS =
            5 * 60 * 1000;

    private static final int MAX_ATTEMPTS = 3;

    private static final ObjectMapper OBJECT_MAPPER =
            new ObjectMapper();

    private String identityEndpoint;
    private String identityHeader;
    private String managedIdentityClientId;

    private String accessToken;
    private Date expiryTime = new Date(0);

    @Override
    public void initialize(
            Configuration configuration,
            String accountName
    ) throws IOException {

        identityEndpoint = System.getenv("IDENTITY_ENDPOINT");
        identityHeader = System.getenv("IDENTITY_HEADER");

        // Optional: only needed for a user-assigned managed identity.
        managedIdentityClientId =
                System.getenv("AZURE_MANAGED_IDENTITY_CLIENT_ID");

        if (identityEndpoint == null || identityEndpoint.isBlank()) {
            throw new IOException(
                    "IDENTITY_ENDPOINT is missing. "
                    + "This provider must run in an environment "
                    + "with an Azure managed identity."
            );
        }

        if (identityHeader == null || identityHeader.isBlank()) {
            throw new IOException(
                    "IDENTITY_HEADER is missing."
            );
        }
    }

    @Override
    public synchronized String getAccessToken() throws IOException {

        long now = System.currentTimeMillis();

        // Reuse the cached token until it approaches expiry.
        if (accessToken != null
                && expiryTime.getTime() > now + REFRESH_BUFFER_MS) {
            return accessToken;
        }

        refreshToken();

        return accessToken;
    }

    @Override
    public synchronized Date getExpiryTime() {
        return expiryTime;
    }

    private void refreshToken() throws IOException {

        IOException lastError = null;

        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {

            try {
                fetchToken();
                return;

            } catch (TokenEndpointException e) {

                // Don't retry ordinary client errors such as 400 or 401.
                if (e.statusCode < 500 && e.statusCode != 429) {
                    throw e;
                }

                lastError = e;

            } catch (IOException e) {
                lastError = e;
            }

            if (attempt < MAX_ATTEMPTS) {
                try {
                    Thread.sleep(500L * attempt);

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();

                    throw new IOException(
                            "Interrupted while retrying managed identity token request.",
                            e
                    );
                }
            }
        }

        throw new IOException(
                "Unable to obtain an Azure managed identity token "
                + "after " + MAX_ATTEMPTS + " attempts.",
                lastError
        );
    }

    private void fetchToken() throws IOException {

        String separator =
                identityEndpoint.contains("?") ? "&" : "?";

        StringBuilder requestUrl = new StringBuilder(identityEndpoint)
                .append(separator)
                .append("api-version=")
                .append(API_VERSION)
                .append("&resource=")
                .append(URLEncoder.encode(
                        STORAGE_RESOURCE,
                        StandardCharsets.UTF_8
                ));

        // Only supplied when using a user-assigned identity.
        if (managedIdentityClientId != null
                && !managedIdentityClientId.isBlank()) {

            requestUrl.append("&client_id=")
                    .append(URLEncoder.encode(
                            managedIdentityClientId,
                            StandardCharsets.UTF_8
                    ));
        }

        HttpURLConnection connection = null;

        try {
            connection = (HttpURLConnection)
                    new URL(requestUrl.toString()).openConnection();

            connection.setRequestMethod("GET");
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(10000);

            connection.setRequestProperty(
                    "X-IDENTITY-HEADER",
                    identityHeader
            );

            connection.setRequestProperty(
                    "Accept",
                    "application/json"
            );

            int statusCode = connection.getResponseCode();

            if (statusCode != 200) {
                throw new TokenEndpointException(
                        "Managed identity endpoint returned HTTP "
                                + statusCode,
                        statusCode
                );
            }

            try (InputStream input = connection.getInputStream()) {

                JsonNode response = OBJECT_MAPPER.readTree(input);

                String token =
                        response.path("access_token").asText(null);

                if (token == null || token.isBlank()) {
                    throw new IOException(
                            "Managed identity response did not contain an access token."
                    );
                }

                JsonNode expiresOn = response.path("expires_on");

                long expirySeconds;

                if (!expiresOn.isMissingNode()
                        && !expiresOn.isNull()) {

                    expirySeconds = Long.parseLong(
                            expiresOn.asText()
                    );

                } else {

                    // Fallback if expires_on isn't provided.
                    long expiresIn = response.path("expires_in")
                            .asLong(0);

                    if (expiresIn <= 0) {
                        throw new IOException(
                                "Managed identity response did not contain token expiry."
                        );
                    }

                    expirySeconds =
                            System.currentTimeMillis() / 1000
                                    + expiresIn;
                }

                accessToken = token;
                expiryTime = new Date(expirySeconds * 1000);
            }

        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    private static class TokenEndpointException
            extends IOException {

        private final int statusCode;

        TokenEndpointException(String message, int statusCode) {
            super(message);
            this.statusCode = statusCode;
        }
    }
}