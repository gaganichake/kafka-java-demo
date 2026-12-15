package demo.kafka.consumer.service;

import com.fasterxml.jackson.databind.JsonNode;
import demo.kafka.consumer.util.Conversion;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;

@Service
public class DownstreamService {

    private static final Logger log = LoggerFactory.getLogger(DownstreamService.class);
    private final String downstreamUrl;

    public DownstreamService(
            @Value("${downstream.url:http://localhost:8080/downstream/api/v1/message}") String downstreamUrl) {
        this.downstreamUrl = downstreamUrl;
    }

    public JsonNode downstreamData(JsonNode jsonNode) throws IOException {
        RequestConfig requestConfig = RequestConfig.custom()
                .setConnectTimeout(Timeout.ofSeconds(2))
                .setConnectionRequestTimeout(Timeout.ofSeconds(2))
                .setResponseTimeout(Timeout.ofSeconds(2))
                .build();

        try (CloseableHttpClient client = HttpClients.custom()
                .setDefaultRequestConfig(requestConfig)
                .build()) {
            HttpPost request = new HttpPost(downstreamUrl);
            request.setEntity(new StringEntity(
                    jsonNode.toString(),
                    ContentType.APPLICATION_JSON));

            return client.execute(request, response -> {
                String responseBody = response.getEntity() == null
                        ? ""
                        : EntityUtils.toString(response.getEntity());
                if (response.getCode() < 200 || response.getCode() >= 300) {
                    throw new IOException("Downstream service returned HTTP " + response.getCode());
                }
                if (responseBody.isBlank()) {
                    throw new IOException("Downstream service returned an empty response");
                }

                try {
                    return Conversion.toJsonNode(responseBody);
                } catch (RuntimeException e) {
                    throw new IOException("Downstream service returned invalid JSON", e);
                }
            });
        } catch (IOException e) {
            log.error("Error processing downstream data", e);
            throw e;
        }
    }
}
