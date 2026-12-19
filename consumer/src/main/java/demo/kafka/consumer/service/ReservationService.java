package demo.kafka.consumer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import demo.kafka.consumer.util.Conversion;
import demo.kafka.consumer.util.ReservationAvroMapper;
import org.apache.hc.core5.http.Header;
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
public class ReservationService {

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);
    private final String reservationServiceUrl;

    public ReservationService(
            @Value("${reservation.url:http://localhost:8080/api/reservation}") String reservationUrl) {
        this.reservationServiceUrl = reservationUrl;
    }

    public JsonNode saveReservation(JsonNode jsonNode) throws IOException {
        RequestConfig requestConfig = RequestConfig.custom()
                .setConnectTimeout(Timeout.ofSeconds(2))
                .setConnectionRequestTimeout(Timeout.ofSeconds(2))
                .setResponseTimeout(Timeout.ofSeconds(2))
                .build();

        try (CloseableHttpClient client = HttpClients.custom()
                .setDefaultRequestConfig(requestConfig)
                .build()) {
            HttpPost request = new HttpPost(reservationServiceUrl);
            // The reservation service decodes the body with Avro's JSON decoder.
            request.setEntity(new StringEntity(
                    ReservationAvroMapper.toAvroJson(jsonNode),
                    ContentType.APPLICATION_JSON));

            return client.execute(request, response -> {
                String responseBody = response.getEntity() == null
                        ? ""
                        : EntityUtils.toString(response.getEntity());
                if (response.getCode() < 200 || response.getCode() >= 300) {
                    throw new IOException("Reservation service returned HTTP " + response.getCode());
                }
                if (responseBody.isBlank()) {
                    // e.g. 201 Created with only a Location header
                    ObjectNode result = JsonNodeFactory.instance.objectNode();
                    result.put("status", response.getCode());
                    Header location = response.getFirstHeader("Location");
                    if (location != null) {
                        result.put("location", location.getValue());
                    }
                    return result;
                }

                try {
                    return Conversion.toJsonNode(responseBody);
                } catch (RuntimeException e) {
                    throw new IOException("Reservation service returned invalid JSON", e);
                }
            });
        } catch (IOException e) {
            log.error("Error processing Reservation data", e);
            throw e;
        }
    }
}
