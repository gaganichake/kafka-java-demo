package demo.kafka.consumer.service;

import com.fasterxml.jackson.databind.JsonNode;
import demo.kafka.consumer.exception.InvalidDataException;
import demo.kafka.consumer.util.Conversion;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;

@Service
public class DownstreamService {

    private static final Logger log = LoggerFactory.getLogger(DownstreamService.class);

    public JsonNode downstreamData(JsonNode jsonNode)
            throws InvalidDataException, URISyntaxException {

        try (CloseableHttpClient client = HttpClients.createDefault()) {
            HttpPost request = new HttpPost(
                    new URI("http://localhost:8080/downstream/api/v1/message"));
            request.setEntity(new StringEntity(
                    jsonNode.toString(),
                    ContentType.APPLICATION_JSON));

            String responseBody = client.execute(request, response ->
                    EntityUtils.toString(response.getEntity()));

            return Conversion.toJsonNode(responseBody);
        } catch (IOException | RuntimeException e) {
            log.error("Error processing downstream data", e);
            throw new InvalidDataException("Error processing downstream data", e);
        }
    }
}
