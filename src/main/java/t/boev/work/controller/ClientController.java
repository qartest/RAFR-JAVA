package t.boev.work.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;
import t.boev.work.model.client.ClientCommand;
import t.boev.work.model.client.ClientReply;
import t.boev.work.model.client.CommandCodec;
import t.boev.work.service.ClientService;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

/** Client API from openapi_lock.json. Internal /raft endpoints stay separate. */
@RestController
@RequiredArgsConstructor
public class ClientController {
    private final ClientService clientService;

    @PostMapping(value = "/query", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> put(@RequestBody(required = false) String body) {
        Map<?, ?> input = parse(body);
        String key = string(input, "key", false);
        Object value = required(input, "value");
        return response(clientService.write(ClientCommand.put(key, value)), "/query", null);
    }

    @GetMapping("/query")
    public ResponseEntity<?> get(@RequestParam(name = "key", required = false) String key) {
        if (key == null || key.isEmpty()) throw invalid("query", "key", "Key must not be empty");
        return response(clientService.get(key), "/query", key);
    }

    @PostMapping(value = "/cas", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> cas(@RequestBody(required = false) String body) {
        Map<?, ?> input = parse(body);
        String key = string(input, "key", false);
        Object expected = required(input, "expected");
        Object value = required(input, "new");
        return response(clientService.write(ClientCommand.cas(key, expected, value)), "/cas", null);
    }

    @PostMapping(value = "/lock", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> lock(@RequestBody(required = false) String body) {
        Map<?, ?> input = parse(body);
        String key = string(input, "key", true);
        String owner = string(input, "owner_id", true);
        Object raw = required(input, "ttl");
        if (!(raw instanceof Number number)) throw invalid("body", "ttl", "TTL must be a number");
        BigDecimal ttl = new BigDecimal(number.toString());
        if (ttl.signum() <= 0 || ttl.compareTo(BigDecimal.valueOf(86400)) > 0)
            throw invalid("body", "ttl", "TTL must be > 0 and <= 86400");
        long nanos = ttl.movePointRight(9).setScale(0, RoundingMode.CEILING).longValueExact();
        return response(clientService.write(ClientCommand.lock(key, owner, nanos)), "/lock", null);
    }

    @PostMapping(value = "/release", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> release(@RequestBody(required = false) String body) {
        Map<?, ?> input = parse(body);
        String key = string(input, "key", true);
        String owner = string(input, "owner_id", true);
        return response(clientService.write(ClientCommand.release(key, owner)), "/release", null);
    }

    // Earlier client_openapi.json also specified this diagnostic endpoint.
    @GetMapping("/log")
    public List<Map<String, Object>> getLog() { return clientService.getLog(); }

    private ResponseEntity<?> response(ClientReply reply, String path, String key) {
        if (reply.status() == 307) {
            String base = reply.leaderBase().toString().replaceAll("/+$", "");
            String query = key == null ? "" : "?key=" + URLEncoder.encode(key, StandardCharsets.UTF_8);
            return ResponseEntity.status(307).location(URI.create(base + path + query)).build();
        }
        return ResponseEntity.status(reply.status()).contentType(MediaType.APPLICATION_JSON).body(reply.body());
    }

    private Map<?, ?> parse(String body) {
        if (body == null || body.isBlank()) throw invalid("body", null, "JSON object is required");
        Object parsed;
        try {
            parsed = CommandCodec.parseBody(body);
        } catch (Exception e) {
            throw invalid("body", null, "Invalid JSON");
        }
        if (!(parsed instanceof Map<?, ?> object)) throw invalid("body", null, "JSON object is required");
        return object;
    }

    private Object required(Map<?, ?> object, String field) {
        if (!object.containsKey(field)) throw invalid("body", field, "Field required");
        return object.get(field); // null allowed for value, expected and new
    }

    private String string(Map<?, ?> object, String field, boolean nonempty) {
        Object value = required(object, field);
        if (!(value instanceof String text) || (nonempty && text.isEmpty()))
            throw invalid("body", field, nonempty ? "Non-empty string required" : "String required");
        return text;
    }

    private ValidationException invalid(String source, String field, String message) {
        return new ValidationException(field == null ? List.of(source) : List.of(source, field), message);
    }

    private static final class ValidationException extends RuntimeException {
        private final List<String> location;
        private ValidationException(List<String> location, String message) {
            super(message);
            this.location = location;
        }
    }

    @ExceptionHandler(ValidationException.class)
    public ResponseEntity<?> validation(ValidationException e) {
        return ResponseEntity.status(422).body(Map.of("detail", List.of(Map.of(
                "loc", e.location, "msg", e.getMessage(), "type", "value_error"
        ))));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<?> invalidBody(HttpMessageNotReadableException e) {
        return validation(invalid("body", null, "Invalid JSON"));
    }
}
