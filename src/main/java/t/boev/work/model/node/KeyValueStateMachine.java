package t.boev.work.model.node;

import tools.jackson.databind.JsonNode;

import java.util.HashMap;
import java.util.Map;

public class KeyValueStateMachine {

    private final Map<String, JsonNode> storage = new HashMap<>();

    public void put(String key, JsonNode value) {
        storage.put(key, value);
    }

    public JsonNode get(String key) {
        return storage.get(key);
    }
}