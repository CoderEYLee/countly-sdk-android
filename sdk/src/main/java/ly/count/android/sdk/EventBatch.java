package ly.count.android.sdk;

import java.io.UnsupportedEncodingException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/** 把 Countly 请求转成 POST /v1/events 的 JSON。 */
public final class EventBatch {
    private static final int MAX_EVENTS = 50;
    private static final int MAX_BODY_BYTES = 50 * 1024;
    private static final String CONTEXT_KEY = "_batch_context";
    private static final String FIELDS_KEY = "_batch_fields";

    // 公共参数和顶层字段名单只随事件持久化。启动时由 Dart 重新同步。
    private static final Map<String, Object> context = new LinkedHashMap<>();
    private static final List<String> eventFields = new ArrayList<>();
    private static volatile long pauseUntilMs = 0L;

    private EventBatch() {}

    public static synchronized void reset() {
        context.clear();
        eventFields.clear();
        pauseUntilMs = 0L;
    }

    private static String text(Object value) {
        return value instanceof String || value instanceof Number ? value.toString() : "";
    }

    private static long integer(Object value) {
        if (value instanceof Number) return ((Number) value).longValue();
        if (value instanceof String) {
            try {
                return Long.parseLong((String) value);
            } catch (NumberFormatException ignored) {
                return 0L;
            }
        }
        return 0L;
    }

    /** null 表示去掉该字段。字符串、数字、布尔按原类型保留，其它转成字符串。 */
    private static Object contextValue(Object value) {
        if (value == null || value == JSONObject.NULL) return null;
        if (value instanceof String || value instanceof Number || value instanceof Boolean) return value;
        return String.valueOf(value);
    }

    /** 替换顶层事件字段名单。入队时快照到事件上，未出现在名单里的属性进入 props。 */
    public static synchronized void setEventFields(List<String> fields) {
        eventFields.clear();
        if (fields == null) return;
        for (String field : fields) {
            if (field != null && !field.isEmpty() && !eventFields.contains(field)) eventFields.add(field);
        }
    }

    /** 用传入的字段整份替换 context，不与上次合并。null 不写入。 */
    public static synchronized void setContextOverrides(Map<String, Object> values) {
        context.clear();
        if (values == null) return;
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            Object normalized = contextValue(entry.getValue());
            if (normalized != null) context.put(entry.getKey(), normalized);
        }
    }

    private static synchronized JSONObject contextSnapshot(JSONObject stored) {
        try {
            JSONObject source = stored != null ? stored : new JSONObject(context);
            JSONObject snapshot = new JSONObject();
            Iterator<String> keys = source.keys();
            while (keys.hasNext()) {
                String key = keys.next();
                if (source.isNull(key)) continue;
                snapshot.put(key, contextValue(source.get(key)));
            }
            return snapshot;
        } catch (JSONException e) {
            return new JSONObject();
        }
    }

    /** Event.fromJSON 只保留标量和数组，故在事件队列中暂存为字符串。 */
    static synchronized Map<String, Object> stamp(Map<String, Object> segmentation) {
        Map<String, Object> stamped = segmentation == null ? new HashMap<>() : new HashMap<>(segmentation);
        stamped.put(CONTEXT_KEY, contextSnapshot(null).toString());
        stamped.put(FIELDS_KEY, new JSONArray(eventFields).toString());
        return stamped;
    }

    private static List<String> eventFieldsFor(JSONObject segmentation) {
        String raw = segmentation.optString(FIELDS_KEY, "");
        if (!raw.isEmpty()) {
            try {
                JSONArray array = new JSONArray(raw);
                List<String> fields = new ArrayList<>();
                for (int i = 0; i < array.length(); i++) {
                    String field = array.optString(i, "");
                    if (!field.isEmpty()) fields.add(field);
                }
                return fields;
            } catch (JSONException ignored) {
                // 损坏的名单只影响这一条，改用当前名单。
            }
        }
        synchronized (EventBatch.class) {
            return new ArrayList<>(eventFields);
        }
    }

    private static String requestChunk(JSONArray events, String contextJSON) throws UnsupportedEncodingException {
        return "&events=" + URLEncoder.encode(events.toString(), "UTF-8")
            + "&" + CONTEXT_KEY + "=" + URLEncoder.encode(contextJSON, "UTF-8");
    }

    private static JSONObject apiEvent(JSONObject event) throws JSONException {
        if (event == null || !(event.opt("key") instanceof String)) return null;
        String name = event.optString("key");
        if (name.isEmpty() || name.startsWith("[CLY]_")) return null;
        JSONObject seg = event.optJSONObject("segmentation");
        if (seg == null) seg = new JSONObject();
        JSONObject out = new JSONObject();
        out.put("eventName", name);
        for (String key : eventFieldsFor(seg)) {
            if (!seg.has(key) || seg.isNull(key)) continue;
            Object value = contextValue(seg.opt(key));
            if (value != null) out.put(key, value);
        }

        JSONObject props = new JSONObject();
        Iterator<String> keys = seg.keys();
        while (keys.hasNext()) {
            String key = keys.next();
            if (out.has(key) || key.startsWith("_batch_") || key.startsWith("cly_") || seg.isNull(key)) continue;
            Object value = seg.opt(key);
            props.put(key, value instanceof JSONObject || value instanceof JSONArray ? value.toString() : value);
        }
        out.put("props", props);
        return out;
    }

    private static String body(long sent, JSONObject snapshot, JSONArray events) throws JSONException {
        return new JSONObject().put("sentAt", sent).put("context", snapshot).put("events", events).toString();
    }

    private static int utf8Size(String json) {
        return json.getBytes(StandardCharsets.UTF_8).length;
    }

    /** 只合并相邻且 context 相同的事件，按最终 JSON 的 UTF-8 大小分批。 */
    static List<String> requestChunks(String encoded) {
        List<String> chunks = new ArrayList<>();
        if (encoded == null || encoded.isEmpty()) return chunks;
        try {
            JSONArray events = new JSONArray(URLDecoder.decode(encoded, "UTF-8"));
            String fallback = contextSnapshot(null).toString();
            long sent = System.currentTimeMillis();
            JSONArray current = new JSONArray();
            String batchContext = null;
            int bytes = 0;
            for (int i = 0; i < events.length(); i++) {
                JSONObject event = events.optJSONObject(i);
                JSONObject api = apiEvent(event);
                if (api == null) continue;
                JSONObject seg = event.optJSONObject("segmentation");
                Object stored = seg == null ? null : seg.remove(CONTEXT_KEY);
                if (stored != null && !(stored instanceof String)) continue;
                String snapshot = stored == null ? fallback : (String) stored;
                int eventBytes = utf8Size(api.toString());
                if (!snapshot.equals(batchContext) || current.length() >= MAX_EVENTS || bytes + eventBytes + 1 > MAX_BODY_BYTES) {
                    JSONObject parsed;
                    try {
                        parsed = new JSONObject(snapshot);
                    } catch (JSONException ignored) {
                        // 损坏的快照只影响这一条，不能套用当前用户的 context。
                        continue;
                    }
                    if (current.length() > 0) chunks.add(requestChunk(current, batchContext));
                    current = new JSONArray();
                    batchContext = snapshot;
                    bytes = utf8Size(body(sent, contextSnapshot(parsed), current));
                }
                if (bytes + eventBytes > MAX_BODY_BYTES) continue;
                bytes += eventBytes + (current.length() > 0 ? 1 : 0);
                current.put(event);
            }
            if (current.length() > 0) chunks.add(requestChunk(current, batchContext));
        } catch (JSONException | IllegalArgumentException | UnsupportedEncodingException ignored) {
            // 损坏的队列数据不能作为空 JSON 发给服务端。
        }
        return chunks;
    }

    private static Map<String, String> params(String query) {
        Map<String, String> map = new HashMap<>();
        if (query == null) return map;
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            if (eq < 0) continue;
            String key = pair.substring(0, eq);
            if (!"events".equals(key) && !CONTEXT_KEY.equals(key)) continue;
            try {
                map.put(key, URLDecoder.decode(pair.substring(eq + 1), "UTF-8"));
            } catch (IllegalArgumentException | UnsupportedEncodingException ignored) {}
        }
        return map;
    }

    static String jsonBodyForQuery(String query) {
        try {
            Map<String, String> p = params(query);
            String eventsJSON = p.get("events");
            if (eventsJSON == null) return null;
            JSONArray src = new JSONArray(eventsJSON);
            JSONArray events = new JSONArray();
            for (int i = 0; i < src.length(); i++) {
                JSONObject event = apiEvent(src.optJSONObject(i));
                if (event != null) events.put(event);
            }
            if (events.length() == 0) return null;
            String stored = p.get(CONTEXT_KEY);
            JSONObject snapshot = stored == null ? null : new JSONObject(stored);
            return body(System.currentTimeMillis(), contextSnapshot(snapshot), events);
        } catch (JSONException e) {
            return null;
        }
    }

    static boolean isSuccessResponse(String response) {
        if (response == null || response.isEmpty()) return false;
        try {
            JSONObject obj = new JSONObject(response);
            if (!"ok".equals(obj.optString("code", ""))) return false;
            JSONObject data = obj.optJSONObject("data");
            long pause = data == null ? 0 : integer(data.opt("pauseSeconds"));
            if (pause > 0) pauseUntilMs = System.currentTimeMillis() + Math.min(pause, Integer.MAX_VALUE) * 1000L;
            return true;
        } catch (JSONException e) {
            return false;
        }
    }

    static boolean isPaused() {
        return System.currentTimeMillis() < pauseUntilMs;
    }
}
