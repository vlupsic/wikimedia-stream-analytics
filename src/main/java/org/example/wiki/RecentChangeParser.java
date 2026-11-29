package org.example.wiki;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;

public final class RecentChangeParser {

    private RecentChangeParser() {
    }

    public static EditRow parse(JsonNode event) {
        JsonNode length = event.path("length");
        JsonNode revision = event.path("revision");

        int oldLen = length.path("old").asInt(0);
        int newLen = length.path("new").asInt(0);
        String comment = event.path("comment").asText("");

        return new EditRow(
                event.path("id").asLong(0),
                event.path("type").asText(""),
                event.path("namespace").asInt(0),
                event.path("title").asText(""),
                comment.length(),
                event.path("user").asText(""),
                event.path("bot").asBoolean(false),
                event.path("minor").asBoolean(false),
                event.path("server_name").asText(""),
                event.path("wiki").asText(""),
                oldLen,
                newLen,
                newLen - oldLen,
                revision.path("old").asLong(0),
                revision.path("new").asLong(0),
                event.path("timestamp").asLong(0),
                Instant.now().getEpochSecond()
        );
    }
}
